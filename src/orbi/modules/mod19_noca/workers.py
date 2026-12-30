"""MOD-19: Bounded lease heartbeat, Plane 2 supervised stop-recovery, and Plane 3 workers.

Implements v7.2 §3.1–§3.2, §6, §7, §9, §10 (F-01, F-02, F-03):
- ``_NocaLeaseHeartbeat``: Renews active worker leases via non-version-bumping §12.3
  and immediately sets ``cancel_event`` if lease renewal fails or returns ``None``.
- ``NocaEmergencyStopRecoveryWorker`` (Plane 2): Converges ``STOPPING`` executions strictly
  via evidence-backed §12.9a–d / §12.9g and fenced §12.5 (``STOP_WORKER``).
- ``NocaStopRecoverySupervisor`` (Plane 2): Always-supervised lifecycle manager owning strong
  references to ``asyncio.to_thread`` completion handles, bounded ``10.0s`` shutdown await,
  exponential crash-restart backoff (max 5), and ``STOPPED_UNCLEAN`` / ``FAILED`` reporting.
- ``NocaReconciler`` (Plane 3): Reconciles non-``STOPPING`` active executions via §12.9e–g
  and §12.5 (``NON_STOP_WORKER``); halts immediately if F-02 privilege drift latches.
- ``NocaQueueDispatcher`` (Plane 3): Promotes ``QUEUED`` rows via §12.7 and executes the
  unified pre-launch protocol (local validation -> §12.4 ``mark_launch_attempted`` ->
  bounded launch + status observation -> §12.9g/§12.9e; uncertain outcomes stay active
  in ``INTERRUPTED`` holding slots with zero replacement assignment).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
import threading
import time
from typing import Any
from uuid import UUID, uuid4

from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca.authz import AuditRecorderPort
from orbi.modules.mod19_noca.desktop_ownership import (
    DesktopOwnerBackend,
    DesktopOwnershipLease,
    DesktopOwnershipPort,
    NocaExternalCliMode,
    RuntimeShutdownFence,
    build_desktop_release_evidence,
    canonicalize_desktop_target_identity,
    detect_external_cli_tasks,
)
from orbi.modules.mod19_noca.errors import (
    DesktopOwnershipConflictError,
    DesktopOwnershipFencedError,
    DesktopOwnershipUncertainError,
    NocaAgentError,
    NocaCancelledError,
    NocaEvidenceValidationError,
    NocaExternalCliConflictError,
    NocaProtocolError,
    NocaStaleLeaseError,
    NocaTransportError,
)
from orbi.modules.mod19_noca.models import (
    LaunchProvenance,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaStopRecoveryState,
    NocaTaskState,
    TransportSource,
    WorkerMode,
)
from orbi.modules.mod19_noca.privileges import NocaPrivilegeDriftMonitor
from orbi.modules.mod19_noca.protocol import NocaProtocolClient, validate_sandbox_name, validate_task_id
from orbi.modules.mod19_noca.store import NocaPhase2StorePort

logger = logging.getLogger(__name__)

_DEFAULT_BACKOFF_SECONDS = 5.0
_MAX_BACKOFF_SECONDS = 30.0
_SUPERVISOR_MAX_RESTART_BACKOFF_SECONDS = 30.0


def _bounded_backoff(attempt: int, *, base: float = _DEFAULT_BACKOFF_SECONDS) -> float:
    return min(_MAX_BACKOFF_SECONDS, base * (2 ** max(0, min(attempt, 4))))


# ---------------------------------------------------------------------------
# Bounded Lease Heartbeat (F-01, §12.3)
# ---------------------------------------------------------------------------


class _NocaLeaseHeartbeat:
    """Background daemon thread renewing a claimed execution lease without bumping ``version``."""

    def __init__(
        self,
        *,
        store: NocaPhase2StorePort,
        execution_id: UUID,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
        cancel_event: threading.Event,
        interval_seconds: float | None = None,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._store = store
        self._execution_id = execution_id
        self._worker_id = worker_id
        self._lease_token = lease_token
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._cancel_event = cancel_event
        self._shutdown_fence = shutdown_fence
        default_interval = min(self._lease_ttl_seconds / 3.0, 20.0)
        self._interval_seconds = (
            max(0.01, float(interval_seconds))
            if interval_seconds is not None
            else max(0.05, default_interval)
        )
        self._stop_event = threading.Event()
        self._lease_lost_event = threading.Event()
        self._thread: threading.Thread | None = None
        self.renew_count: int = 0
        self.last_error: BaseException | None = None

    @property
    def lease_lost(self) -> bool:
        return self._lease_lost_event.is_set()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run,
            name=f"noca-lease-hb-{self._execution_id.hex[:8]}",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, join_timeout: float = 2.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=join_timeout)

    def __enter__(self) -> _NocaLeaseHeartbeat:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()

    def _run(self) -> None:
        while not self._stop_event.is_set() and not self._cancel_event.is_set():
            if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                self._cancel_event.set()
                return
            if self._stop_event.wait(timeout=self._interval_seconds):
                break
            if self._cancel_event.is_set():
                break
            if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                self._cancel_event.set()
                return
            try:
                renewed = self._store.renew_reconciliation_lease(
                    execution_id=self._execution_id,
                    worker_id=self._worker_id,
                    lease_token=self._lease_token,
                    lease_ttl_seconds=self._lease_ttl_seconds,
                )
            except BaseException as exc:
                self.last_error = exc
                self._lease_lost_event.set()
                self._cancel_event.set()
                logger.warning(
                    "noca.lease_heartbeat.renewal_error",
                    extra={
                        "execution_id": str(self._execution_id),
                        "worker_id": self._worker_id,
                        "error_type": type(exc).__name__,
                    },
                )
                return

            if renewed is None:
                self._lease_lost_event.set()
                self._cancel_event.set()
                logger.warning(
                    "noca.lease_heartbeat.lease_lost",
                    extra={
                        "execution_id": str(self._execution_id),
                        "worker_id": self._worker_id,
                    },
                )
                return
            self.renew_count += 1


# ---------------------------------------------------------------------------
# Plane 2: Emergency Stop Recovery Worker (STOPPING ONLY)
# ---------------------------------------------------------------------------


class NocaEmergencyStopRecoveryWorker:
    """Plane 2 worker driving ``STOPPING`` rows to evidence-backed convergence (§7, §12.9a–d, §12.9g)."""

    def __init__(
        self,
        *,
        store: NocaPhase2StorePort,
        protocol: NocaProtocolClient,
        worker_id_prefix: str = "noca-stop-recovery",
        batch_size: int = 10,
        lease_ttl_seconds: float = 60.0,
        stop_command_timeout_seconds: float = 65.0,
        reconcile_command_timeout_seconds: float = 15.0,
        observation_ttl_seconds: float = 60.0,
        grace_seconds: float = 45.0,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        heartbeat_interval_seconds: float | None = None,
        now_fn: Callable[[], datetime] | None = None,
        desktop_ownership: DesktopOwnershipPort | None = None,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._store = store
        self._protocol = protocol
        self._worker_id_prefix = worker_id_prefix
        self._batch_size = max(1, int(batch_size))
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._stop_timeout = float(stop_command_timeout_seconds)
        self._reconcile_timeout = float(reconcile_command_timeout_seconds)
        self._observation_ttl = float(observation_ttl_seconds)
        self._grace_seconds = float(grace_seconds)
        self._required_transport_source = required_transport_source
        self._heartbeat_interval = heartbeat_interval_seconds
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._desktop_ownership = desktop_ownership
        self._shutdown_fence = shutdown_fence

    def _is_shutdown_invalidated(self) -> bool:
        return self._shutdown_fence is not None and self._shutdown_fence.is_invalidated

    def run_once(
        self,
        *,
        worker_id: str | None = None,
        cancel_event: threading.Event | None = None,
    ) -> int:
        """Claim and process up to ``batch_size`` eligible ``STOPPING`` rows."""
        if self._is_shutdown_invalidated():
            return 0
        effective_worker_id = worker_id or f"{self._worker_id_prefix}-{uuid4().hex[:8]}"
        processed = 0
        for _ in range(self._batch_size):
            if self._is_shutdown_invalidated():
                break
            if cancel_event is not None and cancel_event.is_set():
                break
            lease_token = uuid4()
            rec = self._store.claim_next_stopping_for_recovery(
                worker_id=effective_worker_id,
                lease_token=lease_token,
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if rec is None:
                break
            self._process_claimed_stopping(
                rec,
                worker_id=effective_worker_id,
                lease_token=lease_token,
                parent_cancel_event=cancel_event,
            )
            processed += 1
        return processed

    def _process_claimed_stopping(
        self,
        rec: NocaExecutionRecord,
        *,
        worker_id: str,
        lease_token: UUID,
        parent_cancel_event: threading.Event | None,
    ) -> None:
        local_cancel = parent_cancel_event if parent_cancel_event is not None else threading.Event()
        terminal_or_released = False
        heartbeat = _NocaLeaseHeartbeat(
            store=self._store,
            execution_id=rec.execution_id,
            worker_id=worker_id,
            lease_token=lease_token,
            lease_ttl_seconds=self._lease_ttl_seconds,
            cancel_event=local_cancel,
            interval_seconds=self._heartbeat_interval,
            shutdown_fence=self._shutdown_fence,
        )
        try:
            if self._is_shutdown_invalidated():
                return
            if rec.active_stop_operation_id is None:
                # Should be impossible post-Migration 0023 (ck_noca_executions_stopping_has_op_id)
                logger.error(
                    "noca.stop_recovery.missing_stop_op_id",
                    extra={"execution_id": str(rec.execution_id)},
                )
                return

            sandbox = self._store.get_sandbox(rec.sandbox_id)
            if sandbox is None:
                if rec.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED:
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.STOP_WORKER,
                        new_status=NocaExecutionStatus.RECOVERY_REQUIRED,
                        error_code="sandbox_missing",
                        error_message="Sandbox record missing during stop recovery",
                    )
                else:
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.STOP_WORKER,
                        new_status=NocaExecutionStatus.STOPPING,
                        error_code="sandbox_missing",
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                    )
                return

            with heartbeat:
                # 1. Issue bounded stop command unless provably never launched
                if rec.launch_provenance != LaunchProvenance.CLAIMED_NOT_LAUNCHED:
                    if local_cancel.is_set() or heartbeat.lease_lost:
                        return
                    try:
                        self._protocol.stop_task(
                            sandbox.sandbox_name,
                            rec.noca_task_id,
                            timeout_seconds=self._stop_timeout,
                            cancel_event=local_cancel,
                        )
                    except NocaAgentError as exc:
                        if exc.code not in {"task_not_found", "terminal_task"}:
                            raise

                if local_cancel.is_set() or heartbeat.lease_lost:
                    return

                # 2. Observe authoritative task status (or handle task_not_found)
                try:
                    obs = self._protocol.observe_task_status(
                        sandbox.sandbox_name,
                        rec.noca_task_id,
                        ttl_seconds=self._observation_ttl,
                        timeout_seconds=self._reconcile_timeout,
                        cancel_event=local_cancel,
                    )
                except NocaAgentError as exc:
                    if exc.code != "task_not_found":
                        raise
                    terminal_or_released = self._handle_stopping_task_not_found(
                        rec,
                        sandbox_name=sandbox.sandbox_name,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        cancel_event=local_cancel,
                        heartbeat=heartbeat,
                    )
                    return

                if local_cancel.is_set() or heartbeat.lease_lost:
                    return

                # 3. Evidence-backed convergence based on observed TASK_STATUS
                assert obs.reported_state is not None
                if obs.reported_state == NocaTaskState.STOPPED:
                    self._store.complete_stop_positive_confirmed(
                        observation=obs,
                        execution_id=rec.execution_id,
                        tenant_id=rec.tenant_id,
                        sandbox_id=rec.sandbox_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        stop_operation_id=rec.active_stop_operation_id,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
                    terminal_or_released = True
                elif obs.reported_state in (NocaTaskState.COMPLETED, NocaTaskState.FAILED):
                    target_status = (
                        NocaExecutionStatus.COMPLETED
                        if obs.reported_state == NocaTaskState.COMPLETED
                        else NocaExecutionStatus.FAILED
                    )
                    final_payload = obs.task_status.final if obs.task_status is not None else None
                    self._store.complete_stop_terminal_observed(
                        observation=obs,
                        execution_id=rec.execution_id,
                        tenant_id=rec.tenant_id,
                        sandbox_id=rec.sandbox_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        stop_operation_id=rec.active_stop_operation_id,
                        expected_terminal_status=target_status,
                        final_payload=final_payload,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
                    terminal_or_released = True
                else:
                    # Still non-terminal while stopping: §12.9g keeps STOPPING, promotes LAUNCH_CONFIRMED
                    self._store.observe_active_state_atomic(
                        observation=obs,
                        execution_id=rec.execution_id,
                        tenant_id=rec.tenant_id,
                        sandbox_id=rec.sandbox_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        stop_operation_id=rec.active_stop_operation_id,
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
        except (NocaStaleLeaseError, NocaCancelledError):
            # Fenced out or cancelled: never overwrite newer execution state
            return
        except (NocaTransportError, NocaEvidenceValidationError, NocaProtocolError, NocaAgentError) as exc:
            # Uncertain outcome (F-01): stay STOPPING with bounded backoff, holding slots
            if not heartbeat.lease_lost and not local_cancel.is_set():
                try:
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.STOP_WORKER,
                        new_status=NocaExecutionStatus.STOPPING,
                        mark_polled=True,
                        error_code=getattr(exc, "code", "stop_recovery_transient_error"),
                        error_message=str(exc)[:500],
                        lookup_failure_count=rec.lookup_failure_count + 1,
                        update_next_reconcile=True,
                        backoff_seconds=_bounded_backoff(rec.lookup_failure_count),
                    )
                except NocaStaleLeaseError:
                    pass
        finally:
            heartbeat.stop()
            if not terminal_or_released and not self._is_shutdown_invalidated():
                try:
                    self._store.release_reconciliation_lease(
                        execution_id=rec.execution_id,
                        worker_id=worker_id,
                        lease_token=lease_token,
                    )
                except Exception:
                    if not self._is_shutdown_invalidated():
                        logger.exception("noca.stop_recovery.release_lease_failed")

    def _handle_stopping_task_not_found(
        self,
        rec: NocaExecutionRecord,
        *,
        sandbox_name: str,
        worker_id: str,
        lease_token: UUID,
        cancel_event: threading.Event,
        heartbeat: _NocaLeaseHeartbeat,
    ) -> bool:
        assert rec.active_stop_operation_id is not None
        if cancel_event.is_set() or heartbeat.lease_lost:
            return False

        # Branch 1: CLAIMED_NOT_LAUNCHED (launch_attempted_at IS NULL) -> DEFENSIVE_ABSENCE ONLY (§12.9b)
        if (
            rec.launch_provenance == LaunchProvenance.CLAIMED_NOT_LAUNCHED
            and rec.launch_attempted_at is None
        ):
            obs = self._protocol.observe_defensive_absence(
                sandbox_name,
                rec.noca_task_id,
                ttl_seconds=self._observation_ttl,
                timeout_seconds=self._reconcile_timeout,
                cancel_event=cancel_event,
            )
            if cancel_event.is_set() or heartbeat.lease_lost:
                return False
            self._store.complete_stop_never_launched(
                observation=obs,
                execution_id=rec.execution_id,
                tenant_id=rec.tenant_id,
                sandbox_id=rec.sandbox_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                stop_operation_id=rec.active_stop_operation_id,
                required_transport_source=self._required_transport_source,
                max_obs_age_seconds=self._observation_ttl,
            )
            return True

        # Branch 2: LAUNCH_CONFIRMED vanished -> RECOVERY_REQUIRED (§12.5 STOP_WORKER)
        if rec.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED:
            self._store.update_execution_state_fenced(
                execution_id=rec.execution_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                worker_mode=WorkerMode.STOP_WORKER,
                new_status=NocaExecutionStatus.RECOVERY_REQUIRED,
                mark_polled=True,
                error_code="confirmed_task_vanished",
                error_message="Previously LAUNCH_CONFIRMED task returned task_not_found during stop",
            )
            return False

        # Branch 3: UNKNOWN or LAUNCH_ATTEMPTED -> enforce immutable grace anchor + CORROBORATED_ABSENCE (§12.9c)
        anchor = rec.launch_attempted_at or rec.visibility_grace_anchor_at
        if anchor is None:
            # Legacy UNKNOWN row first absence observation: stamp visibility_grace_anchor_at ONCE
            self._store.update_execution_state_fenced(
                execution_id=rec.execution_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                worker_mode=WorkerMode.STOP_WORKER,
                new_status=NocaExecutionStatus.STOPPING,
                stamp_grace_anchor=True,
                mark_polled=True,
                update_next_reconcile=True,
                backoff_seconds=min(self._grace_seconds, _DEFAULT_BACKOFF_SECONDS),
            )
            return False

        grace_deadline = anchor + timedelta(seconds=self._grace_seconds)
        now = self._now_fn()
        if now < grace_deadline:
            remaining = max(1.0, (grace_deadline - now).total_seconds())
            self._store.update_execution_state_fenced(
                execution_id=rec.execution_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                worker_mode=WorkerMode.STOP_WORKER,
                new_status=NocaExecutionStatus.STOPPING,
                mark_polled=True,
                update_next_reconcile=True,
                backoff_seconds=min(remaining, _MAX_BACKOFF_SECONDS),
            )
            return False

        obs = self._protocol.observe_corroborated_absence(
            sandbox_name,
            rec.noca_task_id,
            ttl_seconds=self._observation_ttl,
            timeout_seconds=self._reconcile_timeout,
            cancel_event=cancel_event,
        )
        if cancel_event.is_set() or heartbeat.lease_lost:
            return False
        self._store.complete_stop_absent_after_grace(
            observation=obs,
            execution_id=rec.execution_id,
            tenant_id=rec.tenant_id,
            sandbox_id=rec.sandbox_id,
            expected_version=rec.version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=rec.active_stop_operation_id,
            grace_seconds=self._grace_seconds,
            required_transport_source=self._required_transport_source,
            max_obs_age_seconds=self._observation_ttl,
        )
        return True


# ---------------------------------------------------------------------------
# Plane 2: Supervised Stop Recovery Lifecycle Manager (v7.2 §3.1–§3.2)
# ---------------------------------------------------------------------------


@dataclass
class _ActiveGenerationHandle:
    generation_id: int
    worker_id: str
    generation_cancel_event: threading.Event
    worker_thread_future: asyncio.Future[Any] | None = None
    started_monotonic: float = 0.0


@dataclass(frozen=True, slots=True)
class NocaStopRecoveryReadiness:
    state: NocaStopRecoveryState
    worker_running: bool
    restart_count: int
    consecutive_failures: int
    orphaned_thread_count: int
    last_error: str | None = None

    def is_ready(self, *, stopping_count: int = 0) -> bool:
        if self.state == NocaStopRecoveryState.HEALTHY:
            return self.worker_running and self.orphaned_thread_count == 0
        if self.state == NocaStopRecoveryState.DEGRADED:
            return stopping_count == 0 and self.orphaned_thread_count == 0
        return False


class NocaStopRecoverySupervisor:
    """Always-supervised Plane 2 supervisor owning worker generations and thread handles (§3.1–§3.2)."""

    def __init__(
        self,
        *,
        worker: NocaEmergencyStopRecoveryWorker,
        poll_interval_seconds: float = 5.0,
        max_restarts: int = 5,
        shutdown_join_timeout_seconds: float = 10.0,
        restart_backoff_base_seconds: float = 1.0,
        audit_service: AuditRecorderPort | None = None,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._worker = worker
        self._poll_interval = float(poll_interval_seconds)
        self._max_restarts = max(1, int(max_restarts))
        self._shutdown_join_timeout = float(shutdown_join_timeout_seconds)
        self._restart_backoff_base = max(0.005, float(restart_backoff_base_seconds))
        self._audit_service = audit_service
        self._shutdown_fence = shutdown_fence

        self._lifecycle_lock = asyncio.Lock()
        self._stop_event: asyncio.Event | None = None
        self._supervisor_task: asyncio.Task[None] | None = None
        self._worker_task: asyncio.Task[None] | None = None
        self._active_handle: _ActiveGenerationHandle | None = None
        self._orphaned_thread_futures: set[asyncio.Future[Any]] = set()

        self._state: NocaStopRecoveryState = NocaStopRecoveryState.STOPPED
        self._generation_counter: int = 0
        self._restart_count: int = 0
        self._consecutive_failures: int = 0
        self._last_error: str | None = None

    @property
    def state(self) -> NocaStopRecoveryState:
        return self._state

    @property
    def shutdown_join_timeout_seconds(self) -> float:
        return self._shutdown_join_timeout

    @property
    def restart_count(self) -> int:
        return self._restart_count

    @property
    def orphaned_thread_count(self) -> int:
        return len(self._orphaned_thread_futures)

    def readiness_snapshot(self) -> NocaStopRecoveryReadiness:
        worker_running = (
            self._supervisor_task is not None
            and not self._supervisor_task.done()
            and self._worker_task is not None
            and not self._worker_task.done()
        )
        return NocaStopRecoveryReadiness(
            state=self._state,
            worker_running=worker_running,
            restart_count=self._restart_count,
            consecutive_failures=self._consecutive_failures,
            orphaned_thread_count=len(self._orphaned_thread_futures),
            last_error=self._last_error,
        )

    def _track_orphaned_future(
        self,
        fut: asyncio.Future[Any],
        *,
        generation_id: int,
        worker_id: str,
        context_label: str,
    ) -> None:
        self._orphaned_thread_futures.add(fut)

        def _cleanup(done_fut: asyncio.Future[Any]) -> None:
            self._orphaned_thread_futures.discard(done_fut)
            # Consume any late exception so asyncio never logs "Future exception was never retrieved"
            if not done_fut.cancelled():
                try:
                    done_fut.exception()
                except Exception:
                    pass

        fut.add_done_callback(_cleanup)
        logger.error(
            "noca.stop_recovery.unresponsive_thread",
            extra={
                "generation_id": generation_id,
                "worker_id": worker_id,
                "context": context_label,
                "join_timeout_seconds": self._shutdown_join_timeout,
            },
        )
        if self._audit_service is not None and (
            self._shutdown_fence is None or not self._shutdown_fence.is_invalidated
        ):
            try:
                self._audit_service.record_event(
                    correlation_id=uuid4(),
                    event_type="noca.stop_recovery.unresponsive_shutdown",
                    actor="system:noca_stop_recovery_supervisor",
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "generation_id": generation_id,
                        "worker_id": worker_id,
                        "context": context_label,
                        "join_timeout_seconds": self._shutdown_join_timeout,
                    },
                    conn=None,
                )
            except Exception:
                logger.exception("noca.stop_recovery.unresponsive_audit_failed")

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._supervisor_task is not None and not self._supervisor_task.done():
                return
            self._state = NocaStopRecoveryState.STARTING
            self._stop_event = asyncio.Event()
            self._restart_count = 0
            self._consecutive_failures = 0
            self._last_error = None
            self._supervisor_task = asyncio.create_task(
                self._supervise_loop(),
                name="noca-stop-recovery-supervisor",
            )
            # Yield once so the initial worker generation is spawned before returning
            await asyncio.sleep(0)

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            if self._stop_event is not None:
                self._stop_event.set()
            if self._state in (
                NocaStopRecoveryState.STOPPED,
                NocaStopRecoveryState.STOPPED_UNCLEAN,
            ) and self._supervisor_task is None:
                return

            self._state = NocaStopRecoveryState.STOPPING
            handle = self._active_handle
            if handle is not None:
                # Permanently cancel current generation's OS thread/subprocess cooperatively
                handle.generation_cancel_event.set()

            if self._worker_task is not None and not self._worker_task.done():
                self._worker_task.cancel()
            if self._supervisor_task is not None and not self._supervisor_task.done():
                self._supervisor_task.cancel()

            for task in (self._worker_task, self._supervisor_task):
                if task is not None:
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        pass

            unclean = False
            if handle is not None and handle.worker_thread_future is not None:
                fut = handle.worker_thread_future
                if not fut.done():
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(fut),
                            timeout=self._shutdown_join_timeout,
                        )
                    except TimeoutError:
                        unclean = True
                        self._track_orphaned_future(
                            fut,
                            generation_id=handle.generation_id,
                            worker_id=handle.worker_id,
                            context_label="shutdown",
                        )
                    except Exception:
                        pass

            self._worker_task = None
            self._supervisor_task = None
            self._active_handle = None
            self._state = (
                NocaStopRecoveryState.STOPPED_UNCLEAN
                if (unclean or len(self._orphaned_thread_futures) > 0)
                else NocaStopRecoveryState.STOPPED
            )

    async def _supervise_loop(self) -> None:
        assert self._stop_event is not None
        while not self._stop_event.is_set():
            self._generation_counter += 1
            gen_id = self._generation_counter
            handle = _ActiveGenerationHandle(
                generation_id=gen_id,
                worker_id=f"noca-stop-recovery-g{gen_id}-{uuid4().hex[:6]}",
                generation_cancel_event=threading.Event(),
                started_monotonic=time.monotonic(),
            )
            self._active_handle = handle
            self._worker_task = asyncio.create_task(
                self._run_generation(handle),
                name=f"noca-stop-recovery-worker-g{gen_id}",
            )
            if self._consecutive_failures == 0 and len(self._orphaned_thread_futures) == 0:
                self._state = NocaStopRecoveryState.HEALTHY

            try:
                await self._worker_task
                # Normal return only when stop_event is set
                if self._stop_event.is_set():
                    break
                exc: BaseException = RuntimeError("Stop recovery worker exited unexpectedly")
            except asyncio.CancelledError:
                handle.generation_cancel_event.set()
                raise
            except BaseException as caught:
                exc = caught

            # Unexpected worker crash: fence generation, drain thread handle, backoff & restart
            handle.generation_cancel_event.set()
            self._consecutive_failures += 1
            self._restart_count += 1
            self._last_error = f"{type(exc).__name__}: {exc}"
            logger.error(
                "noca.stop_recovery.worker_crashed",
                extra={
                    "generation_id": gen_id,
                    "restart_count": self._restart_count,
                    "max_restarts": self._max_restarts,
                    "error": self._last_error,
                },
            )

            # Drain any active blocking thread future within shutdown_join_timeout
            if handle.worker_thread_future is not None and not handle.worker_thread_future.done():
                try:
                    await asyncio.wait_for(
                        asyncio.shield(handle.worker_thread_future),
                        timeout=self._shutdown_join_timeout,
                    )
                except TimeoutError:
                    self._track_orphaned_future(
                        handle.worker_thread_future,
                        generation_id=gen_id,
                        worker_id=handle.worker_id,
                        context_label="crash_restart",
                    )
                    self._state = NocaStopRecoveryState.FAILED
                    return
                except Exception:
                    pass

            if self._restart_count > self._max_restarts:
                self._state = NocaStopRecoveryState.FAILED
                return

            self._state = NocaStopRecoveryState.DEGRADED
            backoff = min(
                _SUPERVISOR_MAX_RESTART_BACKOFF_SECONDS,
                self._restart_backoff_base * (2 ** (self._restart_count - 1)),
            )
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=backoff)
                break
            except TimeoutError:
                continue

    async def _run_generation(self, handle: _ActiveGenerationHandle) -> None:
        assert self._stop_event is not None
        loop = asyncio.get_running_loop()
        while not self._stop_event.is_set() and not handle.generation_cancel_event.is_set():
            def _run_in_thread() -> int:
                if handle.generation_cancel_event.is_set():
                    return 0
                if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                    return 0
                return self._worker.run_once(
                    worker_id=handle.worker_id,
                    cancel_event=handle.generation_cancel_event,
                )

            # Shield the executor Future from asyncio.Task cancellation so
            # handle.worker_thread_future resolves ONLY when the OS thread exits.
            thread_future = loop.run_in_executor(None, _run_in_thread)
            handle.worker_thread_future = thread_future
            try:
                await asyncio.shield(thread_future)
            finally:
                if thread_future.done():
                    handle.worker_thread_future = None

            self._consecutive_failures = 0
            if len(self._orphaned_thread_futures) == 0 and not self._stop_event.is_set():
                self._state = NocaStopRecoveryState.HEALTHY

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._poll_interval)
                break
            except TimeoutError:
                continue


# ---------------------------------------------------------------------------
# Plane 3: Ordinary Reconciler (Non-STOPPING Active ONLY)
# ---------------------------------------------------------------------------


class NocaReconciler:
    """Plane 3 reconciler driving non-``STOPPING`` active executions via §12.9e–g & §12.5."""

    def __init__(
        self,
        *,
        store: NocaPhase2StorePort,
        protocol: NocaProtocolClient,
        enabled: bool = False,
        privilege_monitor: NocaPrivilegeDriftMonitor | None = None,
        worker_id_prefix: str = "noca-reconciler",
        batch_size: int = 10,
        lease_ttl_seconds: float = 60.0,
        reconcile_command_timeout_seconds: float = 15.0,
        observation_ttl_seconds: float = 60.0,
        grace_seconds: float = 45.0,
        max_lookup_failures: int = 5,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        heartbeat_interval_seconds: float | None = None,
        now_fn: Callable[[], datetime] | None = None,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._store = store
        self._protocol = protocol
        self._enabled = enabled
        self._privilege_monitor = privilege_monitor
        self._worker_id_prefix = worker_id_prefix
        self._batch_size = max(1, int(batch_size))
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._reconcile_timeout = float(reconcile_command_timeout_seconds)
        self._observation_ttl = float(observation_ttl_seconds)
        self._grace_seconds = float(grace_seconds)
        self._max_lookup_failures = max(1, int(max_lookup_failures))
        self._required_transport_source = required_transport_source
        self._heartbeat_interval = heartbeat_interval_seconds
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._shutdown_fence = shutdown_fence

    def _is_shutdown_invalidated(self) -> bool:
        return self._shutdown_fence is not None and self._shutdown_fence.is_invalidated

    @property
    def is_ready(self) -> bool:
        if not self._enabled:
            return False
        if self._privilege_monitor is not None and self._privilege_monitor.drift_latched:
            return False
        return True

    def run_once(
        self,
        *,
        worker_id: str | None = None,
        cancel_event: threading.Event | None = None,
    ) -> int:
        """Reconcile up to ``batch_size`` non-``STOPPING`` active executions.

        Halts immediately (returns 0) when Plane 3 is disabled or F-02 privilege drift is latched.
        """
        if not self.is_ready:
            return 0
        effective_worker_id = worker_id or f"{self._worker_id_prefix}-{uuid4().hex[:8]}"
        processed = 0
        for _ in range(self._batch_size):
            if not self.is_ready or (cancel_event is not None and cancel_event.is_set()):
                break
            lease_token = uuid4()
            rec = self._store.claim_next_for_reconciliation(
                worker_id=effective_worker_id,
                lease_token=lease_token,
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if rec is None:
                break
            self._reconcile_claimed(
                rec,
                worker_id=effective_worker_id,
                lease_token=lease_token,
                parent_cancel_event=cancel_event,
            )
            processed += 1
        return processed

    def _reconcile_claimed(
        self,
        rec: NocaExecutionRecord,
        *,
        worker_id: str,
        lease_token: UUID,
        parent_cancel_event: threading.Event | None,
    ) -> None:
        local_cancel = parent_cancel_event if parent_cancel_event is not None else threading.Event()
        terminal_or_released = False
        heartbeat = _NocaLeaseHeartbeat(
            store=self._store,
            execution_id=rec.execution_id,
            worker_id=worker_id,
            lease_token=lease_token,
            lease_ttl_seconds=self._lease_ttl_seconds,
            cancel_event=local_cancel,
            interval_seconds=self._heartbeat_interval,
            shutdown_fence=self._shutdown_fence,
        )
        try:
            if self._is_shutdown_invalidated():
                return
            sandbox = self._store.get_sandbox(rec.sandbox_id)
            if sandbox is None:
                self._store.update_execution_state_fenced(
                    execution_id=rec.execution_id,
                    expected_version=rec.version,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    worker_mode=WorkerMode.NON_STOP_WORKER,
                    new_status=NocaExecutionStatus.RECOVERY_REQUIRED,
                    error_code="sandbox_missing",
                    error_message="Sandbox record missing during reconciliation",
                )
                return

            with heartbeat:
                if local_cancel.is_set() or heartbeat.lease_lost:
                    return
                try:
                    obs = self._protocol.observe_task_status(
                        sandbox.sandbox_name,
                        rec.noca_task_id,
                        ttl_seconds=self._observation_ttl,
                        timeout_seconds=self._reconcile_timeout,
                        cancel_event=local_cancel,
                    )
                except NocaAgentError as exc:
                    if exc.code != "task_not_found":
                        raise
                    terminal_or_released = self._handle_reconcile_task_not_found(
                        rec,
                        sandbox_name=sandbox.sandbox_name,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        cancel_event=local_cancel,
                        heartbeat=heartbeat,
                    )
                    return

                if local_cancel.is_set() or heartbeat.lease_lost:
                    return

                assert obs.reported_state is not None
                if obs.reported_state.is_terminal:
                    target_status = NocaExecutionStatus(obs.reported_state.value.upper())
                    final_payload = obs.task_status.final if obs.task_status is not None else None
                    self._store.complete_reconcile_terminal_observed(
                        observation=obs,
                        execution_id=rec.execution_id,
                        tenant_id=rec.tenant_id,
                        sandbox_id=rec.sandbox_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        expected_terminal_status=target_status,
                        final_payload=final_payload,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
                    terminal_or_released = True
                else:
                    self._store.observe_active_state_atomic(
                        observation=obs,
                        execution_id=rec.execution_id,
                        tenant_id=rec.tenant_id,
                        sandbox_id=rec.sandbox_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        stop_operation_id=None,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
        except (NocaStaleLeaseError, NocaCancelledError):
            return
        except (NocaTransportError, NocaEvidenceValidationError, NocaProtocolError, NocaAgentError) as exc:
            if not heartbeat.lease_lost and not local_cancel.is_set():
                new_failures = rec.lookup_failure_count + 1
                next_status = (
                    NocaExecutionStatus.RECOVERY_REQUIRED
                    if new_failures >= self._max_lookup_failures
                    else rec.status
                )
                try:
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.NON_STOP_WORKER,
                        new_status=next_status,
                        mark_polled=True,
                        error_code=getattr(exc, "code", "reconcile_transient_error"),
                        error_message=str(exc)[:500],
                        lookup_failure_count=new_failures,
                        update_next_reconcile=True,
                        backoff_seconds=_bounded_backoff(new_failures - 1),
                    )
                except NocaStaleLeaseError:
                    pass
        finally:
            heartbeat.stop()
            if not terminal_or_released:
                try:
                    self._store.release_reconciliation_lease(
                        execution_id=rec.execution_id,
                        worker_id=worker_id,
                        lease_token=lease_token,
                    )
                except Exception:
                    logger.exception("noca.reconciler.release_lease_failed")

    def _handle_reconcile_task_not_found(
        self,
        rec: NocaExecutionRecord,
        *,
        sandbox_name: str,
        worker_id: str,
        lease_token: UUID,
        cancel_event: threading.Event,
        heartbeat: _NocaLeaseHeartbeat,
    ) -> bool:
        if cancel_event.is_set() or heartbeat.lease_lost:
            return False

        # Branch (i): STARTING + CLAIMED_NOT_LAUNCHED + launch_attempted_at IS NULL -> §12.9f-i
        if (
            rec.status == NocaExecutionStatus.STARTING
            and rec.launch_provenance == LaunchProvenance.CLAIMED_NOT_LAUNCHED
            and rec.launch_attempted_at is None
        ):
            obs = self._protocol.observe_defensive_absence(
                sandbox_name,
                rec.noca_task_id,
                ttl_seconds=self._observation_ttl,
                timeout_seconds=self._reconcile_timeout,
                cancel_event=cancel_event,
            )
            if cancel_event.is_set() or heartbeat.lease_lost:
                return False
            self._store.complete_reconcile_absent_never_launched(
                observation=obs,
                execution_id=rec.execution_id,
                tenant_id=rec.tenant_id,
                sandbox_id=rec.sandbox_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                required_transport_source=self._required_transport_source,
                max_obs_age_seconds=self._observation_ttl,
            )
            return True

        # LAUNCH_CONFIRMED vanished -> RECOVERY_REQUIRED (§12.5 NON_STOP_WORKER)
        if rec.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED:
            self._store.update_execution_state_fenced(
                execution_id=rec.execution_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                worker_mode=WorkerMode.NON_STOP_WORKER,
                new_status=NocaExecutionStatus.RECOVERY_REQUIRED,
                mark_polled=True,
                error_code="confirmed_task_vanished",
                error_message="Previously LAUNCH_CONFIRMED task returned task_not_found during reconciliation",
            )
            return False

        # Branch (ii): STARTING | INTERRUPTED + UNKNOWN | LAUNCH_ATTEMPTED -> grace + CORROBORATED_ABSENCE (§12.9f-ii)
        if rec.status in (NocaExecutionStatus.STARTING, NocaExecutionStatus.INTERRUPTED):
            anchor = rec.launch_attempted_at or rec.visibility_grace_anchor_at
            if anchor is None:
                self._store.update_execution_state_fenced(
                    execution_id=rec.execution_id,
                    expected_version=rec.version,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    worker_mode=WorkerMode.NON_STOP_WORKER,
                    new_status=rec.status,
                    stamp_grace_anchor=True,
                    mark_polled=True,
                    update_next_reconcile=True,
                    backoff_seconds=min(self._grace_seconds, _DEFAULT_BACKOFF_SECONDS),
                )
                return False

            grace_deadline = anchor + timedelta(seconds=self._grace_seconds)
            now = self._now_fn()
            if now < grace_deadline:
                remaining = max(1.0, (grace_deadline - now).total_seconds())
                self._store.update_execution_state_fenced(
                    execution_id=rec.execution_id,
                    expected_version=rec.version,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    worker_mode=WorkerMode.NON_STOP_WORKER,
                    new_status=rec.status,
                    mark_polled=True,
                    update_next_reconcile=True,
                    backoff_seconds=min(remaining, _MAX_BACKOFF_SECONDS),
                )
                return False

            obs = self._protocol.observe_corroborated_absence(
                sandbox_name,
                rec.noca_task_id,
                ttl_seconds=self._observation_ttl,
                timeout_seconds=self._reconcile_timeout,
                cancel_event=cancel_event,
            )
            if cancel_event.is_set() or heartbeat.lease_lost:
                return False
            self._store.complete_reconcile_absent_after_grace(
                observation=obs,
                execution_id=rec.execution_id,
                tenant_id=rec.tenant_id,
                sandbox_id=rec.sandbox_id,
                expected_version=rec.version,
                worker_id=worker_id,
                lease_token=lease_token,
                grace_seconds=self._grace_seconds,
                required_transport_source=self._required_transport_source,
                max_obs_age_seconds=self._observation_ttl,
            )
            return True

        # Any other active status with task_not_found -> escalate RECOVERY_REQUIRED
        self._store.update_execution_state_fenced(
            execution_id=rec.execution_id,
            expected_version=rec.version,
            worker_id=worker_id,
            lease_token=lease_token,
            worker_mode=WorkerMode.NON_STOP_WORKER,
            new_status=NocaExecutionStatus.RECOVERY_REQUIRED,
            mark_polled=True,
            error_code="task_missing_unexpected_state",
            error_message=f"Task returned task_not_found while in status {rec.status.value}",
        )
        return False


# ---------------------------------------------------------------------------
# Plane 3: Queued Execution Dispatcher (Unified Pre-Launch Protocol, F-01)
# ---------------------------------------------------------------------------


class NocaQueueDispatcher:
    """Plane 3 FIFO dispatcher implementing the unified pre-launch protocol (§6, §12.4, §12.7)."""

    def __init__(
        self,
        *,
        store: NocaPhase2StorePort,
        protocol: NocaProtocolClient,
        enabled: bool = False,
        allow_live_execution: bool = False,
        privilege_monitor: NocaPrivilegeDriftMonitor | None = None,
        worker_id_prefix: str = "noca-dispatcher",
        batch_size: int = 5,
        lease_ttl_seconds: float = 60.0,
        launch_command_timeout_seconds: float = 30.0,
        reconcile_command_timeout_seconds: float = 15.0,
        observation_ttl_seconds: float = 60.0,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        heartbeat_interval_seconds: float | None = None,
        desktop_ownership: DesktopOwnershipPort | None = None,
        external_cli_mode: NocaExternalCliMode = NocaExternalCliMode.SEPARATE_TARGET_ISOLATED,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._store = store
        self._protocol = protocol
        self._enabled = enabled
        self._allow_live_execution = allow_live_execution
        self._privilege_monitor = privilege_monitor
        self._worker_id_prefix = worker_id_prefix
        self._batch_size = max(1, int(batch_size))
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._launch_timeout = float(launch_command_timeout_seconds)
        self._reconcile_timeout = float(reconcile_command_timeout_seconds)
        self._observation_ttl = float(observation_ttl_seconds)
        self._required_transport_source = required_transport_source
        self._heartbeat_interval = heartbeat_interval_seconds
        self._desktop_ownership = desktop_ownership
        self._external_cli_mode = external_cli_mode
        self._shutdown_fence = shutdown_fence

    @property
    def is_ready(self) -> bool:
        if not self._enabled or not self._allow_live_execution:
            return False
        if self._privilege_monitor is not None and self._privilege_monitor.drift_latched:
            return False
        return True

    def run_once(
        self,
        *,
        worker_id: str | None = None,
        cancel_event: threading.Event | None = None,
    ) -> int:
        """Promote and launch up to ``batch_size`` queued executions.

        Hard-gated off in Phase 2 when ``allow_live_execution=False`` or ``enabled=False``
        or when F-02 privilege drift is latched.
        """
        if not self._enabled:
            return 0
        if self._privilege_monitor is not None and self._privilege_monitor.drift_latched:
            return 0
        if not self._allow_live_execution:
            return 0

        effective_worker_id = worker_id or f"{self._worker_id_prefix}-{uuid4().hex[:8]}"
        processed = 0
        for _ in range(self._batch_size):
            if cancel_event is not None and cancel_event.is_set():
                break
            if self._privilege_monitor is not None and self._privilege_monitor.drift_latched:
                break
            lease_token = uuid4()
            rec = self._store.claim_next_queued_for_dispatch(
                worker_id=effective_worker_id,
                lease_token=lease_token,
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if rec is None:
                break
            self._dispatch_claimed(
                rec,
                worker_id=effective_worker_id,
                lease_token=lease_token,
                parent_cancel_event=cancel_event,
            )
            processed += 1
        return processed

    def _fail_pre_launch(
        self,
        rec: NocaExecutionRecord,
        *,
        worker_id: str,
        lease_token: UUID,
        error_code: str,
        error_message: str,
    ) -> None:
        """Transition ``STARTING (CLAIMED_NOT_LAUNCHED) -> FAILED`` via §12.5 allowlisted pre-launch code."""
        self._store.update_execution_state_fenced(
            execution_id=rec.execution_id,
            expected_version=rec.version,
            worker_id=worker_id,
            lease_token=lease_token,
            worker_mode=WorkerMode.DISPATCHER_START,
            new_status=NocaExecutionStatus.FAILED,
            error_code=error_code,
            error_message=error_message[:500],
        )

    def _dispatch_claimed(
        self,
        rec: NocaExecutionRecord,
        *,
        worker_id: str,
        lease_token: UUID,
        parent_cancel_event: threading.Event | None,
    ) -> None:
        local_cancel = parent_cancel_event if parent_cancel_event is not None else threading.Event()
        terminal_or_released = False
        heartbeat = _NocaLeaseHeartbeat(
            store=self._store,
            execution_id=rec.execution_id,
            worker_id=worker_id,
            lease_token=lease_token,
            lease_ttl_seconds=self._lease_ttl_seconds,
            cancel_event=local_cancel,
            interval_seconds=self._heartbeat_interval,
            shutdown_fence=self._shutdown_fence,
        )
        launched_rec = rec
        marked_attempted = False
        desktop_lease: DesktopOwnershipLease | None = None
        canonical_desktop_id: str | None = None
        try:
            if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                return
            # Step 1: Pre-launch local validation BEFORE mark_launch_attempted (§6)
            sandbox = self._store.get_sandbox(rec.sandbox_id)
            if sandbox is None:
                self._fail_pre_launch(
                    rec,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    error_code="invalid_configuration",
                    error_message="Target sandbox record missing before launch",
                )
                terminal_or_released = True
                return
            if not rec.queued_query or not rec.queued_query.strip():
                self._fail_pre_launch(
                    rec,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    error_code="invalid_arguments",
                    error_message="Queued execution missing non-blank query before launch",
                )
                terminal_or_released = True
                return
            try:
                sandbox_name = validate_sandbox_name(sandbox.sandbox_name)
                noca_task_id = validate_task_id(rec.noca_task_id)
            except ValueError as exc:
                self._fail_pre_launch(
                    rec,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    error_code="invalid_arguments",
                    error_message=str(exc),
                )
                terminal_or_released = True
                return

            # Step 1b (P3-0B): Shared Desktop Ownership Acquisition (MOD-14 <-> MOD-19)
            if self._desktop_ownership is not None:
                target = self._store.get_desktop_target(rec.desktop_target_id)
                if target is None:
                    self._fail_pre_launch(
                        rec,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        error_code="invalid_configuration",
                        error_message="Desktop target record missing before launch",
                    )
                    terminal_or_released = True
                    return
                canonical_desktop_id = (
                    target.canonical_desktop_id
                    or canonicalize_desktop_target_identity(target.host_identity)
                )
                try:
                    desktop_lease = self._desktop_ownership.acquire_desktop_ownership(
                        canonical_desktop_id=canonical_desktop_id,
                        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                        owner_worker_id=worker_id,
                        owner_token=lease_token,
                        lease_ttl_seconds=self._lease_ttl_seconds,
                        owner_tenant_id=rec.tenant_id,
                        owner_user_id=rec.owner_user_id,
                        owner_execution_id=rec.execution_id,
                        owner_sandbox_id=rec.sandbox_id,
                        owner_task_id=rec.orbi_task_id,
                    )
                except (DesktopOwnershipConflictError, DesktopOwnershipUncertainError) as exc:
                    # Fail closed before mark_launch_attempted: NEVER launch over another owner!
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.DISPATCHER_START,
                        new_status=NocaExecutionStatus.INTERRUPTED,
                        error_code=exc.code,
                        error_message=str(exc)[:500],
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                    )
                    return

            # Step 1c (P3-0B): External Native CLI Activity Detection (non-interfering, fail-closed)
            if self._external_cli_mode == NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT:
                known_task_ids = self._store.list_active_noca_task_ids_for_sandbox(rec.sandbox_id)
                ext_report = detect_external_cli_tasks(
                    protocol=self._protocol,
                    sandbox_name=sandbox_name,
                    known_orbi_task_ids=known_task_ids,
                    mode=self._external_cli_mode,
                    timeout_seconds=self._reconcile_timeout,
                    cancel_event=local_cancel,
                )
                if ext_report.has_external_activity:
                    if desktop_lease is not None and self._desktop_ownership is not None and canonical_desktop_id is not None:
                        self._desktop_ownership.mark_desktop_ownership_uncertain(
                            canonical_desktop_id=canonical_desktop_id,
                            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                            owner_worker_id=worker_id,
                            owner_token=lease_token,
                            generation_id=desktop_lease.generation_id,
                            reason="external_cli_activity_detected",
                            evidence={
                                "external_active_task_ids": list(ext_report.external_active_task_ids),
                                "sandbox_name": sandbox_name,
                            },
                        )
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.DISPATCHER_START,
                        new_status=NocaExecutionStatus.INTERRUPTED,
                        error_code="external_cli_conflict",
                        error_message=(
                            f"Refused launch: external standalone NOCA CLI task(s) active in "
                            f"{sandbox_name}: {', '.join(ext_report.external_active_task_ids)}"
                        )[:500],
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                    )
                    return

            # Step 2: Start heartbeat + commit TX2 mark_launch_attempted (§12.4 — point of no return)
            launch_deadline_monotonic = time.monotonic() + (self._lease_ttl_seconds * 0.5)
            with heartbeat:
                launched_rec = self._store.mark_launch_attempted(
                    execution_id=rec.execution_id,
                    expected_version=rec.version,
                    worker_id=worker_id,
                    lease_token=lease_token,
                )
                marked_attempted = True

                # Pre-Popen deadline, shutdown-fence, and ownership-fencing guard (F-01 + P3-0B)
                if (
                    local_cancel.is_set()
                    or heartbeat.lease_lost
                    or (self._shutdown_fence is not None and self._shutdown_fence.is_invalidated)
                    or time.monotonic() >= launch_deadline_monotonic
                ):
                    raise NocaCancelledError("Launch aborted before Popen due to deadline, shutdown, or lease loss")
                if desktop_lease is not None and self._desktop_ownership is not None and canonical_desktop_id is not None:
                    self._desktop_ownership.verify_desktop_ownership_fenced(
                        canonical_desktop_id=canonical_desktop_id,
                        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                        owner_worker_id=worker_id,
                        owner_token=lease_token,
                        generation_id=desktop_lease.generation_id,
                    )

                # Step 3: Start task + immediately verify with TASK_STATUS observation
                self._protocol.start_new_task(
                    sandbox_name,
                    noca_task_id,
                    rec.queued_query,
                    timeout_seconds=self._launch_timeout,
                    cancel_event=local_cancel,
                )
                if local_cancel.is_set() or heartbeat.lease_lost:
                    raise NocaCancelledError("Lease lost or cancelled after start_new_task")

                # Post-launch check-to-launch race corroboration (P3-0B §4)
                if self._external_cli_mode == NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT:
                    known_after = self._store.list_active_noca_task_ids_for_sandbox(rec.sandbox_id) | {noca_task_id}
                    post_report = detect_external_cli_tasks(
                        protocol=self._protocol,
                        sandbox_name=sandbox_name,
                        known_orbi_task_ids=known_after,
                        mode=self._external_cli_mode,
                        timeout_seconds=self._reconcile_timeout,
                        cancel_event=local_cancel,
                    )
                    if post_report.has_external_activity:
                        raise NocaExternalCliConflictError(
                            f"Check-to-launch race detected: external CLI task(s) "
                            f"{', '.join(post_report.external_active_task_ids)} appeared during launch",
                            code="external_cli_race_detected",
                        )

                obs = self._protocol.observe_task_status(
                    sandbox_name,
                    noca_task_id,
                    ttl_seconds=self._observation_ttl,
                    timeout_seconds=self._reconcile_timeout,
                    cancel_event=local_cancel,
                )
                if local_cancel.is_set() or heartbeat.lease_lost:
                    raise NocaCancelledError("Lease lost or cancelled before evidence commit")

                assert obs.reported_state is not None
                if obs.reported_state.is_terminal:
                    target_status = NocaExecutionStatus(obs.reported_state.value.upper())
                    final_payload = obs.task_status.final if obs.task_status is not None else None
                    self._store.complete_reconcile_terminal_observed(
                        observation=obs,
                        execution_id=launched_rec.execution_id,
                        tenant_id=launched_rec.tenant_id,
                        sandbox_id=launched_rec.sandbox_id,
                        expected_version=launched_rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        expected_terminal_status=target_status,
                        final_payload=final_payload,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
                    terminal_or_released = True
                else:
                    self._store.observe_active_state_atomic(
                        observation=obs,
                        execution_id=launched_rec.execution_id,
                        tenant_id=launched_rec.tenant_id,
                        sandbox_id=launched_rec.sandbox_id,
                        expected_version=launched_rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        stop_operation_id=None,
                        required_transport_source=self._required_transport_source,
                        max_obs_age_seconds=self._observation_ttl,
                    )
        except (NocaStaleLeaseError, DesktopOwnershipFencedError):
            return
        except Exception as exc:
            # Uncertain outcome AFTER acquire/mark_launch_attempted (F-01 + P3-0B):
            # Hold desktop ownership in UNCERTAIN_HELD (NEVER release!) and keep execution INTERRUPTED.
            local_cancel.set()
            if (
                desktop_lease is not None
                and self._desktop_ownership is not None
                and canonical_desktop_id is not None
                and (self._shutdown_fence is None or not self._shutdown_fence.is_invalidated)
            ):
                try:
                    self._desktop_ownership.mark_desktop_ownership_uncertain(
                        canonical_desktop_id=canonical_desktop_id,
                        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                        owner_worker_id=worker_id,
                        owner_token=lease_token,
                        generation_id=desktop_lease.generation_id,
                        reason=getattr(exc, "code", "launch_uncertain_outcome"),
                        evidence={"error_type": type(exc).__name__, "execution_id": str(rec.execution_id)},
                    )
                except DesktopOwnershipFencedError:
                    pass
                except Exception:
                    logger.exception("noca.dispatcher.mark_desktop_uncertain_failed")
            if (
                marked_attempted
                and not heartbeat.lease_lost
                and (self._shutdown_fence is None or not self._shutdown_fence.is_invalidated)
            ):
                try:
                    self._store.update_execution_state_fenced(
                        execution_id=launched_rec.execution_id,
                        expected_version=launched_rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.DISPATCHER_START,
                        new_status=NocaExecutionStatus.INTERRUPTED,
                        error_code=getattr(exc, "code", "launch_uncertain_outcome"),
                        error_message=str(exc)[:500],
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                    )
                except NocaStaleLeaseError:
                    pass
            elif (
                not marked_attempted
                and isinstance(exc, NocaExternalCliConflictError)
                and not heartbeat.lease_lost
                and (self._shutdown_fence is None or not self._shutdown_fence.is_invalidated)
            ):
                try:
                    self._store.update_execution_state_fenced(
                        execution_id=rec.execution_id,
                        expected_version=rec.version,
                        worker_id=worker_id,
                        lease_token=lease_token,
                        worker_mode=WorkerMode.DISPATCHER_START,
                        new_status=NocaExecutionStatus.INTERRUPTED,
                        error_code=exc.code,
                        error_message=str(exc)[:500],
                        update_next_reconcile=True,
                        backoff_seconds=_DEFAULT_BACKOFF_SECONDS,
                    )
                except NocaStaleLeaseError:
                    pass
        finally:
            heartbeat.stop()
            if not terminal_or_released and (
                self._shutdown_fence is None or not self._shutdown_fence.is_invalidated
            ):
                try:
                    self._store.release_reconciliation_lease(
                        execution_id=rec.execution_id,
                        worker_id=worker_id,
                        lease_token=lease_token,
                    )
                except Exception:
                    if self._shutdown_fence is None or not self._shutdown_fence.is_invalidated:
                        logger.exception("noca.dispatcher.release_lease_failed")
