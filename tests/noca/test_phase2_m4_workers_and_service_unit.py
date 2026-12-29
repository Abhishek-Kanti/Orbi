"""Pure unit tests for NOCA Phase 2 M4: lease heartbeat, Plane 2 supervisor, Plane 3 workers, and NocaService.

Strictly in-memory: ZERO PostgreSQL connections, ZERO Alembic execution, ZERO live NOCA subprocesses.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import threading
import time
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.modules.mod09_authz.service import CheckResult
from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    LaunchProvenance,
    NocaAuthorizer,
    NocaCallerContext,
    NocaCliResult,
    NocaDisabledError,
    NocaDrainGateError,
    NocaEmergencyStopRecoveryWorker,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaPrincipalMembership,
    NocaPrivilegeContractError,
    NocaProtocolClient,
    NocaQueueDispatcher,
    NocaReconciler,
    NocaSandboxRecord,
    NocaSandboxStatus,
    NocaService,
    NocaStopRecoveryState,
    NocaStopRecoverySupervisor,
    NocaTimeoutError,
    TransportSource,
    WorkerMode,
    compute_noca_request_fingerprint,
)
from orbi.modules.mod19_noca.workers import _NocaLeaseHeartbeat


# ---------------------------------------------------------------------------
# In-Memory Test Doubles
# ---------------------------------------------------------------------------


def _make_sandbox(*, tenant_id: UUID, owner_user_id: UUID, sandbox_id: UUID | None = None) -> NocaSandboxRecord:
    now = datetime.now(timezone.utc)
    return NocaSandboxRecord(
        sandbox_id=sandbox_id or uuid4(),
        tenant_id=tenant_id,
        owner_user_id=owner_user_id,
        desktop_target_id=uuid4(),
        sandbox_name="sbx-demo",
        agent_runtime="native",
        openshell_workspace="default",
        noca_version_pin="v0.0.2",
        openshell_version_pin="v0.1.4",
        is_lite=False,
        status=NocaSandboxStatus.READY,
        metadata={},
        created_at=now,
        updated_at=now,
    )


def _make_exec_record(
    *,
    sandbox: NocaSandboxRecord,
    status: NocaExecutionStatus = NocaExecutionStatus.STOPPING,
    kill_switch_state: KillSwitchTier = KillSwitchTier.STOP_REQUESTED,
    launch_provenance: LaunchProvenance = LaunchProvenance.LAUNCH_ATTEMPTED,
    launch_attempted_at: datetime | None = None,
    visibility_grace_anchor_at: datetime | None = None,
    active_stop_operation_id: UUID | None = None,
    queued_query: str | None = "SECRET_PROMPT_M4",
    lookup_failure_count: int = 0,
    version: int = 2,
) -> NocaExecutionRecord:
    now = datetime.now(timezone.utc)
    if active_stop_operation_id is None and status == NocaExecutionStatus.STOPPING:
        active_stop_operation_id = uuid4()
    return NocaExecutionRecord(
        execution_id=uuid4(),
        tenant_id=sandbox.tenant_id,
        owner_user_id=sandbox.owner_user_id,
        orbi_task_id=None,
        sandbox_id=sandbox.sandbox_id,
        desktop_target_id=sandbox.desktop_target_id,
        noca_task_id="task-m4-01",
        authorization_ref="grant:1",
        status=status,
        noca_reported_state=None,
        noca_revision=1,
        last_event_seq=0,
        last_event_at=None,
        last_polled_at=None,
        stale_runner_suspected=False,
        kill_switch_state=kill_switch_state,
        kill_switch_evidence={},
        claimed_by_worker_id="w-1",
        lease_token=uuid4(),
        lease_expires_at=now + timedelta(seconds=60),
        version=version,
        final_payload=None,
        error_code=None,
        error_message=None,
        created_at=now,
        updated_at=now,
        completed_at=None,
        queued_query=queued_query,
        launch_provenance=launch_provenance,
        launch_attempted_at=launch_attempted_at,
        visibility_grace_anchor_at=visibility_grace_anchor_at,
        active_stop_operation_id=active_stop_operation_id,
        lookup_failure_count=lookup_failure_count,
    )


def _status_json(*, task_id: str = "task-m4-01", status: str = "stopped", revision: int = 5) -> str:
    return json.dumps(
        {
            "ok": True,
            "data": {
                "task_id": task_id,
                "status": status,
                "query": "redacted",
                "mode": "autonomous",
                "revision": revision,
                "used_requests": 1,
                "checkpoint": {},
                "plan": [],
                "final": {"summary": "ok"} if status == "completed" else None,
                "steps": [],
                "requests": [],
            },
        }
    )


def _task_not_found_result() -> NocaCliResult:
    return NocaCliResult(
        argv=(),
        exit_code=4,
        stdout=json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "missing"}}),
        stderr="",
        duration_ms=2.0,
    )


class _SpyStore:
    """In-memory spy implementing the subset of ``NocaPhase2StorePort`` exercised by M4."""

    def __init__(
        self,
        *,
        sandbox: NocaSandboxRecord | None = None,
        stopping_queue: list[NocaExecutionRecord] | None = None,
        reconcile_queue: list[NocaExecutionRecord] | None = None,
        dispatch_queue: list[NocaExecutionRecord] | None = None,
        drain_count: int = 0,
        status_counts: dict[str, int] | None = None,
    ) -> None:
        self.sandboxes: dict[UUID, NocaSandboxRecord] = {}
        if sandbox is not None:
            self.sandboxes[sandbox.sandbox_id] = sandbox
        self.executions: dict[UUID, NocaExecutionRecord] = {}
        self._stopping = list(stopping_queue or [])
        self._reconcile = list(reconcile_queue or [])
        self._dispatch = list(dispatch_queue or [])
        for rec in (*self._stopping, *self._reconcile, *self._dispatch):
            self.executions[rec.execution_id] = rec
        self.drain_count = drain_count
        self.status_counts = dict(status_counts or {})
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.renew_behavior: Any = "ok"

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None:
        return self.sandboxes.get(sandbox_id)

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None:
        return self.executions.get(execution_id)

    def get_execution_by_idempotency_key(self, *, tenant_id: UUID, idempotency_key: str) -> NocaExecutionRecord | None:
        for rec in self.executions.values():
            if rec.tenant_id == tenant_id and rec.idempotency_key == idempotency_key:
                return rec
        return None

    def list_executions(self, *, tenant_id: UUID, status: NocaExecutionStatus | None = None, limit: int = 100) -> tuple[NocaExecutionRecord, ...]:
        rows = [
            r for r in self.executions.values()
            if r.tenant_id == tenant_id and (status is None or r.status == status)
        ]
        return tuple(rows[:limit])

    def startup_drain_gate(self) -> int:
        return self.drain_count

    def count_executions_by_status(self) -> dict[str, int]:
        return dict(self.status_counts)

    def claim_next_stopping_for_recovery(self, **kwargs: Any) -> NocaExecutionRecord | None:
        self.calls.append(("claim_stopping", kwargs))
        return self._stopping.pop(0) if self._stopping else None

    def claim_next_for_reconciliation(self, **kwargs: Any) -> NocaExecutionRecord | None:
        self.calls.append(("claim_reconcile", kwargs))
        return self._reconcile.pop(0) if self._reconcile else None

    def claim_next_queued_for_dispatch(self, **kwargs: Any) -> NocaExecutionRecord | None:
        self.calls.append(("claim_dispatch", kwargs))
        return self._dispatch.pop(0) if self._dispatch else None

    def renew_reconciliation_lease(self, **kwargs: Any) -> tuple[datetime, int] | None:
        self.calls.append(("renew_lease", kwargs))
        if isinstance(self.renew_behavior, BaseException):
            raise self.renew_behavior
        if self.renew_behavior is None:
            return None
        return (datetime.now(timezone.utc) + timedelta(seconds=60), 2)

    def release_reconciliation_lease(self, **kwargs: Any) -> bool:
        self.calls.append(("release_lease", kwargs))
        return True

    def mark_launch_attempted(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("mark_launch_attempted", kwargs))
        rec = self.executions[kwargs["execution_id"]]
        updated = NocaExecutionRecord(
            **{
                **{k: getattr(rec, k) for k in rec.__slots__},
                "launch_provenance": LaunchProvenance.LAUNCH_ATTEMPTED,
                "launch_attempted_at": datetime.now(timezone.utc),
                "version": rec.version + 1,
            }
        )
        self.executions[rec.execution_id] = updated
        return updated

    def update_execution_state_fenced(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("update_fenced", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_stop_positive_confirmed(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("stop_positive_confirmed", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_stop_never_launched(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("stop_never_launched", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_stop_absent_after_grace(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("stop_absent_after_grace", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_stop_terminal_observed(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("stop_terminal_observed", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_reconcile_terminal_observed(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("reconcile_terminal_observed", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_reconcile_absent_never_launched(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("reconcile_absent_never_launched", kwargs))
        return self.executions[kwargs["execution_id"]]

    def complete_reconcile_absent_after_grace(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("reconcile_absent_after_grace", kwargs))
        return self.executions[kwargs["execution_id"]]

    def observe_active_state_atomic(self, **kwargs: Any) -> NocaExecutionRecord:
        self.calls.append(("observe_active_state", kwargs))
        return self.executions[kwargs["execution_id"]]

    def request_stop_atomic(self, **kwargs: Any) -> tuple[NocaExecutionRecord, str]:
        self.calls.append(("request_stop_atomic", kwargs))
        return self.executions[kwargs["execution_id"]], "STOP_REQUESTED"

    def scrub_queued_query(self, **kwargs: Any) -> bool:
        self.calls.append(("scrub_queued_query", kwargs))
        return True

    def create_execution_with_grant(self, **kwargs: Any) -> tuple[NocaExecutionRecord, bool]:
        self.calls.append(("create_execution_with_grant", kwargs))
        sbx = self.sandboxes[kwargs["sandbox_id"]]
        rec = _make_exec_record(
            sandbox=sbx,
            status=NocaExecutionStatus.QUEUED,
            kill_switch_state=KillSwitchTier.NONE,
            launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
            queued_query=kwargs["queued_query"],
        )
        self.executions[rec.execution_id] = rec
        return rec, True


class _FakePrivilegeMonitor:
    def __init__(self, *, is_verified: bool = True, drift_latched: bool = False) -> None:
        self.is_verified = is_verified
        self.drift_latched = drift_latched
        self.last_checked_at: datetime | None = datetime.now(timezone.utc) if is_verified else None
        self.startup_called = 0
        self.started = False
        self.stopped = False

    def run_startup_check(self) -> Any:
        self.startup_called += 1
        return None

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True


@dataclass
class _AuditEntry:
    event_type: str
    details: dict[str, Any]
    conn: Any | None


class _FakeAudit:
    def __init__(self) -> None:
        self.events: list[_AuditEntry] = []

    def record_event(
        self,
        *,
        correlation_id: UUID,
        event_type: str,
        actor: str,
        outcome: AuditOutcome | str = AuditOutcome.INFO,
        tenant_id: UUID | None = None,
        task_id: UUID | None = None,
        interaction_id: UUID | None = None,
        details: Mapping[str, Any] | None = None,
        conn: Any | None = None,
        created_at: datetime | None = None,
    ) -> UUID:
        self.events.append(_AuditEntry(event_type=event_type, details=dict(details or {}), conn=conn))
        return uuid4()


class _AllowAllIdentityLookup:
    def get_membership(self, *, tenant_id: UUID, user_id: UUID) -> NocaPrincipalMembership:
        return NocaPrincipalMembership(user_id=user_id, tenant_id=tenant_id, user_active=True, membership_role="OWNER")


class _AllowAllOpenFGA:
    def check(self, *, user: str, relation: str, obj: str, correlation_id: UUID | None = None) -> CheckResult:
        return CheckResult(allowed=True, policy_version=1, reason="ALLOWED", failed_closed=False)


# ---------------------------------------------------------------------------
# 1. Bounded Lease Heartbeat (F-01)
# ---------------------------------------------------------------------------


def test_lease_heartbeat_renews_and_aborts_immediately_on_lease_loss_or_error() -> None:
    store = _SpyStore()
    eid, tok = uuid4(), uuid4()

    # Happy renewal
    cancel_ok = threading.Event()
    hb = _NocaLeaseHeartbeat(
        store=store,  # type: ignore[arg-type]
        execution_id=eid,
        worker_id="w-1",
        lease_token=tok,
        lease_ttl_seconds=60.0,
        cancel_event=cancel_ok,
        interval_seconds=0.01,
    )
    with hb:
        deadline = time.monotonic() + 1.0
        while hb.renew_count < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
    assert hb.renew_count >= 2
    assert hb.lease_lost is False
    assert cancel_ok.is_set() is False

    # Lease lost (renew returns None) -> immediately sets lease_lost AND cancel_event!
    store.renew_behavior = None
    cancel_lost = threading.Event()
    hb_lost = _NocaLeaseHeartbeat(
        store=store,  # type: ignore[arg-type]
        execution_id=eid,
        worker_id="w-1",
        lease_token=tok,
        lease_ttl_seconds=60.0,
        cancel_event=cancel_lost,
        interval_seconds=0.01,
    )
    with hb_lost:
        assert cancel_lost.wait(timeout=1.0) is True
    assert hb_lost.lease_lost is True

    # Renewal exception -> immediately sets lease_lost AND cancel_event!
    store.renew_behavior = RuntimeError("db dropped")
    cancel_err = threading.Event()
    hb_err = _NocaLeaseHeartbeat(
        store=store,  # type: ignore[arg-type]
        execution_id=eid,
        worker_id="w-1",
        lease_token=tok,
        lease_ttl_seconds=60.0,
        cancel_event=cancel_err,
        interval_seconds=0.01,
    )
    with hb_err:
        assert cancel_err.wait(timeout=1.0) is True
    assert hb_err.lease_lost is True
    assert isinstance(hb_err.last_error, RuntimeError)


# ---------------------------------------------------------------------------
# 2. Plane 2: Emergency Stop Recovery Worker (STOPPING Convergence)
# ---------------------------------------------------------------------------


def test_stop_recovery_worker_routes_positive_stop_terminal_active_and_absence_branches() -> None:
    tid, uid = uuid4(), uuid4()
    sbx = _make_sandbox(tenant_id=tid, owner_user_id=uid)
    now = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)

    # A. Positive stopped -> §12.9a
    rec_stop = _make_exec_record(sandbox=sbx, launch_provenance=LaunchProvenance.LAUNCH_CONFIRMED)
    store_a = _SpyStore(sandbox=sbx, stopping_queue=[rec_stop])
    tr_a = FakeNocaTransport()
    tr_a.enqueue_text("Stopped\n")
    tr_a.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=_status_json(status="stopped"), stderr="", duration_ms=1.0))
    worker_a = NocaEmergencyStopRecoveryWorker(
        store=store_a,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_a),
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert worker_a.run_once() == 1
    assert any(name == "stop_positive_confirmed" for name, _ in store_a.calls)
    assert not any(name == "release_lease" for name, _ in store_a.calls)

    # B. CLAIMED_NOT_LAUNCHED + task_not_found -> skips stop_task, uses DEFENSIVE_ABSENCE (§12.9b)
    rec_never = _make_exec_record(
        sandbox=sbx,
        launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
        launch_attempted_at=None,
    )
    store_b = _SpyStore(sandbox=sbx, stopping_queue=[rec_never])
    tr_b = FakeNocaTransport()
    tr_b.enqueue(_task_not_found_result())  # observe_task_status -> task_not_found
    tr_b.enqueue(_task_not_found_result())  # observe_defensive_absence -> DEFENSIVE_ABSENCE
    worker_b = NocaEmergencyStopRecoveryWorker(
        store=store_b,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_b),
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert worker_b.run_once() == 1
    assert all(inv.argv[1:3] != ("task", "stop") for inv in tr_b.invocations)
    assert any(name == "stop_never_launched" for name, _ in store_b.calls)

    # C. LAUNCH_ATTEMPTED BEFORE grace -> stays STOPPING with backoff (NEVER releases slot early!)
    rec_early = _make_exec_record(
        sandbox=sbx,
        launch_provenance=LaunchProvenance.LAUNCH_ATTEMPTED,
        launch_attempted_at=now - timedelta(seconds=10),
    )
    store_c = _SpyStore(sandbox=sbx, stopping_queue=[rec_early])
    tr_c = FakeNocaTransport()
    tr_c.enqueue(_task_not_found_result())  # stop_task -> task_not_found
    tr_c.enqueue(_task_not_found_result())  # observe_task_status -> task_not_found
    worker_c = NocaEmergencyStopRecoveryWorker(
        store=store_c,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_c),
        grace_seconds=45.0,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
        now_fn=lambda: now,
    )
    assert worker_c.run_once() == 1
    assert not any(name == "stop_absent_after_grace" for name, _ in store_c.calls)
    fenced_c = [kw for name, kw in store_c.calls if name == "update_fenced"]
    assert len(fenced_c) == 1
    assert fenced_c[0]["worker_mode"] == WorkerMode.STOP_WORKER
    assert fenced_c[0]["new_status"] == NocaExecutionStatus.STOPPING

    # D. LAUNCH_ATTEMPTED PAST grace -> CORROBORATED_ABSENCE (§12.9c)
    rec_past = _make_exec_record(
        sandbox=sbx,
        launch_provenance=LaunchProvenance.LAUNCH_ATTEMPTED,
        launch_attempted_at=now - timedelta(seconds=60),
    )
    store_d = _SpyStore(sandbox=sbx, stopping_queue=[rec_past])
    tr_d = FakeNocaTransport()
    tr_d.enqueue(_task_not_found_result())  # stop_task
    tr_d.enqueue(_task_not_found_result())  # observe_task_status
    tr_d.enqueue(_task_not_found_result())  # observe_corroborated_absence -> status
    tr_d.enqueue_json({"tasks": []})        # observe_corroborated_absence -> list
    worker_d = NocaEmergencyStopRecoveryWorker(
        store=store_d,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_d),
        grace_seconds=45.0,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
        now_fn=lambda: now,
    )
    assert worker_d.run_once() == 1
    assert any(name == "stop_absent_after_grace" for name, _ in store_d.calls)

    # E. Non-terminal observed while STOPPING -> §12.9g (stop_operation_id bound)
    rec_active = _make_exec_record(sandbox=sbx, launch_provenance=LaunchProvenance.LAUNCH_ATTEMPTED)
    store_e = _SpyStore(sandbox=sbx, stopping_queue=[rec_active])
    tr_e = FakeNocaTransport()
    tr_e.enqueue_text("Stopped\n")
    tr_e.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=_status_json(status="running"), stderr="", duration_ms=1.0))
    worker_e = NocaEmergencyStopRecoveryWorker(
        store=store_e,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_e),
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert worker_e.run_once() == 1
    obs_calls = [kw for name, kw in store_e.calls if name == "observe_active_state"]
    assert len(obs_calls) == 1
    assert obs_calls[0]["stop_operation_id"] == rec_active.active_stop_operation_id

    # F. LAUNCH_CONFIRMED vanished -> RECOVERY_REQUIRED (§12.5 STOP_WORKER)
    rec_vanished = _make_exec_record(sandbox=sbx, launch_provenance=LaunchProvenance.LAUNCH_CONFIRMED)
    store_f = _SpyStore(sandbox=sbx, stopping_queue=[rec_vanished])
    tr_f = FakeNocaTransport()
    tr_f.enqueue(_task_not_found_result())
    tr_f.enqueue(_task_not_found_result())
    worker_f = NocaEmergencyStopRecoveryWorker(
        store=store_f,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_f),
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert worker_f.run_once() == 1
    fenced_f = [kw for name, kw in store_f.calls if name == "update_fenced"]
    assert fenced_f[0]["new_status"] == NocaExecutionStatus.RECOVERY_REQUIRED


# ---------------------------------------------------------------------------
# 3. Plane 2: Supervised Stop-Recovery Lifecycle & Unresponsive Thread (F-01)
# ---------------------------------------------------------------------------


def test_stop_recovery_supervisor_restart_exhaustion_and_unresponsive_shutdown() -> None:
    async def _run() -> None:
        # 1. Crash on first tick, recover cleanly on second tick with a NEW worker_id
        seen_worker_ids: list[str] = []
        crash_once_done = asyncio.Event()

        class _FlakyWorker:
            def run_once(self, *, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                assert worker_id is not None
                seen_worker_ids.append(worker_id)
                if len(seen_worker_ids) == 1:
                    raise RuntimeError("transient worker crash")
                crash_once_done.set()
                return 0

        sup = NocaStopRecoverySupervisor(
            worker=_FlakyWorker(),  # type: ignore[arg-type]
            poll_interval_seconds=0.02,
            max_restarts=3,
            shutdown_join_timeout_seconds=1.0,
            restart_backoff_base_seconds=0.01,
        )
        await sup.start()
        await asyncio.wait_for(crash_once_done.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        snap = sup.readiness_snapshot()
        assert snap.state == NocaStopRecoveryState.HEALTHY
        assert snap.worker_running is True
        assert snap.restart_count == 1
        assert len(set(seen_worker_ids[:2])) == 2  # fresh worker_id on restart
        await sup.stop()
        assert sup.state == NocaStopRecoveryState.STOPPED

        # 2. Exhaust max_restarts -> FAILED unconditionally (ready=False even with 0 STOPPING)
        class _AlwaysCrashWorker:
            def run_once(self, *, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                raise RuntimeError("permanent crash")

        sup_fail = NocaStopRecoverySupervisor(
            worker=_AlwaysCrashWorker(),  # type: ignore[arg-type]
            poll_interval_seconds=0.01,
            max_restarts=2,
            shutdown_join_timeout_seconds=1.0,
            restart_backoff_base_seconds=0.01,
        )
        await sup_fail.start()
        deadline = time.monotonic() + 2.0
        while sup_fail.state != NocaStopRecoveryState.FAILED and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        fail_snap = sup_fail.readiness_snapshot()
        assert fail_snap.state == NocaStopRecoveryState.FAILED
        assert fail_snap.is_ready(stopping_count=0) is False
        await sup_fail.stop()

        # 3. Unresponsive thread past shutdown join bound -> STOPPED_UNCLEAN + audit + done-callback cleanup
        entered = threading.Event()
        release_blocker = threading.Event()
        audit = _FakeAudit()

        class _StuckWorker:
            def run_once(self, *, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                entered.set()
                release_blocker.wait(timeout=5.0)
                return 0

        sup_stuck = NocaStopRecoverySupervisor(
            worker=_StuckWorker(),  # type: ignore[arg-type]
            poll_interval_seconds=0.05,
            max_restarts=2,
            shutdown_join_timeout_seconds=0.08,
            audit_service=audit,
        )
        await sup_stuck.start()
        deadline = time.monotonic() + 1.0
        while not entered.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert entered.is_set()

        await sup_stuck.stop()
        assert sup_stuck.state == NocaStopRecoveryState.STOPPED_UNCLEAN
        assert sup_stuck.orphaned_thread_count == 1
        assert any(e.event_type == "noca.stop_recovery.unresponsive_shutdown" and e.conn is None for e in audit.events)

        # Release the blocked thread -> done-callback cleans up _orphaned_thread_futures
        release_blocker.set()
        deadline = time.monotonic() + 1.0
        while sup_stuck.orphaned_thread_count > 0 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert sup_stuck.orphaned_thread_count == 0

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. Plane 3: Reconciler & Queue Dispatcher (Unified Pre-Launch + F-01/F-02)
# ---------------------------------------------------------------------------


def test_reconciler_halts_on_drift_and_routes_active_terminal_and_absence() -> None:
    tid, uid = uuid4(), uuid4()
    sbx = _make_sandbox(tenant_id=tid, owner_user_id=uid)
    rec = _make_exec_record(
        sandbox=sbx,
        status=NocaExecutionStatus.STARTING,
        kill_switch_state=KillSwitchTier.NONE,
        launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
        launch_attempted_at=None,
    )

    # Latched F-02 privilege drift -> halts immediately with 0 claims!
    drifted_monitor = _FakePrivilegeMonitor(is_verified=False, drift_latched=True)
    store_drift = _SpyStore(sandbox=sbx, reconcile_queue=[rec])
    rec_drift = NocaReconciler(
        store=store_drift,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(FakeNocaTransport()),
        enabled=True,
        privilege_monitor=drifted_monitor,  # type: ignore[arg-type]
    )
    assert rec_drift.is_ready is False
    assert rec_drift.run_once() == 0
    assert store_drift.calls == []

    # STARTING + CLAIMED_NOT_LAUNCHED + task_not_found -> §12.9f-i FAILED
    store_ok = _SpyStore(sandbox=sbx, reconcile_queue=[rec])
    tr = FakeNocaTransport()
    tr.enqueue(_task_not_found_result())  # observe_task_status
    tr.enqueue(_task_not_found_result())  # observe_defensive_absence
    reconciler = NocaReconciler(
        store=store_ok,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr),
        enabled=True,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert reconciler.run_once() == 1
    assert any(name == "reconcile_absent_never_launched" for name, _ in store_ok.calls)


def test_queue_dispatcher_prelaunch_fail_and_post_attempt_uncertain_outcome_f01() -> None:
    tid, uid = uuid4(), uuid4()
    sbx = _make_sandbox(tenant_id=tid, owner_user_id=uid)

    # 1. Hard-disabled when allow_live_execution=False (Phase 2 default)
    rec_q = _make_exec_record(
        sandbox=sbx,
        status=NocaExecutionStatus.STARTING,
        kill_switch_state=KillSwitchTier.NONE,
        launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
        queued_query="open calculator",
    )
    store_dis = _SpyStore(sandbox=sbx, dispatch_queue=[rec_q])
    disp_dis = NocaQueueDispatcher(
        store=store_dis,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(FakeNocaTransport()),
        enabled=True,
        allow_live_execution=False,
    )
    assert disp_dis.is_ready is False
    assert disp_dis.run_once() == 0
    assert store_dis.calls == []

    # 2. Pre-launch validation error (blank query) BEFORE mark_launch_attempted -> §12.5 FAILED
    rec_bad = _make_exec_record(
        sandbox=sbx,
        status=NocaExecutionStatus.STARTING,
        kill_switch_state=KillSwitchTier.NONE,
        launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
        queued_query="   ",
    )
    store_bad = _SpyStore(sandbox=sbx, dispatch_queue=[rec_bad])
    disp_bad = NocaQueueDispatcher(
        store=store_bad,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(FakeNocaTransport()),
        enabled=True,
        allow_live_execution=True,
    )
    assert disp_bad.run_once() == 1
    assert not any(name == "mark_launch_attempted" for name, _ in store_bad.calls)
    fenced_bad = [kw for name, kw in store_bad.calls if name == "update_fenced"]
    assert fenced_bad[0]["worker_mode"] == WorkerMode.DISPATCHER_START
    assert fenced_bad[0]["new_status"] == NocaExecutionStatus.FAILED
    assert fenced_bad[0]["error_code"] == "invalid_arguments"

    # 3. Uncertain outcome AFTER mark_launch_attempted (timeout) -> INTERRUPTED (NEVER FAILED!)
    rec_unc = _make_exec_record(
        sandbox=sbx,
        status=NocaExecutionStatus.STARTING,
        kill_switch_state=KillSwitchTier.NONE,
        launch_provenance=LaunchProvenance.CLAIMED_NOT_LAUNCHED,
        queued_query="open calculator",
    )
    store_unc = _SpyStore(sandbox=sbx, dispatch_queue=[rec_unc])
    tr_unc = FakeNocaTransport()
    tr_unc.enqueue(NocaTimeoutError("start timed out", timeout_seconds=30.0))
    disp_unc = NocaQueueDispatcher(
        store=store_unc,  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_unc),
        enabled=True,
        allow_live_execution=True,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert disp_unc.run_once() == 1
    assert any(name == "mark_launch_attempted" for name, _ in store_unc.calls)
    fenced_unc = [kw for name, kw in store_unc.calls if name == "update_fenced"]
    assert fenced_unc[0]["worker_mode"] == WorkerMode.DISPATCHER_START
    assert fenced_unc[0]["new_status"] == NocaExecutionStatus.INTERRUPTED


# ---------------------------------------------------------------------------
# 5. Three-Plane NocaService Facade, Drain Gate & Dynamic Readiness (§4.3, §13)
# ---------------------------------------------------------------------------


def test_noca_service_three_planes_drain_gate_and_readiness_honesty() -> None:
    tid, uid = uuid4(), uuid4()
    sbx = _make_sandbox(tenant_id=tid, owner_user_id=uid)
    rec = _make_exec_record(
        sandbox=sbx,
        status=NocaExecutionStatus.RUNNING,
        kill_switch_state=KillSwitchTier.NONE,
        queued_query="SECRET_QUERY_MUST_NOT_LEAK",
    )
    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-0123456789")
    authz = NocaAuthorizer(
        identity_lookup=_AllowAllIdentityLookup(),
        authz_service=_AllowAllOpenFGA(),
        keyring=kr,
    )
    ctx = NocaCallerContext(tenant_id=tid, user_id=uid)

    # 1. Startup drain gate blocks when active/STOPPING > 0 and transport is NOT live
    store_blocked = _SpyStore(sandbox=sbx, stopping_queue=[rec], drain_count=2, status_counts={"STOPPING": 1})
    sup_blocked = NocaStopRecoverySupervisor(
        worker=NocaEmergencyStopRecoveryWorker(
            store=store_blocked,  # type: ignore[arg-type]
            protocol=NocaProtocolClient(FakeNocaTransport()),
        )
    )
    svc_blocked = NocaService(
        store=store_blocked,  # type: ignore[arg-type]
        authorizer=authz,
        stop_supervisor=sup_blocked,
        noca_enabled=False,
        emergency_stop_transport_live=False,
    )
    with pytest.raises(NocaDrainGateError):
        svc_blocked.run_startup_drain_gate()

    # 2. Plane 1 reads work grant-free and redact queued_query; Plane 2 stop works even with noca_enabled=False
    summary = svc_blocked.get_execution(ctx, rec.execution_id)
    assert not hasattr(summary, "queued_query")
    assert summary.has_queued_query is True
    assert "SECRET_QUERY_MUST_NOT_LEAK" not in repr(summary)

    stop_fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"execution_id": str(rec.execution_id)})
    stop_grant = authz.issue_grant(
        ctx,
        action=NocaGrantAction.EXECUTION_STOP,
        resource_id=rec.execution_id,
        request_fingerprint=stop_fp,
        resource_owner_user_id=uid,
    )
    stopped_summary, disp = svc_blocked.stop_execution(ctx, execution_id=rec.execution_id, grant=stop_grant)
    assert disp == "STOP_REQUESTED"
    assert stopped_summary.execution_id == rec.execution_id

    # 3. Plane 3 request_execution fails closed with NocaDisabledError when noca_enabled=False
    req_fp = compute_noca_request_fingerprint(
        NocaGrantAction.EXECUTION_REQUEST,
        {
            "sandbox_id": str(sbx.sandbox_id),
            "desktop_target_id": str(sbx.desktop_target_id),
            "query": "open notepad",
            "idempotency_key": None,
            "orbi_task_id": None,
        },
    )
    req_grant = authz.issue_grant(
        ctx,
        action=NocaGrantAction.EXECUTION_REQUEST,
        resource_id=sbx.sandbox_id,
        request_fingerprint=req_fp,
        resource_owner_user_id=uid,
    )
    with pytest.raises(NocaDisabledError):
        svc_blocked.request_execution(
            ctx,
            sandbox_id=sbx.sandbox_id,
            desktop_target_id=sbx.desktop_target_id,
            query="open notepad",
            grant=req_grant,
        )

    # 4. Readiness honesty (§4.3) + F-02 drift latch halts Plane 3 even when noca_enabled=True
    async def _check_readiness() -> None:
        priv = _FakePrivilegeMonitor(is_verified=True, drift_latched=False)
        store_ok = _SpyStore(sandbox=sbx, drain_count=0, status_counts={"STOPPING": 0, "RECOVERY_REQUIRED": 2})
        sup_ok = NocaStopRecoverySupervisor(
            worker=NocaEmergencyStopRecoveryWorker(
                store=store_ok,  # type: ignore[arg-type]
                protocol=NocaProtocolClient(FakeNocaTransport()),
            ),
            poll_interval_seconds=0.05,
        )
        svc_ok = NocaService(
            store=store_ok,  # type: ignore[arg-type]
            authorizer=authz,
            stop_supervisor=sup_ok,
            privilege_monitor=priv,  # type: ignore[arg-type]
            noca_enabled=True,
            emergency_stop_transport_live=False,
        )
        await svc_ok.start_plane2()
        try:
            snap = svc_ok.get_readiness_snapshot()
            assert snap.noca_emergency_stop_api_enabled is True
            assert snap.noca_emergency_stop_transport_live is False
            assert snap.noca_live_execution_allowed is False
            assert snap.noca_db_least_privilege_verified is True
            assert snap.noca_service_ready is True
            assert snap.noca_recovery_required_count == 2

            # Latch F-02 privilege drift mid-run -> readiness flips False AND Plane 3 raises!
            priv.is_verified = False
            priv.drift_latched = True
            snap_drifted = svc_ok.get_readiness_snapshot()
            assert snap_drifted.noca_db_least_privilege_verified is False
            assert snap_drifted.noca_service_ready is False
            assert "noca_db_least_privilege" in snap_drifted.degraded_components
            with pytest.raises(NocaPrivilegeContractError):
                svc_ok.request_execution(
                    ctx,
                    sandbox_id=sbx.sandbox_id,
                    desktop_target_id=sbx.desktop_target_id,
                    query="open notepad",
                    grant=req_grant,
                )
        finally:
            await svc_ok.stop_plane2()

    asyncio.run(_check_readiness())
