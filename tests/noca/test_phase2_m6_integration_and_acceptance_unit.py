"""Pure unit & acceptance tests for NOCA Phase 2 M6: lifecycle rollback, reaping, protocol resilience, and boundaries.

Strictly in-memory: ZERO PostgreSQL connections, ZERO Alembic execution, ZERO live OpenFGA, ZERO live NOCA.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
import subprocess
import threading
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.modules.mod09_authz.service import CheckResult
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    LaunchProvenance,
    NocaAuthorizer,
    NocaCallerContext,
    NocaCancelledError,
    NocaCliResult,
    NocaDesktopTargetRecord,
    NocaDesktopTargetStatus,
    NocaDrainGateError,
    NocaEmergencyStopRecoveryWorker,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaPrincipalMembership,
    NocaProtocolClient,
    NocaQueueDispatcher,
    NocaReconciler,
    NocaSandboxRecord,
    NocaSandboxStatus,
    NocaService,
    NocaStopRecoverySupervisor,
    SubprocessNocaTransport,
    TransportSource,
    WorkerMode,
    compute_noca_request_fingerprint,
)


def _make_target(tenant_id: UUID, owner_user_id: UUID) -> NocaDesktopTargetRecord:
    now = datetime.now(timezone.utc)
    return NocaDesktopTargetRecord(
        desktop_target_id=uuid4(),
        tenant_id=tenant_id,
        owner_user_id=owner_user_id,
        slug="win11-desk",
        display_name="Win11 Desk",
        host_identity="win11.local",
        os_kind="windows",
        controller_port=8000,
        companion_endpoint=None,
        status=NocaDesktopTargetStatus.ACTIVE,
        metadata={},
        created_at=now,
        updated_at=now,
    )


def _make_sandbox(target: NocaDesktopTargetRecord) -> NocaSandboxRecord:
    now = datetime.now(timezone.utc)
    return NocaSandboxRecord(
        sandbox_id=uuid4(),
        tenant_id=target.tenant_id,
        owner_user_id=target.owner_user_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name="sbx-m6",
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


def _make_exec(
    sandbox: NocaSandboxRecord,
    *,
    status: NocaExecutionStatus,
    kill_switch_state: KillSwitchTier = KillSwitchTier.NONE,
    launch_provenance: LaunchProvenance = LaunchProvenance.CLAIMED_NOT_LAUNCHED,
    lookup_failure_count: int = 0,
    queued_query: str | None = "SECRET_M6_PROMPT",
    idempotency_key: str | None = None,
) -> NocaExecutionRecord:
    now = datetime.now(timezone.utc)
    return NocaExecutionRecord(
        execution_id=uuid4(),
        tenant_id=sandbox.tenant_id,
        owner_user_id=sandbox.owner_user_id,
        orbi_task_id=None,
        sandbox_id=sandbox.sandbox_id,
        desktop_target_id=sandbox.desktop_target_id,
        noca_task_id="task-m6-01",
        authorization_ref="grant:m6",
        status=status,
        noca_reported_state=None,
        noca_revision=1,
        last_event_seq=0,
        last_event_at=None,
        last_polled_at=None,
        stale_runner_suspected=False,
        kill_switch_state=kill_switch_state,
        kill_switch_evidence={},
        claimed_by_worker_id="w-m6",
        lease_token=uuid4(),
        lease_expires_at=now + timedelta(seconds=60),
        version=2,
        final_payload=None,
        error_code=None,
        error_message=None,
        created_at=now,
        updated_at=now,
        completed_at=None,
        idempotency_key=idempotency_key,
        queued_query=queued_query,
        launch_provenance=launch_provenance,
        active_stop_operation_id=uuid4() if status == NocaExecutionStatus.STOPPING else None,
        lookup_failure_count=lookup_failure_count,
    )


class _AllowAllLookup:
    def get_membership(self, *, tenant_id: UUID, user_id: UUID) -> NocaPrincipalMembership:
        return NocaPrincipalMembership(user_id=user_id, tenant_id=tenant_id, user_active=True, membership_role="OWNER")


class _AllowAllOpenFGA:
    def check(self, *, user: str, relation: str, obj: str, correlation_id: Any = None) -> CheckResult:
        return CheckResult(allowed=True, policy_version=1, reason="ALLOWED", failed_closed=False)


# ---------------------------------------------------------------------------
# 1. Partial Startup Rollback (M6 Defect Fixes #1 & #2)
# ---------------------------------------------------------------------------


def test_partial_startup_rollback_cleans_up_plane2_and_container_fallback() -> None:
    async def _run() -> None:
        events: list[str] = []

        class _PrivMonitor:
            is_verified = True
            drift_latched = False
            last_checked_at = datetime.now(timezone.utc)

            def run_startup_check(self) -> None:
                events.append("priv.startup_check")

            async def start(self) -> None:
                events.append("priv.start")

            async def stop(self) -> None:
                events.append("priv.stop")

        class _DrainFailStore:
            def startup_drain_gate(self) -> int:
                return 3  # Forces NocaDrainGateError when transport is not live

        class _RecordingSupervisor:
            async def start(self) -> None:
                events.append("sup.start")

            async def stop(self) -> None:
                events.append("sup.stop")

        authz = NocaAuthorizer(identity_lookup=_AllowAllLookup(), authz_service=_AllowAllOpenFGA())
        svc = NocaService(
            store=_DrainFailStore(),  # type: ignore[arg-type]
            authorizer=authz,
            stop_supervisor=_RecordingSupervisor(),  # type: ignore[arg-type]
            privilege_monitor=_PrivMonitor(),  # type: ignore[arg-type]
            emergency_stop_transport_live=False,
        )
        with pytest.raises(NocaDrainGateError):
            await svc.start_plane2()
        # privilege_monitor started -> drain gate failed -> stop_plane2 cleaned up BOTH!
        assert events == ["priv.startup_check", "priv.start", "sup.stop", "priv.stop"]

        # Container fallback stop() when noca_service is None stops BOTH supervisor AND privilege monitor BEFORE pools.close()
        events2: list[str] = []
        container = OrbiRuntimeContainer(OrbiSettings(_env_file=None, enable_background_workers=False))

        class _Sup2:
            async def stop(self) -> None:
                events2.append("sup.stop")

        class _Priv2:
            async def stop(self) -> None:
                events2.append("priv.stop")

        class _Pools2:
            def close(self, *, timeout: float = 5.0) -> None:
                events2.append("pools.close")

        container.noca_service = None
        container.noca_stop_recovery_supervisor = _Sup2()  # type: ignore[assignment]
        container.noca_privilege_monitor = _Priv2()  # type: ignore[assignment]
        container.pools = _Pools2()  # type: ignore[assignment]
        await container.stop()
        assert events2 == ["sup.stop", "priv.stop", "pools.close"]

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 2. SubprocessNocaTransport Forced Kill Escalation & Reaping (v7.2 §3.2)
# ---------------------------------------------------------------------------


def test_subprocess_transport_terminate_escalates_to_kill_and_reaps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lifecycle: list[str] = []

    class _StubbornProc:
        def __init__(self) -> None:
            self.stdout = io.StringIO("")
            self.stderr = io.StringIO("")
            self.returncode: int | None = None
            self._killed = False

        def poll(self) -> int | None:
            return self.returncode

        def terminate(self) -> None:
            lifecycle.append("terminate")

        def kill(self) -> None:
            lifecycle.append("kill")
            self._killed = True
            self.returncode = -9

        def wait(self, timeout: float | None = None) -> int:
            lifecycle.append(f"wait({timeout})")
            if not self._killed:
                raise subprocess.TimeoutExpired(cmd="noca", timeout=timeout or 2.0)
            return -9

    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: _StubbornProc())

    cancel = threading.Event()
    transport = SubprocessNocaTransport(
        allow_live_execution=False,
        allow_emergency_control=True,
        poll_interval_seconds=0.005,
    )

    def _cancel_soon() -> None:
        threading.Event().wait(0.02)
        cancel.set()

    t = threading.Thread(target=_cancel_soon, daemon=True)
    t.start()
    with pytest.raises(NocaCancelledError):
        transport.execute(
            ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1"],
            timeout_seconds=5.0,
            cancel_event=cancel,
        )
    t.join(timeout=2.0)
    assert lifecycle == ["terminate", "wait(2.0)", "kill", "wait(2.0)"]


# ---------------------------------------------------------------------------
# 3. Corrupted Output Resilience (M6 Defect Fix #3) & F-01 Async Launch Lag
# ---------------------------------------------------------------------------


def test_corrupted_protocol_output_isolated_and_async_launch_visibility_lag_holds_slot() -> None:
    tid, uid = uuid4(), uuid4()
    target = _make_target(tid, uid)
    sbx = _make_sandbox(target)

    # A. Stop worker catches NocaProtocolError (corrupted JSON) -> bounded STOPPING backoff
    rec_stop = _make_exec(
        sbx,
        status=NocaExecutionStatus.STOPPING,
        kill_switch_state=KillSwitchTier.STOP_REQUESTED,
        launch_provenance=LaunchProvenance.LAUNCH_CONFIRMED,
    )
    fenced_calls: list[dict[str, Any]] = []

    class _MiniStore:
        def __init__(self, row: NocaExecutionRecord) -> None:
            self._rows = [row]
            self._row = row

        def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord:
            return sbx

        def claim_next_stopping_for_recovery(self, **kw: Any) -> NocaExecutionRecord | None:
            return self._rows.pop(0) if self._rows else None

        def claim_next_for_reconciliation(self, **kw: Any) -> NocaExecutionRecord | None:
            return self._rows.pop(0) if self._rows else None

        def claim_next_queued_for_dispatch(self, **kw: Any) -> NocaExecutionRecord | None:
            return self._rows.pop(0) if self._rows else None

        def renew_reconciliation_lease(self, **kw: Any) -> tuple[datetime, int]:
            return (datetime.now(timezone.utc) + timedelta(seconds=60), self._row.version)

        def release_reconciliation_lease(self, **kw: Any) -> bool:
            return True

        def mark_launch_attempted(self, **kw: Any) -> NocaExecutionRecord:
            return self._row

        def update_execution_state_fenced(self, **kw: Any) -> NocaExecutionRecord:
            fenced_calls.append(kw)
            return self._row

    tr_bad = FakeNocaTransport()
    tr_bad.enqueue_text("Stopped\n")
    tr_bad.enqueue(NocaCliResult(argv=(), exit_code=0, stdout="{not-valid-json", stderr="", duration_ms=1.0))
    stop_w = NocaEmergencyStopRecoveryWorker(
        store=_MiniStore(rec_stop),  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_bad),
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert stop_w.run_once() == 1
    assert fenced_calls[-1]["worker_mode"] == WorkerMode.STOP_WORKER
    assert fenced_calls[-1]["new_status"] == NocaExecutionStatus.STOPPING

    # B. Reconciler escalates RECOVERY_REQUIRED when NocaProtocolError hits max_lookup_failures
    rec_run = _make_exec(
        sbx,
        status=NocaExecutionStatus.RUNNING,
        launch_provenance=LaunchProvenance.LAUNCH_CONFIRMED,
        lookup_failure_count=4,
    )
    tr_bad2 = FakeNocaTransport()
    tr_bad2.enqueue(NocaCliResult(argv=(), exit_code=0, stdout="{truncated", stderr="", duration_ms=1.0))
    reconciler = NocaReconciler(
        store=_MiniStore(rec_run),  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_bad2),
        enabled=True,
        max_lookup_failures=5,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert reconciler.run_once() == 1
    assert fenced_calls[-1]["worker_mode"] == WorkerMode.NON_STOP_WORKER
    assert fenced_calls[-1]["new_status"] == NocaExecutionStatus.RECOVERY_REQUIRED

    # C. Dispatcher async visibility lag after mark_launch_attempted -> INTERRUPTED holding slots (NEVER FAILED!)
    rec_disp = _make_exec(sbx, status=NocaExecutionStatus.STARTING, queued_query="open notepad")
    tr_lag = FakeNocaTransport()
    tr_lag.enqueue_text("Started harness task task-m6-01 in sandbox sbx-m6\n")
    tr_lag.enqueue(
        NocaCliResult(
            argv=(),
            exit_code=4,
            stdout=json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "not visible yet"}}),
            stderr="",
            duration_ms=1.0,
        )
    )
    dispatcher = NocaQueueDispatcher(
        store=_MiniStore(rec_disp),  # type: ignore[arg-type]
        protocol=NocaProtocolClient(tr_lag),
        enabled=True,
        allow_live_execution=True,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert dispatcher.run_once() == 1
    assert fenced_calls[-1]["worker_mode"] == WorkerMode.DISPATCHER_START
    assert fenced_calls[-1]["new_status"] == NocaExecutionStatus.INTERRUPTED


# ---------------------------------------------------------------------------
# 4. End-to-End Plane 1/2/3 NocaService Acceptance & Architectural Boundaries
# ---------------------------------------------------------------------------


def test_noca_service_plane1_plane2_plane3_end_to_end_and_boundaries() -> None:
    tid, uid = uuid4(), uuid4()
    target = _make_target(tid, uid)
    sbx = _make_sandbox(target)
    rec = _make_exec(sbx, status=NocaExecutionStatus.QUEUED, idempotency_key="idemp-m6-1")

    class _FullMemStore:
        def __init__(self) -> None:
            self.targets = {target.desktop_target_id: target}
            self.sandboxes = {sbx.sandbox_id: sbx}
            self.execs = {rec.execution_id: rec}

        def register_desktop_target(self, **kw: Any) -> NocaDesktopTargetRecord:
            return target

        def get_desktop_target(self, did: UUID) -> NocaDesktopTargetRecord | None:
            return self.targets.get(did)

        def register_sandbox(self, **kw: Any) -> NocaSandboxRecord:
            return sbx

        def get_sandbox(self, sid: UUID) -> NocaSandboxRecord | None:
            return self.sandboxes.get(sid)

        def get_execution(self, eid: UUID) -> NocaExecutionRecord | None:
            return self.execs.get(eid)

        def get_execution_by_idempotency_key(self, *, tenant_id: UUID, idempotency_key: str) -> NocaExecutionRecord | None:
            return rec if rec.tenant_id == tenant_id and rec.idempotency_key == idempotency_key else None

        def list_executions(self, *, tenant_id: UUID, status: Any = None, limit: int = 100) -> tuple[NocaExecutionRecord, ...]:
            return (rec,) if rec.tenant_id == tenant_id else ()

        def scrub_queued_query(self, *, execution_id: UUID, tenant_id: UUID) -> bool:
            return execution_id == rec.execution_id and tenant_id == tid

        def create_execution_with_grant(self, **kw: Any) -> tuple[NocaExecutionRecord, bool]:
            return rec, True

    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-m6-0123456789")
    authz = NocaAuthorizer(identity_lookup=_AllowAllLookup(), authz_service=_AllowAllOpenFGA(), keyring=kr)
    store = _FullMemStore()
    sup = NocaStopRecoverySupervisor(
        worker=NocaEmergencyStopRecoveryWorker(
            store=store,  # type: ignore[arg-type]
            protocol=NocaProtocolClient(FakeNocaTransport()),
        )
    )
    svc = NocaService(
        store=store,  # type: ignore[arg-type]
        authorizer=authz,
        stop_supervisor=sup,
        noca_enabled=True,
        emergency_stop_transport_live=False,
    )
    ctx = NocaCallerContext(tenant_id=tid, user_id=uid)

    # Plane 1 register target + sandbox + redacted grant-free reads
    t_fp = compute_noca_request_fingerprint(
        NocaGrantAction.TARGET_REGISTER,
        {
            "desktop_target_id": str(target.desktop_target_id),
            "slug": target.slug,
            "host_identity": target.host_identity,
            "os_kind": target.os_kind,
            "controller_port": target.controller_port,
        },
    )
    t_grant = authz.issue_grant(ctx, action=NocaGrantAction.TARGET_REGISTER, resource_id=target.desktop_target_id, request_fingerprint=t_fp)
    assert svc.register_desktop_target(
        ctx, grant=t_grant, slug=target.slug, display_name=target.display_name,
        host_identity=target.host_identity, os_kind=target.os_kind,
        controller_port=target.controller_port, desktop_target_id=target.desktop_target_id,
    ).desktop_target_id == target.desktop_target_id

    s_fp = compute_noca_request_fingerprint(
        NocaGrantAction.SANDBOX_REGISTER,
        {
            "sandbox_id": str(sbx.sandbox_id),
            "desktop_target_id": str(target.desktop_target_id),
            "sandbox_name": sbx.sandbox_name,
            "agent_runtime": sbx.agent_runtime,
            "is_lite": False,
        },
    )
    s_grant = authz.issue_grant(ctx, action=NocaGrantAction.SANDBOX_REGISTER, resource_id=sbx.sandbox_id, request_fingerprint=s_fp)
    assert svc.register_sandbox(
        ctx, grant=s_grant, desktop_target_id=target.desktop_target_id,
        sandbox_name=sbx.sandbox_name, sandbox_id=sbx.sandbox_id,
    ).sandbox_id == sbx.sandbox_id

    by_key = svc.get_execution_by_idempotency_key(ctx, "idemp-m6-1")
    assert by_key is not None and not hasattr(by_key, "queued_query") and by_key.has_queued_query is True
    listed = svc.list_executions(ctx)
    assert len(listed) == 1 and "SECRET_M6_PROMPT" not in repr(listed)

    # Plane 2 scrub_queued_query
    scrub_fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_SCRUB_QUERY, {"execution_id": str(rec.execution_id)})
    scrub_grant = authz.issue_grant(
        ctx, action=NocaGrantAction.EXECUTION_SCRUB_QUERY, resource_id=rec.execution_id,
        request_fingerprint=scrub_fp, resource_owner_user_id=uid,
    )
    assert svc.scrub_queued_query(ctx, execution_id=rec.execution_id, grant=scrub_grant) is True

    # Plane 3 request_execution returns redacted summary
    req_fp = compute_noca_request_fingerprint(
        NocaGrantAction.EXECUTION_REQUEST,
        {
            "sandbox_id": str(sbx.sandbox_id),
            "desktop_target_id": str(target.desktop_target_id),
            "query": "SECRET_M6_PROMPT",
            "idempotency_key": "idemp-m6-1",
            "orbi_task_id": None,
        },
    )
    req_grant = authz.issue_grant(
        ctx, action=NocaGrantAction.EXECUTION_REQUEST, resource_id=sbx.sandbox_id,
        request_fingerprint=req_fp, idempotency_key="idemp-m6-1", resource_owner_user_id=uid,
    )
    created_summary, created = svc.request_execution(
        ctx, sandbox_id=sbx.sandbox_id, desktop_target_id=target.desktop_target_id,
        query="SECRET_M6_PROMPT", grant=req_grant, idempotency_key="idemp-m6-1",
    )
    assert created is True
    assert not hasattr(created_summary, "queued_query")
    assert "SECRET_M6_PROMPT" not in repr(created_summary)

    # Architectural boundary check: prior audit report SHA-256 untouched
    audit_doc = Path("docs/architecture/noca/phase-2-v3-independent-audit.md")
    assert audit_doc.is_file()
    digest = hashlib.sha256(audit_doc.read_bytes()).hexdigest().upper()
    assert digest == "629AF165348BBB4AD96C2B41870F452DC41F3D29CFA0B98B3CA40C72A28EA9BE"
