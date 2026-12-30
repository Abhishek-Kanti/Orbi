"""Pure unit & mocked verification tests for NOCA Phase 3 P3-0B.

Strictly in-memory (ZERO PostgreSQL, ZERO Docker, ZERO live NOCA subprocesses):
- Canonical desktop target identity & alias collapse vs distinct remote desktops.
- Shared desktop ownership invariants (expiry never releases, generation fencing, evidence-only release).
- MOD-14 tool fencing (mutating tools blocked when NOCA/UNCERTAIN holds desktop; kill_switch always allowed;
  MOD-14 works independently when NOCA is disabled; uncertain companion error holds UNCERTAIN_HELD).
- Native NOCA CLI coexistence (external task detection, non-interference, fail-closed probe, check-to-launch race).
- ADR-004 cryptographic BreakGlassApprovalProof & ForceCloseDestroyedEvidence validation.
- Deterministic orphaned-thread late-completion safety across startup, privilege-monitor, and stop-recovery.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import threading
import time
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.modules.mod08_gateway.errors import TerminalToolError
from orbi.modules.mod08_gateway.models import ToolExecutionContext
from orbi.modules.mod14_windows.client import (
    CompanionUncertainOutcomeError,
    WindowsCompanionClient,
)
from orbi.modules.mod14_windows.tools import (
    DESKTOP_CLICK_CONTROL_ID,
    DESKTOP_KILL_SWITCH_ID,
    DESKTOP_LAUNCH_APP_ID,
    DESKTOP_LIST_WINDOWS_ID,
    _wrap_companion_call,
)
from orbi.modules.mod19_noca import (
    DesktopOwnerBackend,
    DesktopOwnershipConflictError,
    DesktopOwnershipFencedError,
    DesktopOwnershipStatus,
    DesktopOwnershipUncertainError,
    FakeNocaTransport,
    ForceCloseDestroyedEvidence,
    InMemoryDesktopOwnershipStore,
    NocaBreakGlassError,
    NocaEmergencyStopRecoveryWorker,
    NocaEvidenceValidationError,
    NocaExternalCliConflictError,
    NocaExternalCliMode,
    NocaPrivilegeDriftMonitor,
    NocaProtocolClient,
    NocaStopRecoveryState,
    NocaStopRecoverySupervisor,
    RuntimeShutdownFence,
    build_desktop_release_evidence,
    canonicalize_desktop_target_identity,
    detect_external_cli_tasks,
    sign_break_glass_approval,
    verify_break_glass_approval,
)


def _dummy_tool_ctx() -> ToolExecutionContext:
    return ToolExecutionContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        agent_id="orbi_assistant",
        instance_id="default",
        task_id=uuid4(),
        execution_id=uuid4(),
        logical_step_id="step-1",
        tool_id=DESKTOP_LAUNCH_APP_ID,
        tool_version="1.0.0",
        target_resource="resource:desktop",
        action_idempotency_key=f"idem-{uuid4().hex}",
        correlation_id=uuid4(),
    )


def _valid_bg_evidence(*, now: datetime | None = None) -> ForceCloseDestroyedEvidence:
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return ForceCloseDestroyedEvidence(
        sandbox_destroyed_verified=True,
        sandbox_probe_source="openshell_sandbox_list",
        sandbox_probe_sha256="a" * 64,
        sandbox_verified_at=ts,
        contradictory_live_task_observed=False,
        desktop_activity_ceased_verified=True,
        desktop_probe_source="mod14_kill_switch_engaged",
        desktop_probe_sha256="b" * 64,
        desktop_verified_at=ts,
    )


# ---------------------------------------------------------------------------
# 1. Canonical Desktop Target Identity & Alias Prevention
# ---------------------------------------------------------------------------


def test_canonical_desktop_identity_collapses_aliases_and_separates_distinct_hosts() -> None:
    aliases = [
        "127.0.0.1",
        "localhost",
        "LOCALHOST.",
        "::1",
        "[::1]:8765",
        "0.0.0.0",
        "host.docker.internal",
        "host.openshell.internal",
        "http://127.0.0.1:8765",
        "http://localhost:8765/",
        "https://127.0.0.1:8000",
        "workstation-local.corp",
    ]
    resolved = {
        canonicalize_desktop_target_identity(
            alias,
            local_host_aliases={"workstation-local.corp"},
            local_machine_key="win11-dev",
        )
        for alias in aliases
    }
    assert resolved == {"desktop:local:win11-dev"}

    # Genuinely distinct remote desktop targets stay separate
    vm1 = canonicalize_desktop_target_identity("https://Win-VM-01.Lab.:8000", local_machine_key="win11-dev")
    vm1_alias = canonicalize_desktop_target_identity("win-vm-01.lab", local_machine_key="win11-dev")
    vm2 = canonicalize_desktop_target_identity("win-vm-02.lab", local_machine_key="win11-dev")
    ip_remote = canonicalize_desktop_target_identity("192.168.50.10:8000", local_machine_key="win11-dev")
    assert vm1 == vm1_alias == "desktop:remote:win-vm-01.lab"
    assert vm2 == "desktop:remote:win-vm-02.lab"
    assert ip_remote == "desktop:remote:192.168.50.10"
    assert len({vm1, vm2, ip_remote, "desktop:local:win11-dev"}) == 4

    # Default local canonical desktop key is stable 'desktop:local:localhost' (matches Migration 0024 SQL backfill)
    assert canonicalize_desktop_target_identity("127.0.0.1") == "desktop:local:localhost"
    assert canonicalize_desktop_target_identity("http://127.0.0.1:8765") == "desktop:local:localhost"
    assert canonicalize_desktop_target_identity("host.openshell.internal") == "desktop:local:localhost"


def test_desktop_automation_backend_defaults_to_noca_while_live_execution_remains_locked() -> None:
    from orbi.config import OrbiSettings

    settings = OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1")
    assert settings.desktop_automation_backend == "noca"
    assert settings.windows_companion_enabled is False
    assert settings.noca_enabled is False
    assert settings.noca_allow_live_execution is False

    # Backend selection ('noca') is strictly distinct from live execution permission
    with pytest.raises(ValueError, match="noca_allow_live_execution"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            model_name="stub-v1",
            desktop_automation_backend="noca",
            noca_allow_live_execution=True,
        )

    # Selecting 'none' rejects enabling either desktop backend
    with pytest.raises(ValueError, match="desktop_automation_backend='none'"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            model_name="stub-v1",
            desktop_automation_backend="none",
            noca_enabled=True,
        )


# ---------------------------------------------------------------------------
# 2. Shared Ownership Invariants (Expiry Never Releases, Generation Fencing, Evidence-Only Release)
# ---------------------------------------------------------------------------


def test_shared_ownership_expiry_never_releases_and_generation_fences_stale_owners() -> None:
    store = InMemoryDesktopOwnershipStore()
    tok1, tok2 = uuid4(), uuid4()

    lease1 = store.acquire_desktop_ownership(
        canonical_desktop_id="http://127.0.0.1:8765",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-w1",
        owner_token=tok1,
        lease_ttl_seconds=5.0,
    )
    assert lease1.status == DesktopOwnershipStatus.ACTIVE
    assert lease1.generation_id == 2

    # Competing MOD-14 acquisition via different alias ("localhost") fails closed!
    with pytest.raises(DesktopOwnershipConflictError):
        store.acquire_desktop_ownership(
            canonical_desktop_id="http://localhost:8765",
            owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
            owner_worker_id="mod14-w1",
            owner_token=tok2,
        )

    # Distinct remote desktop target acquires concurrently with zero conflict!
    vm_lease = store.acquire_desktop_ownership(
        canonical_desktop_id="win-vm-02.lab",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-vm2",
        owner_token=uuid4(),
    )
    assert vm_lease.status == DesktopOwnershipStatus.ACTIVE

    # Even if lease_expires_at is artificially expired in the past, ownership MUST NOT be released or taken over!
    expired = replace(lease1, lease_expires_at=datetime.now(timezone.utc) - timedelta(hours=2))
    store._leases[lease1.canonical_desktop_id] = expired
    with pytest.raises(DesktopOwnershipConflictError):
        store.acquire_desktop_ownership(
            canonical_desktop_id="host.docker.internal",
            owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
            owner_worker_id="mod14-w2",
            owner_token=uuid4(),
        )

    # Release without valid evidence fails closed
    bad_ev = build_desktop_release_evidence(
        evidence_source="fake",
        payload={"ok": False},
        execution_terminal=True,
        desktop_activity_ceased=False,
    )
    with pytest.raises(NocaEvidenceValidationError):
        store.release_desktop_ownership_with_evidence(
            canonical_desktop_id="127.0.0.1",
            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
            owner_worker_id="noca-w1",
            owner_token=tok1,
            generation_id=lease1.generation_id,
            evidence=bad_ev,
        )

    # Stale/wrong token cannot release
    good_ev = build_desktop_release_evidence(
        evidence_source="verified_idle",
        payload={"execution_id": "e1"},
    )
    with pytest.raises(DesktopOwnershipFencedError):
        store.release_desktop_ownership_with_evidence(
            canonical_desktop_id="127.0.0.1",
            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
            owner_worker_id="noca-w1",
            owner_token=uuid4(),
            generation_id=lease1.generation_id,
            evidence=good_ev,
        )

    # Valid owner releases with evidence -> generation increments on next acquisition!
    freed = store.release_desktop_ownership_with_evidence(
        canonical_desktop_id="localhost",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-w1",
        owner_token=tok1,
        generation_id=lease1.generation_id,
        evidence=good_ev,
    )
    assert freed.status == DesktopOwnershipStatus.FREE

    lease2 = store.acquire_desktop_ownership(
        canonical_desktop_id="http://127.0.0.1:8765",
        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
        owner_worker_id="mod14-w2",
        owner_token=tok2,
    )
    assert lease2.generation_id == lease1.generation_id + 1

    # Old owner (lease1) cannot verify, renew, mark uncertain, or release lease2!
    with pytest.raises(DesktopOwnershipFencedError):
        store.verify_desktop_ownership_fenced(
            canonical_desktop_id="127.0.0.1",
            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
            owner_worker_id="noca-w1",
            owner_token=tok1,
            generation_id=lease1.generation_id,
        )
    assert store.renew_desktop_ownership_lease(
        canonical_desktop_id="127.0.0.1",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-w1",
        owner_token=tok1,
        generation_id=lease1.generation_id,
    ) is None


# ---------------------------------------------------------------------------
# 3. MOD-14 Shared Ownership Integration & NOCA-Disabled Independence
# ---------------------------------------------------------------------------


def test_mod14_tool_wrapper_enforces_shared_ownership_uncertain_hold_and_kill_switch_bypass() -> None:
    ownership = InMemoryDesktopOwnershipStore()
    client = WindowsCompanionClient(
        base_url="http://127.0.0.1:8765",
        secret="unit-test-companion-secret-123456",
        desktop_ownership=ownership,
        canonical_desktop_id="http://127.0.0.1:8765",
    )
    ctx = _dummy_tool_ctx()
    calls: list[str] = []

    launch_adapter = _wrap_companion_call(
        lambda _c, _a: (calls.append("launch"), {"ok": True})[1],
        allow_retry=False,
        tool_id=DESKTOP_LAUNCH_APP_ID,
        companion_client=client,
    )
    kill_adapter = _wrap_companion_call(
        lambda _c, _a: (calls.append("kill_switch"), {"tier": "native", "kill_switch": {"engaged": True}})[1],
        allow_retry=True,
        tool_id=DESKTOP_KILL_SWITCH_ID,
        companion_client=client,
    )
    list_adapter = _wrap_companion_call(
        lambda _c, _a: (calls.append("list_windows"), {"windows": []})[1],
        allow_retry=True,
        tool_id=DESKTOP_LIST_WINDOWS_ID,
        companion_client=client,
    )

    # 1. With no NOCA owner (NOCA disabled), MOD-14 mutating tool acquires, executes, and releases cleanly!
    res = launch_adapter(ctx, {"app_name": "notepad"})
    assert res == {"ok": True}
    assert calls == ["launch"]
    cur = ownership.get_ownership("http://127.0.0.1:8765")
    assert cur is not None and cur.status == DesktopOwnershipStatus.FREE

    # 2. While MOD-19 NOCA owns the desktop (via alias 'localhost'), MOD-14 mutating tool is BLOCKED before companion call!
    noca_tok = uuid4()
    noca_lease = ownership.acquire_desktop_ownership(
        canonical_desktop_id="localhost",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-w1",
        owner_token=noca_tok,
    )
    calls.clear()
    with pytest.raises(TerminalToolError) as exc_info:
        launch_adapter(ctx, {"app_name": "notepad"})
    assert exc_info.value.error_code == "desktop_ownership_conflict"
    assert calls == []  # ZERO companion calls executed!

    # Emergency kill-switch & read-only inspection are NEVER blocked by NOCA ownership!
    assert kill_adapter(ctx, {"reason": "emergency"})["kill_switch"]["engaged"] is True
    assert list_adapter(ctx, {}) == {"windows": []}
    assert calls == ["kill_switch", "list_windows"]

    # Release NOCA cleanly -> MOD-14 hits CompanionUncertainOutcomeError -> ownership stays UNCERTAIN_HELD!
    ownership.release_desktop_ownership_with_evidence(
        canonical_desktop_id="localhost",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="noca-w1",
        owner_token=noca_tok,
        generation_id=noca_lease.generation_id,
        evidence=build_desktop_release_evidence(evidence_source="noca_done", payload={"done": True}),
    )
    uncertain_click = _wrap_companion_call(
        lambda _c, _a: (_ for _ in ()).throw(CompanionUncertainOutcomeError("timed out mid-click")),
        allow_retry=False,
        tool_id=DESKTOP_CLICK_CONTROL_ID,
        companion_client=client,
    )
    with pytest.raises(CompanionUncertainOutcomeError):
        uncertain_click(ctx, {})
    held = ownership.get_ownership("127.0.0.1")
    assert held is not None and held.status == DesktopOwnershipStatus.UNCERTAIN_HELD
    assert held.owner_backend == DesktopOwnerBackend.MOD14_COMPANION

    # Subsequent NOCA or MOD-14 mutating call is rejected fail-closed while UNCERTAIN_HELD!
    with pytest.raises(DesktopOwnershipUncertainError):
        ownership.acquire_desktop_ownership(
            canonical_desktop_id="host.docker.internal",
            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
            owner_worker_id="noca-w2",
            owner_token=uuid4(),
        )
    with pytest.raises(TerminalToolError) as exc2:
        launch_adapter(ctx, {"app_name": "calc"})
    assert exc2.value.error_code == "desktop_ownership_uncertain"


# ---------------------------------------------------------------------------
# 4. Native NOCA CLI External Task Detection & Non-Interference
# ---------------------------------------------------------------------------


def test_external_cli_detection_distinguishes_external_tasks_fails_closed_and_never_modifies() -> None:
    transport = FakeNocaTransport()
    protocol = NocaProtocolClient(transport)

    # Mix of Orbi-managed active task, external standalone active task, and completed external task
    transport.enqueue_json(
        {
            "tasks": [
                {"task_id": "orbi-task-1", "state": "running", "query": "orbi"},
                {"task_id": "cli-external-99", "state": "running", "query": "manual cli"},
                {"task_id": "cli-old-done", "state": "completed", "query": "old"},
            ]
        }
    )
    report = detect_external_cli_tasks(
        protocol=protocol,
        sandbox_name="sbx-local",
        known_orbi_task_ids={"orbi-task-1"},
        mode=NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT,
    )
    assert report.has_external_activity is True
    assert report.external_active_task_ids == ("cli-external-99",)
    assert report.orbi_managed_active_task_ids == ("orbi-task-1",)
    # Strictly read-only `noca task list`: zero stop/pause/resume/modify commands emitted!
    assert len(transport.invocations) == 1
    assert transport.invocations[0].argv[:3] == ("noca", "task", "list")

    # Truncated / paginated task list MUST fail closed!
    transport.enqueue_json({"tasks": [], "truncated": True})
    with pytest.raises(NocaExternalCliConflictError) as exc_trunc:
        detect_external_cli_tasks(
            protocol=protocol,
            sandbox_name="sbx-local",
            known_orbi_task_ids=set(),
            mode=NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT,
        )
    assert exc_trunc.value.code == "external_cli_probe_unverifiable"


# ---------------------------------------------------------------------------
# 5. ADR-004 Break-Glass Approval & Evidence Validation
# ---------------------------------------------------------------------------


def test_break_glass_evidence_and_adr004_approval_binding_fail_closed() -> None:
    secret = "p30b-break-glass-approval-hmac-secret-012345"
    now = datetime.now(timezone.utc)
    ev = _valid_bg_evidence(now=now)
    ev.validate(now=now)

    aid, uid, tid, eid, sid, dtid = uuid4(), uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    proof = sign_break_glass_approval(
        approval_id=aid,
        approver_user_id=uid,
        tenant_id=tid,
        execution_id=eid,
        sandbox_id=sid,
        desktop_target_id=dtid,
        canonical_desktop_id="http://127.0.0.1:8765",
        evidence=ev,
        reason="Operator manually deleted OpenShell sandbox after host reboot",
        expires_at=now + timedelta(minutes=5),
        approval_hmac_secret=secret,
    )
    # Matching verification passes (even via equivalent alias 'localhost')
    verify_break_glass_approval(
        proof,
        expected_approver_user_id=uid,
        expected_tenant_id=tid,
        expected_execution_id=eid,
        expected_sandbox_id=sid,
        expected_desktop_target_id=dtid,
        expected_canonical_desktop_id="localhost",
        evidence=ev,
        expected_reason="Operator manually deleted OpenShell sandbox after host reboot",
        approval_hmac_secret=secret,
        now=now,
    )

    # Tampered reason, tampered evidence digest, wrong secret, or expired proof all fail closed!
    with pytest.raises(NocaBreakGlassError) as exc_reason:
        verify_break_glass_approval(
            proof,
            expected_approver_user_id=uid, expected_tenant_id=tid, expected_execution_id=eid,
            expected_sandbox_id=sid, expected_desktop_target_id=dtid, expected_canonical_desktop_id="localhost",
            evidence=ev, expected_reason="Altered reason", approval_hmac_secret=secret, now=now,
        )
    assert exc_reason.value.code == "approval_binding_mismatch"

    with pytest.raises(NocaBreakGlassError) as exc_sig:
        verify_break_glass_approval(
            proof,
            expected_approver_user_id=uid, expected_tenant_id=tid, expected_execution_id=eid,
            expected_sandbox_id=sid, expected_desktop_target_id=dtid, expected_canonical_desktop_id="localhost",
            evidence=ev, expected_reason=proof.reason, approval_hmac_secret="wrong-secret-0123456789", now=now,
        )
    assert exc_sig.value.code == "approval_signature_invalid"

    with pytest.raises(NocaBreakGlassError) as exc_exp:
        verify_break_glass_approval(
            proof,
            expected_approver_user_id=uid, expected_tenant_id=tid, expected_execution_id=eid,
            expected_sandbox_id=sid, expected_desktop_target_id=dtid, expected_canonical_desktop_id="localhost",
            evidence=ev, expected_reason=proof.reason, approval_hmac_secret=secret,
            now=now + timedelta(minutes=10),
        )
    assert exc_exp.value.code == "approval_expired"

    # Contradictory, stale, and missing evidence all fail closed!
    contradictory = replace(ev, contradictory_live_task_observed=True)
    with pytest.raises(NocaBreakGlassError) as exc_contra:
        contradictory.validate(now=now)
    assert exc_contra.value.code == "contradictory_evidence"

    stale = replace(ev, sandbox_verified_at=now - timedelta(minutes=10))
    with pytest.raises(NocaBreakGlassError) as exc_stale:
        stale.validate(now=now)
    assert exc_stale.value.code == "stale_or_future_evidence"

    no_halt = replace(ev, desktop_activity_ceased_verified=False)
    with pytest.raises(NocaBreakGlassError) as exc_halt:
        no_halt.validate(now=now)
    assert exc_halt.value.code == "missing_desktop_halt_evidence"

    # Reusing the exact same digest for both sandbox destruction and desktop halt fails closed!
    same_digest = replace(ev, desktop_probe_sha256=ev.sandbox_probe_sha256)
    with pytest.raises(NocaBreakGlassError) as exc_indep:
        same_digest.validate(now=now)
    assert exc_indep.value.code == "non_independent_evidence"


# ---------------------------------------------------------------------------
# 6. Orphaned-Thread Late-Completion Safety (Shutdown Fence + Revocation)
# ---------------------------------------------------------------------------


def test_orphaned_threads_cannot_access_invalidated_resources_or_release_replacement_ownership() -> None:
    fence = RuntimeShutdownFence()
    ownership = InMemoryDesktopOwnershipStore()

    # 6a. Privilege monitor thread waking up AFTER shutdown fence invalidation NEVER touches pools!
    pool_touched = False

    class _ExplodingClosedPools:
        def app_connection(self) -> Any:
            nonlocal pool_touched
            pool_touched = True
            raise RuntimeError("pool already closed")

    monitor = NocaPrivilegeDriftMonitor(
        _ExplodingClosedPools(),  # type: ignore[arg-type]
        enforce=True,
        interval_seconds=30.0,
        shutdown_fence=fence,
    )
    fence.invalidate(reason="unclean_shutdown")
    res = monitor.run_once()
    assert pool_touched is False
    assert res.passed is False
    assert "runtime_shutdown_invalidated" in res.failed_checks

    # 6b. Stop-recovery supervisor bounded STOPPED_UNCLEAN + late-waking thread cannot touch store/audit/ownership!
    fence2 = RuntimeShutdownFence()
    entered = threading.Event()
    unblock = threading.Event()
    post_wakeup_store_calls: list[str] = []

    class _FakeStopStore:
        def claim_next_stopping_for_recovery(self, **kwargs: Any) -> Any:
            if fence2.is_invalidated:
                post_wakeup_store_calls.append("claim")
                raise RuntimeError("pool closed")
            entered.set()
            unblock.wait(timeout=5.0)
            return None

        def release_reconciliation_lease(self, **kwargs: Any) -> bool:
            post_wakeup_store_calls.append("release")
            return False

    worker = NocaEmergencyStopRecoveryWorker(
        store=_FakeStopStore(),  # type: ignore[arg-type]
        protocol=NocaProtocolClient(FakeNocaTransport()),
        desktop_ownership=ownership,
        shutdown_fence=fence2,
    )
    sup = NocaStopRecoverySupervisor(
        worker=worker,
        poll_interval_seconds=0.05,
        shutdown_join_timeout_seconds=0.25,
        shutdown_fence=fence2,
    )

    async def _run() -> None:
        await sup.start()
        loop = asyncio.get_running_loop()
        assert await loop.run_in_executor(None, lambda: entered.wait(timeout=3.0)) is True
        t0 = time.monotonic()
        await sup.stop()
        elapsed = time.monotonic() - t0
        assert 0.2 <= elapsed < 1.5
        assert sup.state == NocaStopRecoveryState.STOPPED_UNCLEAN
        assert sup.orphaned_thread_count == 1
        # Container invalidates fence before closing pools, then stuck thread wakes up late!
        fence2.invalidate(reason="unclean_shutdown")
        unblock.set()
        await asyncio.sleep(0.1)
        assert post_wakeup_store_calls == []
        assert sup.orphaned_thread_count == 0  # Done callback cleaned up orphaned future cleanly

    asyncio.run(_run())

    # 6c. Revoked / superseded owner thread waking up late cannot release replacement worker's ownership!
    old_tok, new_tok = uuid4(), uuid4()
    old_lease = ownership.acquire_desktop_ownership(
        canonical_desktop_id="127.0.0.1",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="worker-old",
        owner_token=old_tok,
    )
    ownership.release_desktop_ownership_with_evidence(
        canonical_desktop_id="127.0.0.1",
        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
        owner_worker_id="worker-old",
        owner_token=old_tok,
        generation_id=old_lease.generation_id,
        evidence=build_desktop_release_evidence(evidence_source="break_glass", payload={"ok": True}),
    )
    new_lease = ownership.acquire_desktop_ownership(
        canonical_desktop_id="127.0.0.1",
        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
        owner_worker_id="mod14-replacement",
        owner_token=new_tok,
    )
    with pytest.raises(DesktopOwnershipFencedError):
        ownership.release_desktop_ownership_with_evidence(
            canonical_desktop_id="127.0.0.1",
            owner_backend=DesktopOwnerBackend.MOD19_NOCA,
            owner_worker_id="worker-old",
            owner_token=old_tok,
            generation_id=old_lease.generation_id,
            evidence=build_desktop_release_evidence(evidence_source="late_thread", payload={"late": True}),
        )
    still_held = ownership.get_ownership("127.0.0.1")
    assert still_held is not None
    assert still_held.status == DesktopOwnershipStatus.ACTIVE
    assert still_held.owner_token == new_tok
    assert still_held.generation_id == new_lease.generation_id
