"""MOD-19: Three-plane NocaService facade, startup drain gate, and dynamic readiness reporting.

Implements v7.2 §3, §4.3, §8.1–§8.2, §13:
- Plane 1 (Management / Read-Only): Always initialized, zero CLI calls, grant-free redacted reads.
- Plane 2 (Emergency Control & Supervised Stop-Recovery): Always initialized & supervised;
  owns startup drain gate, durable ``TX-STOP-1`` ``stop_execution``, uniform ``scrub_queued_query``,
  30s F-02 privilege-drift monitoring, and ``NocaStopRecoverySupervisor``.
- Plane 3 (Execution Plane): Strictly gated by ``noca_enabled=True`` AND zero F-02 privilege drift.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
import logging
from typing import Any
from uuid import UUID, uuid4

from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca.authz import (
    AuditRecorderPort,
    NocaAuthorizationGrant,
    NocaAuthorizer,
    NocaCallerContext,
    NocaGrantAction,
    compute_noca_request_fingerprint,
)
from orbi.modules.mod19_noca.desktop_ownership import (
    BreakGlassApprovalProof,
    DesktopOwnershipPort,
    ForceCloseDestroyedEvidence,
    NocaExternalCliMode,
    RuntimeShutdownFence,
    canonicalize_desktop_target_identity,
    verify_break_glass_approval,
)
from orbi.modules.mod19_noca.errors import (
    NocaBreakGlassError,
    NocaDisabledError,
    NocaDrainGateError,
    NocaNotFoundError,
)
from orbi.modules.mod19_noca.models import (
    NocaDesktopTargetRecord,
    NocaExecutionStatus,
    NocaExecutionSummary,
    NocaSandboxRecord,
    NocaStopRecoveryState,
)
from orbi.modules.mod19_noca.privileges import (
    NocaPrivilegeContractError,
    NocaPrivilegeDriftMonitor,
)
from orbi.modules.mod19_noca.store import NocaPhase2StorePort
from orbi.modules.mod19_noca.workers import (
    NocaQueueDispatcher,
    NocaReconciler,
    NocaStopRecoverySupervisor,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class NocaReadinessSnapshot:
    """Dynamic readiness snapshot matching v7.2 §4.3 & §13 field-for-field."""

    noca_enabled: bool
    noca_live_execution_allowed: bool
    noca_emergency_stop_api_enabled: bool
    noca_emergency_stop_transport_live: bool
    noca_db_least_privilege_verified: bool
    noca_privilege_audit_last_checked_at: datetime | None
    noca_stop_recovery_worker_state: NocaStopRecoveryState
    noca_stop_recovery_worker_running: bool
    noca_stop_recovery_restart_count: int
    noca_stop_recovery_orphaned_thread_count: int
    noca_stopping_count: int
    noca_recovery_required_count: int
    noca_service_ready: bool
    noca_reconciler_ready: bool
    noca_queue_dispatcher_ready: bool
    degraded_components: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "noca_enabled": self.noca_enabled,
            "noca_live_execution_allowed": self.noca_live_execution_allowed,
            "noca_emergency_stop_api_enabled": self.noca_emergency_stop_api_enabled,
            "noca_emergency_stop_transport_live": self.noca_emergency_stop_transport_live,
            "noca_db_least_privilege_verified": self.noca_db_least_privilege_verified,
            "noca_privilege_audit_last_checked_at": (
                self.noca_privilege_audit_last_checked_at.isoformat()
                if self.noca_privilege_audit_last_checked_at is not None
                else None
            ),
            "noca_stop_recovery_worker_state": self.noca_stop_recovery_worker_state.value,
            "noca_stop_recovery_worker_running": self.noca_stop_recovery_worker_running,
            "noca_stop_recovery_restart_count": self.noca_stop_recovery_restart_count,
            "noca_stop_recovery_orphaned_thread_count": self.noca_stop_recovery_orphaned_thread_count,
            "noca_stopping_count": self.noca_stopping_count,
            "noca_recovery_required_count": self.noca_recovery_required_count,
            "noca_service_ready": self.noca_service_ready,
            "noca_reconciler_ready": self.noca_reconciler_ready,
            "noca_queue_dispatcher_ready": self.noca_queue_dispatcher_ready,
            "degraded_components": list(self.degraded_components),
        }


class NocaService:
    """Three-plane MOD-19 application service facade."""

    def __init__(
        self,
        *,
        store: NocaPhase2StorePort,
        authorizer: NocaAuthorizer,
        stop_supervisor: NocaStopRecoverySupervisor,
        reconciler: NocaReconciler | None = None,
        dispatcher: NocaQueueDispatcher | None = None,
        privilege_monitor: NocaPrivilegeDriftMonitor | None = None,
        audit_service: AuditRecorderPort | None = None,
        noca_enabled: bool = False,
        emergency_stop_transport_live: bool = False,
        enforce_least_privilege_db_role: bool = True,
        lease_ttl_seconds: float = 60.0,
        desktop_ownership: DesktopOwnershipPort | None = None,
        approval_hmac_secret: str | bytes | None = None,
        external_cli_mode: NocaExternalCliMode = NocaExternalCliMode.SEPARATE_TARGET_ISOLATED,
        shutdown_fence: RuntimeShutdownFence | None = None,
    ) -> None:
        self._store = store
        self._authorizer = authorizer
        self._stop_supervisor = stop_supervisor
        self._reconciler = reconciler
        self._dispatcher = dispatcher
        self._privilege_monitor = privilege_monitor
        self._audit_service = audit_service
        self._noca_enabled = bool(noca_enabled)
        self._emergency_stop_transport_live = bool(emergency_stop_transport_live)
        self._enforce_least_privilege_db_role = bool(enforce_least_privilege_db_role)
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._desktop_ownership = desktop_ownership
        self._approval_hmac_secret = approval_hmac_secret
        self._external_cli_mode = external_cli_mode
        self._shutdown_fence = shutdown_fence
        self._orphaned_startup_futures: set[asyncio.Future[Any]] = set()
        self._startup_unclean_shutdown: bool = False

    @property
    def unclean_shutdown(self) -> bool:
        return bool(
            self._startup_unclean_shutdown
            or len(self._orphaned_startup_futures) > 0
            or getattr(self._stop_supervisor, "state", None) == NocaStopRecoveryState.STOPPED_UNCLEAN
            or (
                self._privilege_monitor is not None
                and getattr(self._privilege_monitor, "unclean_shutdown", False)
            )
        )

    @property
    def noca_enabled(self) -> bool:
        return self._noca_enabled

    @property
    def emergency_stop_transport_live(self) -> bool:
        return self._emergency_stop_transport_live

    @property
    def stop_supervisor(self) -> NocaStopRecoverySupervisor:
        return self._stop_supervisor

    @property
    def privilege_monitor(self) -> NocaPrivilegeDriftMonitor | None:
        return self._privilege_monitor

    def _require_plane3_enabled(self) -> None:
        if not self._noca_enabled:
            raise NocaDisabledError(
                "NOCA Plane 3 execution plane is disabled (ORBI_NOCA_ENABLED=false)"
            )
        if self._privilege_monitor is not None and self._privilege_monitor.drift_latched:
            raise NocaPrivilegeContractError(
                "NOCA Plane 3 mutations halted: PostgreSQL least-privilege drift has latched fail-closed"
            )

    # ------------------------------------------------------------------
    # Plane 2: Startup Lifecycle, Drain Gate & Dynamic Readiness
    # ------------------------------------------------------------------

    def run_startup_drain_gate(self) -> int:
        """Fail closed if active/``STOPPING`` rows exist while emergency-stop transport is not live (§12.2)."""
        active_or_stopping = self._store.startup_drain_gate()
        if active_or_stopping > 0 and not self._emergency_stop_transport_live:
            raise NocaDrainGateError(
                f"Startup drain gate blocked: {active_or_stopping} active/STOPPING NOCA "
                "execution(s) exist while emergency stop transport is not live. "
                "Enable ORBI_NOCA_EMERGENCY_CONTROL_ENABLED=true or drain active rows first."
            )
        return active_or_stopping

    async def _run_startup_thread_bounded(self, fn: Callable[[], Any], *, label: str) -> Any:
        """Run a blocking Plane 2 startup DB check in an executor and drain its OS thread on cancellation."""
        loop = asyncio.get_running_loop()

        def _fenced_fn() -> Any:
            if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                return None
            try:
                return fn()
            except Exception:
                if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
                    return None
                raise

        fut = loop.run_in_executor(None, _fenced_fn)
        try:
            return await asyncio.shield(fut)
        except BaseException:
            if not fut.done():
                join_timeout = getattr(self._stop_supervisor, "shutdown_join_timeout_seconds", 10.0)
                try:
                    await asyncio.wait_for(asyncio.shield(fut), timeout=float(join_timeout))
                except TimeoutError:
                    self._startup_unclean_shutdown = True
                    self._orphaned_startup_futures.add(fut)

                    def _cleanup(done_fut: asyncio.Future[Any]) -> None:
                        self._orphaned_startup_futures.discard(done_fut)
                        if not done_fut.cancelled():
                            try:
                                done_fut.exception()
                            except Exception:
                                pass

                    fut.add_done_callback(_cleanup)
                    logger.error(
                        "noca.startup.unresponsive_thread",
                        extra={"step": label, "join_timeout_seconds": float(join_timeout)},
                    )
                except Exception:
                    pass
            raise

    async def start_plane2(self) -> None:
        """Unconditionally initialize Plane 2 privilege audit, drain gate, and stop-recovery supervisor."""
        self._startup_unclean_shutdown = False
        try:
            if self._privilege_monitor is not None:
                await self._run_startup_thread_bounded(
                    self._privilege_monitor.run_startup_check,
                    label="privilege_startup_check",
                )
                await self._privilege_monitor.start()
            elif not self._enforce_least_privilege_db_role:
                logger.warning(
                    "noca.security.least_privilege_audit_disabled",
                    extra={"enforce_least_privilege_db_role": False},
                )
            await self._run_startup_thread_bounded(
                self.run_startup_drain_gate,
                label="startup_drain_gate",
            )
            await self._stop_supervisor.start()
        except BaseException:
            # Clean up any already-started Plane 2 background tasks on partial startup failure or cancellation
            await self.stop_plane2()
            raise

    async def stop_plane2(self) -> None:
        """Gracefully stop Plane 2 supervisor and periodic F-02 privilege-drift monitor."""
        try:
            await self._stop_supervisor.stop()
        finally:
            if self._privilege_monitor is not None:
                join_timeout = getattr(self._stop_supervisor, "shutdown_join_timeout_seconds", 10.0)
                stop_fn = self._privilege_monitor.stop
                try:
                    await stop_fn(join_timeout_seconds=float(join_timeout))
                except TypeError:
                    await stop_fn()

    def get_readiness_snapshot(self, *, db_available: bool = True) -> NocaReadinessSnapshot:
        """Compute dynamic readiness distinguishing §4.3 emergency-control states and F-02 drift."""
        sup = self._stop_supervisor.readiness_snapshot()
        counts_ok = False
        stopping_count = 0
        recovery_required_count = 0
        if db_available:
            try:
                counts = self._store.count_executions_by_status()
                stopping_count = int(counts.get(NocaExecutionStatus.STOPPING.value, 0))
                recovery_required_count = int(counts.get(NocaExecutionStatus.RECOVERY_REQUIRED.value, 0))
                counts_ok = True
            except Exception:
                counts_ok = False

        if self._privilege_monitor is not None:
            db_priv_verified = self._privilege_monitor.is_verified
            priv_checked_at = self._privilege_monitor.last_checked_at
            drift_latched = self._privilege_monitor.drift_latched
        else:
            db_priv_verified = not self._enforce_least_privilege_db_role
            priv_checked_at = None
            drift_latched = False

        degraded: list[str] = []
        if sup.state == NocaStopRecoveryState.DEGRADED:
            degraded.append("noca_stop_recovery")
        elif sup.state in (NocaStopRecoveryState.FAILED, NocaStopRecoveryState.STOPPED_UNCLEAN):
            degraded.append("noca_stop_recovery_failed")
        if self._enforce_least_privilege_db_role and (drift_latched or not db_priv_verified):
            degraded.append("noca_db_least_privilege")
        if not counts_ok:
            degraded.append("noca_store_unreachable")

        priv_ready = (not self._enforce_least_privilege_db_role) or (db_priv_verified and not drift_latched)
        supervisor_ready = sup.is_ready(stopping_count=stopping_count)
        service_ready = bool(counts_ok and priv_ready and supervisor_ready)

        reconciler_ready = bool(
            service_ready
            and self._noca_enabled
            and self._reconciler is not None
            and self._reconciler.is_ready
        )
        dispatcher_ready = bool(
            service_ready
            and self._noca_enabled
            and self._dispatcher is not None
            and self._dispatcher.is_ready
        )

        return NocaReadinessSnapshot(
            noca_enabled=self._noca_enabled,
            noca_live_execution_allowed=False,
            noca_emergency_stop_api_enabled=True,
            noca_emergency_stop_transport_live=self._emergency_stop_transport_live,
            noca_db_least_privilege_verified=db_priv_verified,
            noca_privilege_audit_last_checked_at=priv_checked_at,
            noca_stop_recovery_worker_state=sup.state,
            noca_stop_recovery_worker_running=sup.worker_running,
            noca_stop_recovery_restart_count=sup.restart_count,
            noca_stop_recovery_orphaned_thread_count=sup.orphaned_thread_count,
            noca_stopping_count=stopping_count,
            noca_recovery_required_count=recovery_required_count,
            noca_service_ready=service_ready,
            noca_reconciler_ready=reconciler_ready,
            noca_queue_dispatcher_ready=dispatcher_ready,
            degraded_components=tuple(degraded),
        )

    # ------------------------------------------------------------------
    # Plane 1: Management & Redacted Read-Only Queries (Zero CLI Calls)
    # ------------------------------------------------------------------

    def register_desktop_target(
        self,
        ctx: NocaCallerContext,
        *,
        grant: NocaAuthorizationGrant,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord:
        target_id = desktop_target_id or grant.resource_id
        fp = compute_noca_request_fingerprint(
            NocaGrantAction.TARGET_REGISTER,
            {
                "desktop_target_id": str(target_id),
                "slug": slug.strip(),
                "host_identity": host_identity.strip().lower(),
                "os_kind": os_kind.strip().lower(),
                "controller_port": int(controller_port),
            },
        )
        self._authorizer.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.TARGET_REGISTER,
            expected_resource_id=target_id,
            expected_request_fingerprint=fp,
        )
        return self._store.register_desktop_target(
            tenant_id=ctx.tenant_id,
            owner_user_id=ctx.user_id,
            slug=slug,
            display_name=display_name,
            host_identity=host_identity,
            os_kind=os_kind,
            controller_port=controller_port,
            companion_endpoint=companion_endpoint,
            metadata=metadata,
            desktop_target_id=target_id,
        )

    def register_sandbox(
        self,
        ctx: NocaCallerContext,
        *,
        grant: NocaAuthorizationGrant,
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
        target = self._store.get_desktop_target(desktop_target_id)
        if target is None or target.tenant_id != ctx.tenant_id:
            raise NocaNotFoundError(f"Desktop target {desktop_target_id} not found for tenant")
        sid = sandbox_id or grant.resource_id
        fp = compute_noca_request_fingerprint(
            NocaGrantAction.SANDBOX_REGISTER,
            {
                "sandbox_id": str(sid),
                "desktop_target_id": str(desktop_target_id),
                "sandbox_name": sandbox_name.strip(),
                "agent_runtime": agent_runtime.strip(),
                "is_lite": bool(is_lite),
            },
        )
        self._authorizer.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.SANDBOX_REGISTER,
            expected_resource_id=sid,
            expected_request_fingerprint=fp,
            resource_tenant_id=target.tenant_id,
        )
        return self._store.register_sandbox(
            tenant_id=ctx.tenant_id,
            owner_user_id=ctx.user_id,
            desktop_target_id=desktop_target_id,
            sandbox_name=sandbox_name,
            agent_runtime=agent_runtime,
            openshell_workspace=openshell_workspace,
            noca_version_pin=noca_version_pin,
            openshell_version_pin=openshell_version_pin,
            is_lite=is_lite,
            metadata=metadata,
            sandbox_id=sid,
        )

    def get_execution(
        self,
        ctx: NocaCallerContext,
        execution_id: UUID,
    ) -> NocaExecutionSummary:
        """Plane 1 grant-free read returning redacted ``NocaExecutionSummary`` (no ``queued_query``)."""
        rec = self._store.get_execution(execution_id)
        if rec is None or rec.tenant_id != ctx.tenant_id:
            # Authorize first so unauthorized callers cannot probe existence
            self._authorizer.authorize_plane1_read(ctx)
            raise NocaNotFoundError(f"Execution {execution_id} not found for tenant")
        self._authorizer.authorize_plane1_read(
            ctx,
            resource_tenant_id=rec.tenant_id,
            resource_owner_user_id=rec.owner_user_id,
        )
        return NocaExecutionSummary.from_record(rec)

    def get_execution_by_idempotency_key(
        self,
        ctx: NocaCallerContext,
        idempotency_key: str,
    ) -> NocaExecutionSummary | None:
        """Plane 1 grant-free idempotency recovery read (v7.2 §8.2; redacted DTO)."""
        self._authorizer.authorize_plane1_read(ctx)
        rec = self._store.get_execution_by_idempotency_key(
            tenant_id=ctx.tenant_id,
            idempotency_key=idempotency_key,
        )
        if rec is None:
            return None
        self._authorizer.authorize_plane1_read(
            ctx,
            resource_tenant_id=rec.tenant_id,
            resource_owner_user_id=rec.owner_user_id,
        )
        return NocaExecutionSummary.from_record(rec)

    def list_executions(
        self,
        ctx: NocaCallerContext,
        *,
        status: NocaExecutionStatus | None = None,
        limit: int = 100,
    ) -> tuple[NocaExecutionSummary, ...]:
        """Plane 1 grant-free redacted listing scoped strictly to caller tenant and ownership."""
        membership = self._authorizer.authorize_plane1_read(ctx)
        rows = self._store.list_executions(
            tenant_id=ctx.tenant_id,
            status=status,
            limit=limit,
        )
        visible = [
            NocaExecutionSummary.from_record(r)
            for r in rows
            if membership.is_tenant_owner or r.owner_user_id == ctx.user_id
        ]
        return tuple(visible)

    # ------------------------------------------------------------------
    # Plane 2: Durable Emergency Stop & Uniform Query Scrub (Always Available)
    # ------------------------------------------------------------------

    def stop_execution(
        self,
        ctx: NocaCallerContext,
        *,
        execution_id: UUID,
        grant: NocaAuthorizationGrant,
        stop_worker_id: str | None = None,
    ) -> tuple[NocaExecutionSummary, str]:
        """Plane 2 durable ``TX-STOP-1`` emergency stop request (available even when ``noca_enabled=False``)."""
        rec = self._store.get_execution(execution_id)
        if rec is None or rec.tenant_id != ctx.tenant_id:
            self._authorizer.authorize_plane1_read(ctx)
            raise NocaNotFoundError(f"Execution {execution_id} not found for tenant")
        fp = compute_noca_request_fingerprint(
            NocaGrantAction.EXECUTION_STOP,
            {"execution_id": str(execution_id)},
        )
        self._authorizer.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=execution_id,
            expected_request_fingerprint=fp,
            resource_owner_user_id=rec.owner_user_id,
            resource_tenant_id=rec.tenant_id,
        )
        worker_id = stop_worker_id or f"noca-stop-api-{uuid4().hex[:8]}"
        updated, disposition = self._store.request_stop_atomic(
            execution_id=execution_id,
            tenant_id=ctx.tenant_id,
            grant=grant,
            stop_worker_id=worker_id,
            stop_lease_token=uuid4(),
            lease_ttl_seconds=self._lease_ttl_seconds,
            audit_service=self._audit_service,
            correlation_id=ctx.correlation_id,
        )
        return NocaExecutionSummary.from_record(updated), disposition

    def scrub_queued_query(
        self,
        ctx: NocaCallerContext,
        *,
        execution_id: UUID,
        grant: NocaAuthorizationGrant,
    ) -> bool:
        """Plane 2 uniform fail-closed ``queued_query`` scrub rejecting any active lease (§12.10)."""
        rec = self._store.get_execution(execution_id)
        if rec is None or rec.tenant_id != ctx.tenant_id:
            self._authorizer.authorize_plane1_read(ctx)
            raise NocaNotFoundError(f"Execution {execution_id} not found for tenant")
        fp = compute_noca_request_fingerprint(
            NocaGrantAction.EXECUTION_SCRUB_QUERY,
            {"execution_id": str(execution_id)},
        )
        self._authorizer.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.EXECUTION_SCRUB_QUERY,
            expected_resource_id=execution_id,
            expected_request_fingerprint=fp,
            resource_owner_user_id=rec.owner_user_id,
            resource_tenant_id=rec.tenant_id,
        )
        return self._store.scrub_queued_query(
            execution_id=execution_id,
            tenant_id=ctx.tenant_id,
        )

    def _emit_break_glass_rejected_audit(
        self,
        *,
        ctx: NocaCallerContext,
        execution_id: UUID,
        reason_code: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        if self._audit_service is None:
            return
        if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
            return
        try:
            self._audit_service.record_event(
                correlation_id=ctx.correlation_id,
                event_type="noca.break_glass.force_close_rejected",
                actor=ctx.actor_ref,
                outcome=AuditOutcome.DENIED,
                tenant_id=ctx.tenant_id,
                details={
                    "execution_id": str(execution_id),
                    "reason_code": reason_code,
                    **dict(details or {}),
                },
                conn=None,
            )
        except Exception:
            logger.exception("noca.break_glass.rejected_audit_failed")

    def force_close_destroyed_execution(
        self,
        ctx: NocaCallerContext,
        *,
        execution_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        canonical_desktop_id: str,
        grant: NocaAuthorizationGrant,
        approval: BreakGlassApprovalProof,
        evidence: ForceCloseDestroyedEvidence,
        idempotency_key: str,
        reason: str,
    ) -> tuple[NocaExecutionSummary, bool, bool]:
        """Plane 2 authorized break-glass ``noca.execution.force_close_destroyed`` (ADR-015 + ADR-004).

        Available even when ``noca_enabled=False``. Never automatic: requires live PG OWNER +
        OpenFGA ``tenant#admin`` + ``instance#operator``, single-use HKDF grant, explicit human
        ADR-004 cryptographic approval proof, and fresh independent sandbox-destroyed +
        desktop-activity-ceased evidence. Returns ``(summary, ownership_released, performed_new_close)``.
        """
        if not self._approval_hmac_secret:
            self._emit_break_glass_rejected_audit(
                ctx=ctx, execution_id=execution_id, reason_code="approval_hmac_secret_unconfigured"
            )
            raise NocaBreakGlassError(
                "approval_hmac_secret is required for break-glass force_close_destroyed",
                code="approval_hmac_secret_unconfigured",
            )
        if not idempotency_key or not idempotency_key.strip():
            self._emit_break_glass_rejected_audit(
                ctx=ctx, execution_id=execution_id, reason_code="missing_idempotency_key"
            )
            raise NocaBreakGlassError("idempotency_key must not be blank", code="missing_idempotency_key")
        if not reason or not reason.strip():
            self._emit_break_glass_rejected_audit(
                ctx=ctx, execution_id=execution_id, reason_code="missing_reason"
            )
            raise NocaBreakGlassError("reason must not be blank", code="missing_reason")

        canon_id = canonicalize_desktop_target_identity(canonical_desktop_id)
        fp = compute_noca_request_fingerprint(
            NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
            {
                "execution_id": str(execution_id),
                "sandbox_id": str(sandbox_id),
                "desktop_target_id": str(desktop_target_id),
                "canonical_desktop_id": canon_id,
                "approval_id": str(approval.approval_id),
                "sandbox_probe_sha256": evidence.sandbox_probe_sha256.strip().lower(),
                "desktop_probe_sha256": evidence.desktop_probe_sha256.strip().lower(),
                "idempotency_key": idempotency_key.strip(),
                "reason": reason.strip(),
            },
        )
        try:
            # 1. OpenFGA (tenant#admin + instance#operator) + live PG OWNER + single-use grant verification
            self._authorizer.verify_grant_for_consumption(
                ctx,
                grant,
                expected_action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                expected_resource_id=execution_id,
                expected_request_fingerprint=fp,
                expected_idempotency_key=idempotency_key.strip(),
                resource_tenant_id=ctx.tenant_id,
            )
            # 2. Validate independent sandbox-destruction + desktop-halt evidence fail-closed
            evidence.validate()
            # 3. Verify explicit human ADR-004 cryptographic approval binding
            verify_break_glass_approval(
                approval,
                expected_approver_user_id=ctx.user_id,
                expected_tenant_id=ctx.tenant_id,
                expected_execution_id=execution_id,
                expected_sandbox_id=sandbox_id,
                expected_desktop_target_id=desktop_target_id,
                expected_canonical_desktop_id=canon_id,
                evidence=evidence,
                expected_reason=reason,
                approval_hmac_secret=self._approval_hmac_secret,
            )
            # 4. Atomic PostgreSQL transition + desktop ownership release + MOD-15 audit
            updated, ownership_released, performed_new = self._store.force_close_destroyed_atomic(
                execution_id=execution_id,
                tenant_id=ctx.tenant_id,
                sandbox_id=sandbox_id,
                desktop_target_id=desktop_target_id,
                canonical_desktop_id=canon_id,
                grant=grant,
                approval=approval,
                evidence=evidence,
                idempotency_key=idempotency_key.strip(),
                request_fingerprint=fp,
                reason=reason.strip(),
                audit_service=self._audit_service,
                correlation_id=ctx.correlation_id,
            )
            return NocaExecutionSummary.from_record(updated), ownership_released, performed_new
        except Exception as exc:
            self._emit_break_glass_rejected_audit(
                ctx=ctx,
                execution_id=execution_id,
                reason_code=getattr(exc, "code", type(exc).__name__),
                details={
                    "approval_id": str(approval.approval_id),
                    "idempotency_key": idempotency_key.strip(),
                    "error_type": type(exc).__name__,
                },
            )
            raise

    # ------------------------------------------------------------------
    # Plane 3: Governed Execution Plane (Gated by noca_enabled & F-02)
    # ------------------------------------------------------------------

    def request_execution(
        self,
        ctx: NocaCallerContext,
        *,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        query: str,
        grant: NocaAuthorizationGrant,
        idempotency_key: str | None = None,
        orbi_task_id: UUID | None = None,
        noca_task_id: str | None = None,
    ) -> tuple[NocaExecutionSummary, bool]:
        """Plane 3 queued execution request (strictly gated by ``noca_enabled`` and F-02 drift)."""
        self._require_plane3_enabled()
        if not query or not query.strip():
            raise ValueError("query must not be blank")
        sandbox = self._store.get_sandbox(sandbox_id)
        if sandbox is None or sandbox.tenant_id != ctx.tenant_id:
            raise NocaNotFoundError(f"Sandbox {sandbox_id} not found for tenant")
        if sandbox.desktop_target_id != desktop_target_id:
            raise ValueError("desktop_target_id does not match sandbox.desktop_target_id")

        fp = compute_noca_request_fingerprint(
            NocaGrantAction.EXECUTION_REQUEST,
            {
                "sandbox_id": str(sandbox_id),
                "desktop_target_id": str(desktop_target_id),
                "query": query,
                "idempotency_key": idempotency_key,
                "orbi_task_id": str(orbi_task_id) if orbi_task_id is not None else None,
            },
        )
        self._authorizer.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.EXECUTION_REQUEST,
            expected_resource_id=sandbox_id,
            expected_request_fingerprint=fp,
            expected_idempotency_key=idempotency_key,
            resource_owner_user_id=sandbox.owner_user_id,
            resource_tenant_id=sandbox.tenant_id,
        )

        tid_str = noca_task_id or f"noca-{uuid4().hex[:16]}"
        rec, created = self._store.create_execution_with_grant(
            tenant_id=ctx.tenant_id,
            owner_user_id=ctx.user_id,
            sandbox_id=sandbox_id,
            desktop_target_id=desktop_target_id,
            noca_task_id=tid_str,
            grant=grant,
            initial_status=NocaExecutionStatus.QUEUED,
            queued_query=query,
            idempotency_key=idempotency_key,
            request_fingerprint=fp if idempotency_key is not None else None,
            orbi_task_id=orbi_task_id,
            audit_service=self._audit_service,
            correlation_id=ctx.correlation_id,
        )
        return NocaExecutionSummary.from_record(rec), created

    def reconcile_once(self) -> int:
        """Execute one Plane 3 ordinary reconciliation sweep (strictly gated)."""
        self._require_plane3_enabled()
        if self._reconciler is None:
            return 0
        return self._reconciler.run_once()

    def dispatch_once(self) -> int:
        """Execute one Plane 3 queued-dispatch sweep (strictly gated; no-op while live execution disabled)."""
        self._require_plane3_enabled()
        if self._dispatcher is None:
            return 0
        return self._dispatcher.run_once()
