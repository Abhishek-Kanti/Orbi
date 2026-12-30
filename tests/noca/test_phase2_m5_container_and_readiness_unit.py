"""Pure unit tests for NOCA Phase 2 M5: OrbiRuntimeContainer DI, shutdown order, secret redaction, and /readyz.

Strictly in-memory: ZERO PostgreSQL connections, ZERO Alembic execution, ZERO live NOCA subprocesses.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.logging_config import (
    extract_secrets_from_settings,
    register_log_secrets,
    sanitize_log_text,
)
from orbi.modules.mod09_authz.service import CheckResult
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    NocaAuthorizer,
    NocaCallerContext,
    NocaEmergencyStopRecoveryWorker,
    NocaGrantAction,
    NocaGrantValidationError,
    NocaPrincipalMembership,
    NocaProtocolClient,
    NocaService,
    NocaStopRecoveryState,
    NocaStopRecoverySupervisor,
)


# ---------------------------------------------------------------------------
# Minimal In-Memory Doubles (Zero DB / Zero OpenFGA / Zero Subprocess)
# ---------------------------------------------------------------------------


class _FakePools:
    def __init__(self, *, healthy: bool = True, events: list[str] | None = None) -> None:
        self.healthy = healthy
        self.events = events if events is not None else []

    def healthcheck(self) -> bool:
        return self.healthy

    @contextmanager
    def checkpoint_connection(self) -> Any:
        class _FakeConn:
            def execute(self, sql: str, params: Any = None) -> Any:
                class _Cur:
                    def fetchone(self) -> dict[str, Any]:
                        return {"tbl": "langgraph_checkpoints.checkpoints"}

                return _Cur()

        yield _FakeConn()

    def close(self, *, timeout: float = 5.0) -> None:
        self.events.append("pools.close")


class _FakeAuthz:
    def __init__(self, *, healthy: bool = True) -> None:
        self.healthy = healthy

    def healthcheck(self) -> bool:
        return self.healthy

    def check(self, *, user: str, relation: str, obj: str, correlation_id: Any = None) -> CheckResult:
        return CheckResult(allowed=True, policy_version=1, reason="ALLOWED", failed_closed=False)


class _FakeIdentityLookup:
    def get_membership(self, *, tenant_id: Any, user_id: Any) -> NocaPrincipalMembership:
        return NocaPrincipalMembership(
            user_id=user_id,
            tenant_id=tenant_id,
            user_active=True,
            membership_role="OWNER",
        )


class _FakePrivilegeMonitor:
    def __init__(self, *, is_verified: bool = True, drift_latched: bool = False) -> None:
        self.is_verified = is_verified
        self.drift_latched = drift_latched
        self.last_checked_at: datetime | None = datetime.now(timezone.utc) if is_verified else None
        self.stopped = False

    async def stop(self) -> None:
        self.stopped = True


class _FakeNocaStore:
    def __init__(self, *, counts: dict[str, int] | None = None, fail_prune: bool = False) -> None:
        self.counts = dict(counts or {"STOPPING": 0, "RECOVERY_REQUIRED": 0})
        self.fail_prune = fail_prune
        self.prune_calls = 0

    def count_executions_by_status(self) -> dict[str, int]:
        return dict(self.counts)

    def claim_next_stopping_for_recovery(self, **kwargs: Any) -> None:
        return None

    def prune_expired_consumed_grants(self) -> int:
        self.prune_calls += 1
        if self.fail_prune:
            raise RuntimeError("simulated prune error")
        return 3


class _FakeReconciler:
    def __init__(self, *, is_ready: bool = True, count: int = 2) -> None:
        self.is_ready = is_ready
        self.count = count
        self.calls = 0

    def run_once(self, *, worker_id: str | None = None, cancel_event: Any = None) -> int:
        self.calls += 1
        return self.count


def _build_wired_container(
    *,
    pg_healthy: bool = True,
    priv_verified: bool = True,
    drift_latched: bool = False,
    counts: dict[str, int] | None = None,
    supervisor_state: NocaStopRecoveryState = NocaStopRecoveryState.HEALTHY,
    supervisor_running: bool = True,
    emergency_transport_live: bool = False,
) -> tuple[OrbiRuntimeContainer, _FakePrivilegeMonitor, _FakeNocaStore]:
    settings = OrbiSettings(_env_file=None, enable_background_workers=False)
    container = OrbiRuntimeContainer(settings)
    container._started = True
    container.pools = _FakePools(healthy=pg_healthy)  # type: ignore[assignment]
    container.authz_service = _FakeAuthz(healthy=True)  # type: ignore[assignment]

    fake_store = _FakeNocaStore(counts=counts)
    fake_priv = _FakePrivilegeMonitor(is_verified=priv_verified, drift_latched=drift_latched)
    sup = NocaStopRecoverySupervisor(
        worker=NocaEmergencyStopRecoveryWorker(
            store=fake_store,  # type: ignore[arg-type]
            protocol=NocaProtocolClient(FakeNocaTransport()),
        )
    )
    # Drive exact supervisor readiness state deterministically without spawning threads
    sup._state = supervisor_state
    if supervisor_running:
        class _AliveTask:
            def done(self) -> bool:
                return False

        sup._supervisor_task = _AliveTask()  # type: ignore[assignment]
        sup._worker_task = _AliveTask()  # type: ignore[assignment]

    authz = NocaAuthorizer(
        identity_lookup=_FakeIdentityLookup(),
        authz_service=_FakeAuthz(),
        keyring=None,
    )
    svc = NocaService(
        store=fake_store,  # type: ignore[arg-type]
        authorizer=authz,
        stop_supervisor=sup,
        privilege_monitor=fake_priv,  # type: ignore[arg-type]
        noca_enabled=False,
        emergency_stop_transport_live=emergency_transport_live,
        enforce_least_privilege_db_role=True,
    )
    container.noca_store = fake_store  # type: ignore[assignment]
    container.noca_privilege_monitor = fake_priv  # type: ignore[assignment]
    container.noca_stop_recovery_supervisor = sup
    container.noca_service = svc
    return container, fake_priv, fake_store


# ---------------------------------------------------------------------------
# 1. Dynamic Readiness (/readyz + /api/v1/status + §4.3 & §13 Honesty)
# ---------------------------------------------------------------------------


def test_container_readiness_and_readyz_endpoint_reflect_noca_health_drift_and_supervisor() -> None:
    # 1. Healthy container -> ready=True, HTTP 200 on /readyz, all §13 keys present
    container, fake_priv, fake_store = _build_wired_container(
        counts={"STOPPING": 0, "RECOVERY_REQUIRED": 1},
        supervisor_state=NocaStopRecoveryState.HEALTHY,
        supervisor_running=True,
        emergency_transport_live=False,
    )
    report = container.check_readiness()
    assert report["ready"] is True
    assert report["degraded_components"] == []
    noca = report["components"]["noca"]
    assert noca["noca_enabled"] is False
    assert noca["noca_live_execution_allowed"] is False
    assert noca["noca_emergency_stop_api_enabled"] is True
    assert noca["noca_emergency_stop_transport_live"] is False
    assert noca["noca_db_least_privilege_verified"] is True
    assert noca["noca_stop_recovery_worker_state"] == "HEALTHY"
    assert noca["noca_stop_recovery_worker_running"] is True
    assert noca["noca_stopping_count"] == 0
    assert noca["noca_recovery_required_count"] == 1
    assert noca["noca_service_ready"] is True
    assert noca["noca_reconciler_ready"] is False
    assert noca["noca_queue_dispatcher_ready"] is False

    status_report = container.get_status_report()
    assert status_report["ready"] is True
    assert status_report["noca"]["noca_emergency_stop_api_enabled"] is True
    assert status_report["noca"]["noca_emergency_stop_transport_live"] is False

    # Wire into FastAPI app without entering lifespan (zero DB startup)
    app = create_app(settings=container.settings, container=container)
    client = TestClient(app)
    resp_ok = client.get("/readyz")
    assert resp_ok.status_code == 200
    assert resp_ok.json()["ready"] is True

    # 2. Mid-run F-02 privilege drift latch -> HTTP 503 on /readyz & ready=False!
    fake_priv.is_verified = False
    fake_priv.drift_latched = True
    resp_drift = client.get("/readyz")
    assert resp_drift.status_code == 503
    drift_body = resp_drift.json()
    assert drift_body["ready"] is False
    assert "noca_db_least_privilege" in drift_body["degraded_components"]
    assert drift_body["components"]["noca"]["noca_db_least_privilege_verified"] is False
    assert drift_body["components"]["noca"]["noca_service_ready"] is False

    # 3. Supervisor FAILED -> HTTP 503 unconditionally
    container_fail, _, _ = _build_wired_container(
        supervisor_state=NocaStopRecoveryState.FAILED,
        supervisor_running=False,
    )
    app_fail = create_app(settings=container_fail.settings, container=container_fail)
    resp_fail = TestClient(app_fail).get("/readyz")
    assert resp_fail.status_code == 503
    assert resp_fail.json()["ready"] is False
    assert "noca_stop_recovery_failed" in resp_fail.json()["degraded_components"]

    # 4. Supervisor DEGRADED with active STOPPING rows -> ready=False
    container_deg, _, _ = _build_wired_container(
        counts={"STOPPING": 2, "RECOVERY_REQUIRED": 0},
        supervisor_state=NocaStopRecoveryState.DEGRADED,
        supervisor_running=False,
    )
    deg_report = container_deg.check_readiness()
    assert deg_report["ready"] is False
    assert "noca_stop_recovery" in deg_report["degraded_components"]

    # 5. PG down -> check_readiness degrades cleanly without raising
    container_pg_down, _, _ = _build_wired_container(pg_healthy=False)
    down_report = container_pg_down.check_readiness()
    assert down_report["ready"] is False
    assert "noca_store_unreachable" in down_report["degraded_components"]


# ---------------------------------------------------------------------------
# 2. Shutdown Order (Plane 2 Stops BEFORE DatabasePools Close — §3.2)
# ---------------------------------------------------------------------------


def test_container_stop_shuts_down_noca_plane2_before_closing_db_pools() -> None:
    async def _run() -> None:
        events: list[str] = []
        settings = OrbiSettings(_env_file=None, enable_background_workers=False)
        container = OrbiRuntimeContainer(settings)
        container._started = True
        container.pools = _FakePools(healthy=True, events=events)  # type: ignore[assignment]

        class _RecordingNocaService:
            async def stop_plane2(self) -> None:
                events.append("noca.stop_plane2")

        container.noca_service = _RecordingNocaService()  # type: ignore[assignment]
        await container.stop()

        assert events == ["noca.stop_plane2", "pools.close"]
        assert container.noca_service is None
        assert container.noca_store is None
        assert container.noca_privilege_monitor is None
        assert container.noca_stop_recovery_supervisor is None
        assert container.pools is None
        assert container.is_started is False

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Reconciliation Helper, Secret Redaction, DI Passthrough & Keyring Guard
# ---------------------------------------------------------------------------


def test_reconcile_noca_once_passthrough_di_secret_redaction_and_unconfigured_keyring() -> None:
    # 1. create_app passes noca_transport through to OrbiRuntimeContainer cleanly
    fake_tr = FakeNocaTransport()
    app = create_app(
        settings=OrbiSettings(_env_file=None),
        noca_transport=fake_tr,
    )
    assert app.state.container._injected_noca_transport is fake_tr

    # 2. reconcile_noca_once runs reconciler + prunes grants and isolates prune errors
    container = OrbiRuntimeContainer(OrbiSettings(_env_file=None))
    fake_store = _FakeNocaStore(fail_prune=False)
    fake_rec = _FakeReconciler(is_ready=True, count=4)
    container.noca_store = fake_store  # type: ignore[assignment]
    container.noca_reconciler = fake_rec  # type: ignore[assignment]
    res = container.reconcile_noca_once()
    assert res == {
        "enabled": True,
        "skipped_busy": False,
        "reconciled": 4,
        "pruned_consumed_grants": 3,
    }
    assert fake_rec.calls == 1
    assert fake_store.prune_calls == 1

    # Prune error isolated cleanly
    fake_store.fail_prune = True
    res_err = container.reconcile_noca_once()
    assert res_err["reconciled"] == 4
    assert res_err["pruned_consumed_grants"] == 0

    # Non-overlapping lock guard skips busy call
    assert container._noca_reconcile_lock.acquire(blocking=False)
    try:
        assert container.reconcile_noca_once() == {"enabled": True, "skipped_busy": True}
    finally:
        container._noca_reconcile_lock.release()

    # 3. NOCA grant active + previous secrets are extracted from settings & scrubbed in logs
    s_active = "noca-grant-active-secret-9988776655"
    s_prev = "noca-grant-prev-secret-1122334455"
    cfg_with_secrets = OrbiSettings(
        _env_file=None,
        noca_grant_active_key_id="k2",
        noca_grant_hmac_master_secret=s_active,
        noca_grant_previous_key_id="k1",
        noca_grant_previous_hmac_master_secret=s_prev,
    )
    extracted = extract_secrets_from_settings(cfg_with_secrets)
    assert s_active in extracted
    assert s_prev in extracted
    register_log_secrets(extracted)
    scrubbed = sanitize_log_text(f"leak test active={s_active} prev={s_prev}")
    assert s_active not in scrubbed
    assert s_prev not in scrubbed

    # 4. Unconfigured keyring allows Plane 1 read-only but fails closed on grant issuance
    authz = NocaAuthorizer(
        identity_lookup=_FakeIdentityLookup(),
        authz_service=_FakeAuthz(),
        keyring=None,
    )
    ctx = NocaCallerContext(tenant_id=uuid4(), user_id=uuid4())
    authz.authorize_plane1_read(ctx)
    with pytest.raises(NocaGrantValidationError) as exc_info:
        authz.issue_grant(
            ctx,
            action=NocaGrantAction.EXECUTION_STOP,
            resource_id=uuid4(),
            request_fingerprint="a" * 64,
            resource_owner_user_id=ctx.user_id,
        )
    assert exc_info.value.code == "grant_keyring_unconfigured"


def test_enforce_least_privilege_false_keeps_verified_flag_honest_without_blocking_dev_readiness() -> None:
    """Explicit local-dev override (enforce=False) reports verified=False honestly while keeping /readyz 200."""
    container, fake_priv, fake_store = _build_wired_container(
        priv_verified=False,
        drift_latched=True,
        supervisor_state=NocaStopRecoveryState.HEALTHY,
        supervisor_running=True,
    )
    assert container.noca_service is not None
    # With enforce=True (default), unverified/drifted role MUST fail closed (/readyz 503)
    enforced_snap = container.noca_service.get_readiness_snapshot()
    assert enforced_snap.noca_db_least_privilege_verified is False
    assert enforced_snap.noca_service_ready is False
    assert "noca_db_least_privilege" in enforced_snap.degraded_components

    # With explicit local-dev override enforce=False, verified stays honestly False while service_ready=True
    container.noca_service._enforce_least_privilege_db_role = False
    dev_snap = container.noca_service.get_readiness_snapshot()
    assert dev_snap.noca_db_least_privilege_verified is False
    assert dev_snap.noca_service_ready is True
    assert "noca_db_least_privilege" not in dev_snap.degraded_components
