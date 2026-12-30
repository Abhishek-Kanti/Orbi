"""Phase 1 real PostgreSQL integration & concurrent transaction tests for Migration 0022.

These tests exercise REAL PostgreSQL partial unique constraints:
1. ``uq_noca_executions_one_active_per_sandbox``
2. ``uq_noca_executions_one_active_per_desktop_target`` (two-sandbox / one-desktop-target)

They NEVER fall back to SQLite. When local PostgreSQL (``orbi-postgres``) is unavailable,
the module cleanly skips so callers never mistake skipped checks for PostgreSQL proof.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import threading
from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    NocaDesktopTargetBusyError,
    NocaExecutionBridge,
    NocaExecutionStatus,
    NocaProtocolClient,
    NocaSandboxBusyError,
    PostgresNocaStore,
)


def _pg_reachable(dsn: str) -> bool:
    try:
        with psycopg.connect(dsn, connect_timeout=2) as conn:
            row = conn.execute("SELECT 1").fetchone()
            return bool(row and row[0] == 1)
    except Exception:
        return False


@pytest.fixture(scope="module")
def pg_pools() -> DatabasePools:
    settings = OrbiSettings(model_provider="stub", model_name="stub-v1")
    if not _pg_reachable(settings.psycopg_database_url):
        pytest.skip(
            "Live PostgreSQL (orbi-postgres) unavailable on host; "
            "real PG migration 0022 & concurrency tests require running PostgreSQL."
        )
    pools = DatabasePools(settings)
    pools.open(wait=True, timeout=10.0)
    try:
        with pools.app_connection() as conn:
            exists = conn.execute(
                "SELECT to_regclass('orbi_app.noca_executions') AS tbl"
            ).fetchone()
            if not exists or exists["tbl"] is None:
                pytest.skip(
                    "Migration 0022_noca_execution_bridge not applied to live PostgreSQL; "
                    "run `alembic upgrade head` first."
                )
        yield pools
    finally:
        pools.close(timeout=5.0)


def _seed_tenant_and_user(pools: DatabasePools) -> tuple[UUID, UUID]:
    tenant_id = uuid4()
    user_id = uuid4()
    slug = f"noca-p1-{tenant_id.hex[:10]}"
    handle = f"noca_user_{user_id.hex[:10]}"
    with pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, slug, "NOCA Phase 1 Test Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, handle, "NOCA Phase 1 Owner"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )
        conn.commit()
    return tenant_id, user_id


def test_postgres_concurrent_same_sandbox_partial_unique_constraint(pg_pools: DatabasePools) -> None:
    """Two concurrent PostgreSQL transactions competing for ONE sandbox_id: exactly 1 wins."""
    tenant_id, user_id = _seed_tenant_and_user(pg_pools)
    store = PostgresNocaStore(pg_pools)
    target = store.register_desktop_target(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        slug=f"tgt-{uuid4().hex[:8]}",
        display_name="PG Concurrency Desktop",
        host_identity=f"host-{uuid4().hex[:8]}.local",
        os_kind="windows",
    )
    sbx = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name=f"sbx-{uuid4().hex[:8]}",
    )

    barrier = threading.Barrier(2)
    results: list[object] = []

    def _attempt(task_suffix: str) -> None:
        barrier.wait(timeout=5.0)
        try:
            rec = store.create_execution(
                tenant_id=tenant_id,
                owner_user_id=user_id,
                sandbox_id=sbx.sandbox_id,
                desktop_target_id=target.desktop_target_id,
                noca_task_id=f"conc-sbx-{task_suffix}",
                authorization_ref="authz-concurrent",
                initial_status=NocaExecutionStatus.STARTING,
            )
            results.append(rec)
        except Exception as exc:
            results.append(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_attempt, "1")
        f2 = pool.submit(_attempt, "2")
        f1.result(timeout=10.0)
        f2.result(timeout=10.0)

    wins = [r for r in results if not isinstance(r, BaseException)]
    conflicts = [r for r in results if isinstance(r, NocaSandboxBusyError)]
    try:
        assert len(wins) == 1
        assert len(conflicts) == 1
    finally:
        for rec in wins:
            store.update_execution_state(
                rec.execution_id,
                status=NocaExecutionStatus.COMPLETED,
                completed_at=datetime.now(timezone.utc),
            )


def test_postgres_concurrent_two_sandboxes_one_desktop_target_constraint(
    pg_pools: DatabasePools,
) -> None:
    """Two concurrent transactions on Sandbox A and Sandbox B sharing ONE desktop_target_id: exactly 1 wins."""
    tenant_id, user_id = _seed_tenant_and_user(pg_pools)
    store = PostgresNocaStore(pg_pools)
    target = store.register_desktop_target(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        slug=f"shared-tgt-{uuid4().hex[:8]}",
        display_name="Shared Desktop Target",
        host_identity=f"shared-host-{uuid4().hex[:8]}.local",
        os_kind="windows",
    )
    sbx_a = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name=f"sbx-a-{uuid4().hex[:6]}",
    )
    sbx_b = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name=f"sbx-b-{uuid4().hex[:6]}",
    )

    barrier = threading.Barrier(2)
    results: list[object] = []

    def _attempt(sbx_id: UUID, label: str) -> None:
        barrier.wait(timeout=5.0)
        try:
            rec = store.create_execution(
                tenant_id=tenant_id,
                owner_user_id=user_id,
                sandbox_id=sbx_id,
                desktop_target_id=target.desktop_target_id,
                noca_task_id=f"conc-tgt-{label}",
                authorization_ref="authz-concurrent",
                initial_status=NocaExecutionStatus.STARTING,
            )
            results.append(rec)
        except Exception as exc:
            results.append(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_attempt, sbx_a.sandbox_id, "a")
        f2 = pool.submit(_attempt, sbx_b.sandbox_id, "b")
        f1.result(timeout=10.0)
        f2.result(timeout=10.0)

    wins = [r for r in results if not isinstance(r, BaseException)]
    conflicts = [r for r in results if isinstance(r, NocaDesktopTargetBusyError)]
    assert len(wins) == 1
    assert len(conflicts) == 1

    # Queued execution on the other sandbox IS permitted and activates once winner completes!
    winner = wins[0]
    other_sbx = sbx_b.sandbox_id if winner.sandbox_id == sbx_a.sandbox_id else sbx_a.sandbox_id
    queued = store.create_execution(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        sandbox_id=other_sbx,
        desktop_target_id=target.desktop_target_id,
        noca_task_id="queued-after-winner",
        authorization_ref="authz-queued",
        initial_status=NocaExecutionStatus.QUEUED,
    )
    with pytest.raises(NocaDesktopTargetBusyError):
        store.activate_queued_execution(queued.execution_id)

    store.update_execution_state(
        winner.execution_id,
        status=NocaExecutionStatus.COMPLETED,
        completed_at=datetime.now(timezone.utc),
    )
    activated = store.activate_queued_execution(queued.execution_id)
    try:
        assert activated.status == NocaExecutionStatus.STARTING
    finally:
        store.update_execution_state(
            activated.execution_id,
            status=NocaExecutionStatus.COMPLETED,
            completed_at=datetime.now(timezone.utc),
        )


def test_postgres_bridge_end_to_end_persistence_and_kill_switch(pg_pools: DatabasePools) -> None:
    """Verify PostgresNocaStore + NocaExecutionBridge + FakeNocaTransport persistence end-to-end."""
    tenant_id, user_id = _seed_tenant_and_user(pg_pools)
    store = PostgresNocaStore(pg_pools)
    transport = FakeNocaTransport()
    bridge = NocaExecutionBridge(
        store=store, client=NocaProtocolClient(transport), enabled=True
    )

    target = store.register_desktop_target(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        slug=f"e2e-tgt-{uuid4().hex[:8]}",
        display_name="E2E Desktop",
        host_identity=f"e2e-{uuid4().hex[:8]}.local",
        os_kind="windows",
    )
    sbx = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name=f"sbx-e2e-{uuid4().hex[:6]}",
    )

    transport.enqueue_text(f"Started harness task pg-t1 in sandbox {sbx.sandbox_name}\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        sandbox_id=sbx.sandbox_id,
        noca_task_id="pg-t1",
        query="Open settings",
        authorization_ref="authz-pg-e2e",
    )
    assert store.get_execution(ex.execution_id) is not None

    transport.enqueue_text("Stopped\n")
    transport.enqueue_json(
        {
            "task_id": "pg-t1",
            "state": "stopped",
            "status": "stopped",
            "query": "Open settings",
            "revision": 2,
            "used_requests": 1,
            "checkpoint": None,
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [],
            "missing_artifacts": [],
        }
    )
    report = bridge.request_kill_switch_stop(ex.execution_id, authorization_ref="authz-stop")
    assert report.tier == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED
    assert report.desktop_isolation_verified is False
    persisted = store.get_execution(ex.execution_id)
    assert persisted is not None
    assert persisted.status == NocaExecutionStatus.STOPPED
    assert persisted.kill_switch_state == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED
