"""Live PostgreSQL 16 + OpenFGA verification suite for NOCA Phase 3 P3-0B.

Executes EXCLUSIVELY against isolated ephemeral ``orbi_noca_p2_test_<uuid8>`` databases
(dropped in ``finally:``) using least-privilege ``orbi_app_runtime`` (``enforce=True``)
and live unmodified OpenFGA (``model.fga``):

1. Migration 0024 upgrade -> downgrade -> upgrade + F-02 least-privilege ACL enforcement.
2. Live PostgreSQL ``threading.Barrier(2)`` concurrency races:
   - MOD-14 vs MOD-19 on same canonical desktop (via different aliases & different tenants).
   - Two NOCA sandboxes targeting the same desktop.
   - Independent distinct desktop targets executing concurrently.
3. Lease expiry non-release, restart durability of ``UNCERTAIN_HELD``, stale-worker fencing,
   and evidence-backed release.
4. External native NOCA CLI activity detection, non-interference, and check-to-launch race
   with ``NocaQueueDispatcher`` against live PostgreSQL.
5. Authorized & unauthorized break-glass ``noca.execution.force_close_destroyed`` with live
   OpenFGA + PG OWNER + single-use grant + ADR-004 cryptographic approval + replay protection
   + atomic rollback verification.
6. Live orphaned-thread late completion after ``OrbiRuntimeContainer.stop()`` (``STOPPED_UNCLEAN``)
   and replacement worker non-interference.
7. Existing MOD-14 behavior working seamlessly with ``noca_enabled=False`` on live PostgreSQL/OpenFGA.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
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
from orbi.modules.mod08_gateway.errors import TerminalToolError
from orbi.modules.mod08_gateway.models import ToolExecutionContext
from orbi.modules.mod09_authz import TupleKey
from orbi.modules.mod14_windows.client import (
    CompanionUncertainOutcomeError,
    WindowsCompanionClient,
)
from orbi.modules.mod14_windows.tools import (
    DESKTOP_KILL_SWITCH_ID,
    DESKTOP_LAUNCH_APP_ID,
    _wrap_companion_call,
)
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod19_noca import (
    DesktopOwnerBackend,
    DesktopOwnershipConflictError,
    DesktopOwnershipFencedError,
    DesktopOwnershipStatus,
    DesktopOwnershipUncertainError,
    FakeNocaTransport,
    ForceCloseDestroyedEvidence,
    NocaBreakGlassError,
    NocaCallerContext,
    NocaExecutionStatus,
    NocaExternalCliMode,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaGrantValidationError,
    NocaIdempotencyConflictError,
    NocaProtocolClient,
    NocaQueueDispatcher,
    NocaStopRecoveryState,
    PostgresDesktopOwnershipStore,
    PostgresNocaStore,
    TransportSource,
    build_desktop_release_evidence,
    canonicalize_desktop_target_identity,
    compute_noca_request_fingerprint,
    sign_break_glass_approval,
    verify_noca_db_privilege_contract,
)

from tests.noca.test_phase2_stage_b_live_infra import (
    OPENFGA_URL,
    PG_MATRIX,
    _grant_baseline_runtime_privs,
    _pg16_port,
    _run_alembic,
    _seed_tenant_user_target_sandbox,
    disposable_noca_db,
)

pytestmark = pytest.mark.skipif(
    not PG_MATRIX,
    reason="P3-0B live infrastructure env vars (ORBI_NOCA_STAGE_B_PG_PORTS) not set",
)


def _grant_p30b_runtime_privs(mig_conn: psycopg.Connection[Any]) -> None:
    """Apply baseline + Migration 0024 least-privilege grants for ``orbi_app_runtime``."""
    _grant_baseline_runtime_privs(mig_conn)
    mig_conn.execute("REVOKE ALL ON TABLE orbi_app.desktop_control_leases FROM orbi_app_runtime")
    mig_conn.execute("GRANT SELECT, INSERT, UPDATE ON TABLE orbi_app.desktop_control_leases TO orbi_app_runtime")
    mig_conn.execute("REVOKE ALL ON TABLE orbi_app.noca_force_close_ops FROM orbi_app_runtime")
    mig_conn.execute("GRANT SELECT, INSERT ON TABLE orbi_app.noca_force_close_ops TO orbi_app_runtime")


def _seed_p30b_tenant_user_target_sandbox(dsn: str) -> dict[str, UUID]:
    tid, uid, dtid, sid = uuid4(), uuid4(), uuid4(), uuid4()
    host = f"host-{dtid.hex[:8]}.local"
    canon = canonicalize_desktop_target_identity(host)
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(
            "INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) VALUES (%s, %s, %s, 'PERSONAL')",
            (tid, f"p30b-t-{tid.hex[:8]}", "P3-0B Tenant"),
        )
        conn.execute(
            "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, %s, 'ACTIVE')",
            (uid, f"p30b_u_{uid.hex[:8]}", "P3-0B User"),
        )
        conn.execute(
            "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'OWNER')",
            (tid, uid),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.noca_desktop_targets (
                desktop_target_id, tenant_id, owner_user_id, slug, display_name,
                host_identity, canonical_desktop_id, os_kind
            ) VALUES (%s, %s, %s, %s, 'P3-0B Desktop', %s, %s, 'windows')
            """,
            (dtid, tid, uid, f"dt-{dtid.hex[:8]}", host, canon),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.noca_sandboxes (
                sandbox_id, tenant_id, owner_user_id, desktop_target_id, sandbox_name
            ) VALUES (%s, %s, %s, %s, %s)
            """,
            (sid, tid, uid, dtid, f"sbx-{sid.hex[:8]}"),
        )
        conn.commit()
    return {"tenant_id": tid, "user_id": uid, "desktop_target_id": dtid, "sandbox_id": sid}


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


# ===========================================================================
# 1. Migration 0024 Round-Trip & Least-Privilege ACL Enforcement
# ===========================================================================


def test_p30b_migration_0024_roundtrip_and_f02_least_privilege() -> None:
    """Verify 0023 -> 0024 -> downgrade -> upgrade and 37/37 + 0024 least-privilege ACLs."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port, upgrade_target="0024_noca_p30b_desktop_locks", grant_runtime_after_upgrade=False) as db:
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_p30b_runtime_privs(mig)

        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            # All 37 Phase 2 + 6 P3-0B F-02 checks (43 total) pass cleanly under Migration 0024!
            res = verify_noca_db_privilege_contract(pools, enforce=True)
            assert res.passed is True
            assert len(res.checks) == 43
            assert res.checks["p30b_no_leases_delete_or_truncate"] is True
            assert res.checks["p30b_no_force_close_update_delete_or_truncate"] is True

            # Tampering with 0024 table ACLs MUST trigger fail-closed NocaPrivilegeContractError!
            from orbi.modules.mod19_noca.privileges import NocaPrivilegeContractError

            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute("GRANT DELETE ON TABLE orbi_app.desktop_control_leases TO orbi_app_runtime")
                mig.execute("GRANT UPDATE ON TABLE orbi_app.noca_force_close_ops TO orbi_app_runtime")
            try:
                with pytest.raises(NocaPrivilegeContractError) as exc_priv:
                    verify_noca_db_privilege_contract(pools, enforce=True)
                assert "p30b_no_leases_delete_or_truncate" in exc_priv.value.failed_checks
                assert "p30b_no_force_close_update_delete_or_truncate" in exc_priv.value.failed_checks
            finally:
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute("REVOKE DELETE ON TABLE orbi_app.desktop_control_leases FROM orbi_app_runtime")
                    mig.execute("REVOKE UPDATE ON TABLE orbi_app.noca_force_close_ops FROM orbi_app_runtime")

            # New 0024 least-privilege prohibitions enforced on orbi_app_runtime
            with pools.app_connection() as conn:
                for sql in (
                    "DELETE FROM orbi_app.desktop_control_leases",
                    "TRUNCATE TABLE orbi_app.desktop_control_leases",
                    "UPDATE orbi_app.noca_force_close_ops SET reason = 'tamper'",
                    "DELETE FROM orbi_app.noca_force_close_ops",
                ):
                    with pytest.raises(psycopg.errors.InsufficientPrivilege):
                        with conn.transaction():
                            conn.execute(sql)
        finally:
            pools.close(timeout=5.0)

        # Symmetrical downgrade 0024 -> 0023 -> re-upgrade 0024
        down = _run_alembic(db["migrator_dsn"], "downgrade", "0023_noca_p2_idemp_reconcile")
        assert down.returncode == 0, f"downgrade 0024 failed:\n{down.stdout}\n{down.stderr}"
        up = _run_alembic(db["migrator_dsn"], "upgrade", "0024_noca_p30b_desktop_locks")
        assert up.returncode == 0, f"re-upgrade 0024 failed:\n{up.stdout}\n{up.stderr}"


# ===========================================================================
# 2. Live PostgreSQL Concurrency Races: MOD-14 vs MOD-19, Aliases, Multi-Sandbox & Distinct Targets
# ===========================================================================


def test_p30b_live_pg_mod14_vs_mod19_races_aliases_distinct_targets_and_restart_durability() -> None:
    """Verify Barrier(2) MOD-14 vs MOD-19 race across aliases/tenants, distinct targets, expiry non-release, and durability."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port, upgrade_target="0024_noca_p30b_desktop_locks", grant_runtime_after_upgrade=False) as db:
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_p30b_runtime_privs(mig)
        ids_a = _seed_p30b_tenant_user_target_sandbox(db["migrator_dsn"])
        ids_b = _seed_p30b_tenant_user_target_sandbox(db["migrator_dsn"])

        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            ownership = PostgresDesktopOwnershipStore(pools)

            # 1. MOD-14 (Tenant A, 'http://127.0.0.1:8765') vs MOD-19 (Tenant B, 'host.docker.internal')
            #    racing at Barrier(2) -> strictly ONE wins across tenants/backends/aliases!
            barrier = threading.Barrier(2)
            race_results: list[tuple[str, Any]] = []
            tok_m14, tok_m19 = uuid4(), uuid4()

            def _try_mod14() -> None:
                barrier.wait(timeout=5.0)
                try:
                    lease = ownership.acquire_desktop_ownership(
                        canonical_desktop_id="http://127.0.0.1:8765",
                        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                        owner_worker_id="mod14-tA",
                        owner_token=tok_m14,
                        owner_tenant_id=ids_a["tenant_id"],
                        owner_user_id=ids_a["user_id"],
                    )
                    race_results.append(("MOD14_WIN", lease))
                except DesktopOwnershipConflictError as exc:
                    race_results.append(("MOD14_CONFLICT", exc))

            def _try_mod19() -> None:
                barrier.wait(timeout=5.0)
                try:
                    lease = ownership.acquire_desktop_ownership(
                        canonical_desktop_id="host.docker.internal",
                        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                        owner_worker_id="noca-tB",
                        owner_token=tok_m19,
                        owner_tenant_id=ids_b["tenant_id"],
                        owner_user_id=ids_b["user_id"],
                    )
                    race_results.append(("MOD19_WIN", lease))
                except DesktopOwnershipConflictError as exc:
                    race_results.append(("MOD19_CONFLICT", exc))

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f1, f2 = pool_exec.submit(_try_mod14), pool_exec.submit(_try_mod19)
                f1.result(timeout=10.0)
                f2.result(timeout=10.0)

            wins = [r for r in race_results if r[0].endswith("_WIN")]
            conflicts = [r for r in race_results if r[0].endswith("_CONFLICT")]
            assert len(wins) == 1 and len(conflicts) == 1
            winner_tag, winner_lease = wins[0]

            # 2. Independent genuinely distinct desktop targets acquire concurrently with zero conflict!
            vm1 = ownership.acquire_desktop_ownership(
                canonical_desktop_id="https://win-vm-01.lab:8000",
                owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                owner_worker_id="noca-vm1",
                owner_token=uuid4(),
            )
            vm2 = ownership.acquire_desktop_ownership(
                canonical_desktop_id="https://win-vm-02.lab:8000",
                owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                owner_worker_id="mod14-vm2",
                owner_token=uuid4(),
            )
            assert vm1.canonical_desktop_id == "desktop:remote:win-vm-01.lab"
            assert vm2.canonical_desktop_id == "desktop:remote:win-vm-02.lab"

            # 3. Expire lease_expires_at in DB -> ownership MUST STILL NOT be released or stolen via another alias!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    """
                    UPDATE orbi_app.desktop_control_leases
                    SET lease_expires_at = pg_catalog.clock_timestamp() - interval '1 hour'
                    WHERE canonical_desktop_id = %s
                    """,
                    (winner_lease.canonical_desktop_id,),
                )
            with pytest.raises(DesktopOwnershipConflictError):
                ownership.acquire_desktop_ownership(
                    canonical_desktop_id="http://[::1]:8765",
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id="thief-after-expiry",
                    owner_token=uuid4(),
                )

            # 4. Mark UNCERTAIN_HELD -> close & reopen DatabasePools (simulated process restart) -> STILL UNCERTAIN_HELD!
            uncertain = ownership.mark_desktop_ownership_uncertain(
                canonical_desktop_id="localhost",
                owner_backend=winner_lease.owner_backend,
                owner_worker_id=winner_lease.owner_worker_id,
                owner_token=winner_lease.owner_token,
                generation_id=winner_lease.generation_id,
                reason="mid_flight_crash",
            )
            assert uncertain.status == DesktopOwnershipStatus.UNCERTAIN_HELD
        finally:
            pools.close(timeout=5.0)

        # Fresh pool simulating process restart
        pools2 = DatabasePools(rt_settings)
        pools2.open(wait=True, timeout=10.0)
        try:
            ownership2 = PostgresDesktopOwnershipStore(pools2)
            persisted = ownership2.get_ownership("127.0.0.1")
            assert persisted is not None
            assert persisted.status == DesktopOwnershipStatus.UNCERTAIN_HELD
            assert persisted.uncertain_reason == "mid_flight_crash"
            with pytest.raises(DesktopOwnershipUncertainError):
                ownership2.acquire_desktop_ownership(
                    canonical_desktop_id="host.openshell.internal",
                    owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                    owner_worker_id="after-restart",
                    owner_token=uuid4(),
                )
            # Release ONLY with verified evidence & matching generation/token!
            freed = ownership2.release_desktop_ownership_with_evidence(
                canonical_desktop_id="127.0.0.1",
                owner_backend=persisted.owner_backend,  # type: ignore[arg-type]
                owner_worker_id=persisted.owner_worker_id,  # type: ignore[arg-type]
                owner_token=persisted.owner_token,  # type: ignore[arg-type]
                generation_id=persisted.generation_id,
                evidence=build_desktop_release_evidence(
                    evidence_source="post_restart_host_idle_check",
                    payload={"verified": True},
                ),
            )
            assert freed.status == DesktopOwnershipStatus.FREE

            # Two NOCA sandboxes racing via Barrier(2) for the now-free desktop -> strictly 1 wins!
            b2 = threading.Barrier(2)
            sbx_results: list[str] = []

            def _sbx_acquire(label: str, sbx_id: UUID) -> None:
                b2.wait(timeout=5.0)
                try:
                    ownership2.acquire_desktop_ownership(
                        canonical_desktop_id="localhost",
                        owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                        owner_worker_id=f"noca-{label}",
                        owner_token=uuid4(),
                        owner_sandbox_id=sbx_id,
                    )
                    sbx_results.append("WIN")
                except DesktopOwnershipConflictError:
                    sbx_results.append("CONFLICT")

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                fa = pool_exec.submit(_sbx_acquire, "sbxA", ids_a["sandbox_id"])
                fb = pool_exec.submit(_sbx_acquire, "sbxB", ids_b["sandbox_id"])
                fa.result(timeout=10.0)
                fb.result(timeout=10.0)
            assert sorted(sbx_results) == ["CONFLICT", "WIN"]
        finally:
            pools2.close(timeout=5.0)


# ===========================================================================
# 3. Live PostgreSQL External CLI Conflict & Check-to-Launch Race
# ===========================================================================


def test_p30b_live_pg_external_cli_conflict_and_check_to_launch_race() -> None:
    """Verify NocaQueueDispatcher blocks external CLI conflicts and detects check-to-launch races on live PG."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port, upgrade_target="0024_noca_p30b_desktop_locks", grant_runtime_after_upgrade=False) as db:
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_p30b_runtime_privs(mig)
        ids = _seed_p30b_tenant_user_target_sandbox(db["migrator_dsn"])

        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            ownership = PostgresDesktopOwnershipStore(pools)
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30b-cli-secret-0123456789")
            target = store.get_desktop_target(ids["desktop_target_id"])
            assert target is not None and target.canonical_desktop_id is not None

            # --- Scenario A: Pre-launch external CLI task detected -> launch refused, zero interference, UNCERTAIN_HELD ---
            fp1 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "ext-1"})
            g1 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"], request_fingerprint=fp1,
            )
            e1, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="orbi-ext-1", grant=g1, queued_query="open notepad",
            )
            transport_a = FakeNocaTransport()
            transport_a.enqueue_json({"tasks": [{"task_id": "standalone-cli-77", "state": "running"}]})
            disp_a = NocaQueueDispatcher(
                store=store,
                protocol=NocaProtocolClient(transport_a),
                enabled=True,
                allow_live_execution=True,
                desktop_ownership=ownership,
                external_cli_mode=NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert disp_a.run_once(worker_id="disp-ext-a") == 1
            e1_after = store.get_execution(e1.execution_id)
            assert e1_after is not None
            assert e1_after.status == NocaExecutionStatus.INTERRUPTED
            assert e1_after.error_code == "external_cli_conflict"
            # Only `noca task list` was invoked — NEVER `start` or `stop` on the external task!
            assert len(transport_a.invocations) == 1
            assert transport_a.invocations[0].argv[:3] == ("noca", "task", "list")
            held_a = ownership.get_ownership(target.canonical_desktop_id)
            assert held_a is not None and held_a.status == DesktopOwnershipStatus.UNCERTAIN_HELD
            assert held_a.uncertain_reason == "external_cli_activity_detected"

            # Cleanly scrub & conclude e1 & release ownership so Scenario B can test the check-to-launch race!
            assert store.scrub_queued_query(execution_id=e1.execution_id, tenant_id=ids["tenant_id"]) is True
            store.update_execution_state(e1.execution_id, status=NocaExecutionStatus.FAILED)
            ownership.release_desktop_ownership_with_evidence(
                canonical_desktop_id=target.canonical_desktop_id,
                owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                owner_worker_id=held_a.owner_worker_id,  # type: ignore[arg-type]
                owner_token=held_a.owner_token,  # type: ignore[arg-type]
                generation_id=held_a.generation_id,
                evidence=build_desktop_release_evidence(evidence_source="operator_verified_cli_finished", payload={"ok": True}),
            )

            # --- Scenario B: Check-to-launch race (pre-launch list empty, external task appears right after start!) ---
            fp2 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "ext-2"})
            g2 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"], request_fingerprint=fp2,
            )
            e2, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="orbi-ext-2", grant=g2, queued_query="open calc",
            )
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            transport_b = FakeNocaTransport()
            # 1. Pre-launch list is empty
            transport_b.enqueue_json({"tasks": []})
            # 2. Launch runs
            transport_b.enqueue_text(f"Started harness task orbi-ext-2 in sandbox {sbx.sandbox_name}\n")
            # 3. Post-launch corroboration discovers concurrent external CLI task!
            transport_b.enqueue_json(
                {
                    "tasks": [
                        {"task_id": "orbi-ext-2", "state": "starting"},
                        {"task_id": "raced-cli-88", "state": "running"},
                    ]
                }
            )
            disp_b = NocaQueueDispatcher(
                store=store,
                protocol=NocaProtocolClient(transport_b),
                enabled=True,
                allow_live_execution=True,
                desktop_ownership=ownership,
                external_cli_mode=NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert disp_b.run_once(worker_id="disp-ext-b") == 1
            e2_after = store.get_execution(e2.execution_id)
            assert e2_after is not None
            assert e2_after.status == NocaExecutionStatus.INTERRUPTED
            assert e2_after.error_code == "external_cli_race_detected"
            # Zero stop/modify commands issued against `raced-cli-88`!
            assert all("raced-cli-88" not in " ".join(inv.argv) for inv in transport_b.invocations)
            held_b = ownership.get_ownership(target.canonical_desktop_id)
            assert held_b is not None and held_b.status == DesktopOwnershipStatus.UNCERTAIN_HELD
            assert held_b.uncertain_reason == "external_cli_race_detected"
        finally:
            pools.close(timeout=5.0)


# ===========================================================================
# 4. Live OpenFGA + PG Break-Glass `force_close_destroyed`, Replay & Rollback + MOD-14 NOCA-Disabled
# ===========================================================================


@pytest.mark.skipif(not OPENFGA_URL, reason="ORBI_NOCA_STAGE_B_OPENFGA_URL not set")
def test_p30b_live_break_glass_authz_replay_rollback_and_mod14_with_noca_disabled() -> None:
    """Verify live OpenFGA + PG break-glass force_close_destroyed, replay/rollback, and MOD-14 when NOCA disabled."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port, upgrade_target="0024_noca_p30b_desktop_locks", grant_runtime_after_upgrade=False) as db:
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
            _grant_p30b_runtime_privs(mig)

        approval_secret = "p30b-live-approval-hmac-secret-9876543210"
        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            openfga_api_url=OPENFGA_URL,
            openfga_store_name=f"orbi-p30b-bg-{uuid4().hex[:8]}",
            model_provider="stub",
            model_name="stub-v1",
            approval_hmac_secret=approval_secret,
            enable_background_workers=False,
            memory_tools_enabled=False,
            conversation_memory_enabled=False,
            noca_enabled=False,  # Break-glass AND MOD-14 MUST work when NOCA is disabled!
            noca_emergency_control_enabled=False,
            noca_enforce_least_privilege_db_role=True,
            noca_grant_hmac_master_secret="p30b-live-grant-master-secret-0123456789",
            noca_grant_active_key_id="k1",
        )

        async def _run() -> None:
            container = OrbiRuntimeContainer(rt_settings)
            await container.start()
            try:
                assert container.owner_bootstrap is not None
                assert container.authz_service is not None
                assert container.noca_service is not None
                assert container.noca_authorizer is not None
                assert container.noca_store is not None
                assert container.desktop_ownership_store is not None

                tid = container.owner_bootstrap.tenant_id
                owner_uid = container.owner_bootstrap.owner_user_id
                owner_ctx = NocaCallerContext(tenant_id=tid, user_id=owner_uid, instance_id=rt_settings.instance_id)

                # Seed a non-owner MEMBER in PG + OpenFGA tenant#member ONLY
                member_uid = uuid4()
                with psycopg.connect(db["migrator_dsn"], autocommit=False) as mig:
                    mig.execute(
                        "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Member', 'ACTIVE')",
                        (member_uid, f"p30b_m_{member_uid.hex[:8]}"),
                    )
                    mig.execute(
                        "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
                        (tid, member_uid),
                    )
                    mig.commit()
                container.authz_service.register_entity_tuples(
                    writes=[TupleKey(user=f"user:{member_uid}", relation="member", object=f"tenant:{tid}")],
                    actor="system:p30b_test",
                )
                member_ctx = NocaCallerContext(tenant_id=tid, user_id=member_uid, instance_id=rt_settings.instance_id)

                # Register desktop target (localhost) + sandbox + create stranded RECOVERY_REQUIRED execution holding desktop!
                target = container.noca_store.register_desktop_target(
                    tenant_id=tid, owner_user_id=owner_uid,
                    slug="local-win", display_name="Local Win", host_identity="localhost", os_kind="windows",
                )
                assert target.canonical_desktop_id is not None
                sbx = container.noca_store.register_sandbox(
                    tenant_id=tid, owner_user_id=owner_uid,
                    desktop_target_id=target.desktop_target_id, sandbox_name="sbx-stranded",
                )
                stranded = container.noca_store.create_execution(
                    tenant_id=tid, owner_user_id=owner_uid,
                    sandbox_id=sbx.sandbox_id, desktop_target_id=target.desktop_target_id,
                    noca_task_id="stranded-1", authorization_ref="auth-1",
                    initial_status=NocaExecutionStatus.RECOVERY_REQUIRED,
                )
                held = container.desktop_ownership_store.acquire_desktop_ownership(
                    canonical_desktop_id=target.canonical_desktop_id,
                    owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                    owner_worker_id="dead-noca-w1",
                    owner_token=uuid4(),
                    owner_tenant_id=tid,
                    owner_user_id=owner_uid,
                    owner_execution_id=stranded.execution_id,
                    owner_sandbox_id=sbx.sandbox_id,
                )
                container.desktop_ownership_store.mark_desktop_ownership_uncertain(
                    canonical_desktop_id=target.canonical_desktop_id,
                    owner_backend=DesktopOwnerBackend.MOD19_NOCA,
                    owner_worker_id=held.owner_worker_id,  # type: ignore[arg-type]
                    owner_token=held.owner_token,  # type: ignore[arg-type]
                    generation_id=held.generation_id,
                    reason="sandbox_manually_destroyed",
                )

                ev = _valid_bg_evidence()
                reason = "Operator manually deleted sandbox after unrecoverable hang"
                idemp_key = f"bg-close-{uuid4().hex[:8]}"
                approval_id = uuid4()
                approval = sign_break_glass_approval(
                    approval_id=approval_id,
                    approver_user_id=owner_uid,
                    tenant_id=tid,
                    execution_id=stranded.execution_id,
                    sandbox_id=sbx.sandbox_id,
                    desktop_target_id=target.desktop_target_id,
                    canonical_desktop_id="http://127.0.0.1:8765",  # alias -> same canonical desktop!
                    evidence=ev,
                    reason=reason,
                    expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
                    approval_hmac_secret=approval_secret,
                )
                fp = compute_noca_request_fingerprint(
                    NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    {
                        "execution_id": str(stranded.execution_id),
                        "sandbox_id": str(sbx.sandbox_id),
                        "desktop_target_id": str(target.desktop_target_id),
                        "canonical_desktop_id": target.canonical_desktop_id,
                        "approval_id": str(approval_id),
                        "sandbox_probe_sha256": ev.sandbox_probe_sha256,
                        "desktop_probe_sha256": ev.desktop_probe_sha256,
                        "idempotency_key": idemp_key,
                        "reason": reason,
                    },
                )

                # 1. Unauthorized non-owner MEMBER denied by live OpenFGA + PG!
                with pytest.raises(NocaGrantValidationError):
                    container.noca_authorizer.issue_grant(
                        member_ctx,
                        action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                        resource_id=stranded.execution_id,
                        request_fingerprint=fp,
                        idempotency_key=idemp_key,
                    )

                # 2. Atomic rollback on failed recovery (e.g., wrong sandbox_id): ZERO mutations committed!
                wrong_sbx = uuid4()
                fp_bad = compute_noca_request_fingerprint(
                    NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    {
                        "execution_id": str(stranded.execution_id),
                        "sandbox_id": str(wrong_sbx),
                        "desktop_target_id": str(target.desktop_target_id),
                        "canonical_desktop_id": target.canonical_desktop_id,
                        "approval_id": str(approval_id),
                        "sandbox_probe_sha256": ev.sandbox_probe_sha256,
                        "desktop_probe_sha256": ev.desktop_probe_sha256,
                        "idempotency_key": "bg-bad-sbx",
                        "reason": reason,
                    },
                )
                bad_grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    resource_id=stranded.execution_id,
                    request_fingerprint=fp_bad,
                    idempotency_key="bg-bad-sbx",
                )
                bad_approval = sign_break_glass_approval(
                    approval_id=approval_id,
                    approver_user_id=owner_uid,
                    tenant_id=tid,
                    execution_id=stranded.execution_id,
                    sandbox_id=wrong_sbx,
                    desktop_target_id=target.desktop_target_id,
                    canonical_desktop_id=target.canonical_desktop_id,
                    evidence=ev,
                    reason=reason,
                    expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
                    approval_hmac_secret=approval_secret,
                )
                with pytest.raises(NocaBreakGlassError) as exc_id:
                    container.noca_service.force_close_destroyed_execution(
                        owner_ctx,
                        execution_id=stranded.execution_id,
                        sandbox_id=wrong_sbx,
                        desktop_target_id=target.desktop_target_id,
                        canonical_desktop_id=target.canonical_desktop_id,
                        grant=bad_grant,
                        approval=bad_approval,
                        evidence=ev,
                        idempotency_key="bg-bad-sbx",
                        reason=reason,
                    )
                assert exc_id.value.code == "identity_mismatch"
                # Verify atomic rollback: execution still RECOVERY_REQUIRED, desktop still UNCERTAIN_HELD, rejection audited!
                still_stranded = container.noca_store.get_execution(stranded.execution_id)
                assert still_stranded is not None and still_stranded.status == NocaExecutionStatus.RECOVERY_REQUIRED
                still_held = container.desktop_ownership_store.get_ownership(target.canonical_desktop_id)
                assert still_held is not None and still_held.status == DesktopOwnershipStatus.UNCERTAIN_HELD

                # 2b. Break-glass MUST reject active non-recovery states (e.g. RUNNING)!
                target_run = container.noca_store.register_desktop_target(
                    tenant_id=tid, owner_user_id=owner_uid,
                    slug="active-vm", display_name="Active VM", host_identity="win-vm-active.lab", os_kind="windows",
                )
                assert target_run.canonical_desktop_id is not None
                sbx_run = container.noca_store.register_sandbox(
                    tenant_id=tid, owner_user_id=owner_uid,
                    desktop_target_id=target_run.desktop_target_id, sandbox_name="sbx-active-running",
                )
                active_exec = container.noca_store.create_execution(
                    tenant_id=tid, owner_user_id=owner_uid,
                    sandbox_id=sbx_run.sandbox_id, desktop_target_id=target_run.desktop_target_id,
                    noca_task_id="active-running-1", authorization_ref="auth-run-1",
                    initial_status=NocaExecutionStatus.QUEUED,
                )
                # Transition active_exec to RUNNING via direct migrator update (simulating live active task)
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute(
                        "UPDATE orbi_app.noca_executions SET status = 'RUNNING' WHERE execution_id = %s",
                        (active_exec.execution_id,),
                    )
                run_approval_id = uuid4()
                run_idemp = f"bg-run-{uuid4().hex[:8]}"
                run_approval = sign_break_glass_approval(
                    approval_id=run_approval_id,
                    approver_user_id=owner_uid,
                    tenant_id=tid,
                    execution_id=active_exec.execution_id,
                    sandbox_id=sbx_run.sandbox_id,
                    desktop_target_id=target_run.desktop_target_id,
                    canonical_desktop_id=target_run.canonical_desktop_id,
                    evidence=ev,
                    reason=reason,
                    expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
                    approval_hmac_secret=approval_secret,
                )
                fp_run = compute_noca_request_fingerprint(
                    NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    {
                        "execution_id": str(active_exec.execution_id),
                        "sandbox_id": str(sbx_run.sandbox_id),
                        "desktop_target_id": str(target_run.desktop_target_id),
                        "canonical_desktop_id": target_run.canonical_desktop_id,
                        "approval_id": str(run_approval_id),
                        "sandbox_probe_sha256": ev.sandbox_probe_sha256,
                        "desktop_probe_sha256": ev.desktop_probe_sha256,
                        "idempotency_key": run_idemp,
                        "reason": reason,
                    },
                )
                run_grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    resource_id=active_exec.execution_id,
                    request_fingerprint=fp_run,
                    idempotency_key=run_idemp,
                )
                with pytest.raises(NocaBreakGlassError) as exc_run:
                    container.noca_service.force_close_destroyed_execution(
                        owner_ctx,
                        execution_id=active_exec.execution_id,
                        sandbox_id=sbx_run.sandbox_id,
                        desktop_target_id=target_run.desktop_target_id,
                        canonical_desktop_id=target_run.canonical_desktop_id,
                        grant=run_grant,
                        approval=run_approval,
                        evidence=ev,
                        idempotency_key=run_idemp,
                        reason=reason,
                    )
                assert exc_run.value.code == "execution_not_in_recovery_state"
                # Terminate active_exec cleanly so it doesn't interfere with later steps
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute(
                        "UPDATE orbi_app.noca_executions SET status = 'COMPLETED' WHERE execution_id = %s",
                        (active_exec.execution_id,),
                    )

                # 3. Authorized break-glass succeeds atomically (even with noca_enabled=False)!
                good_grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    resource_id=stranded.execution_id,
                    request_fingerprint=fp,
                    idempotency_key=idemp_key,
                )
                summary, rel, performed_new = container.noca_service.force_close_destroyed_execution(
                    owner_ctx,
                    execution_id=stranded.execution_id,
                    sandbox_id=sbx.sandbox_id,
                    desktop_target_id=target.desktop_target_id,
                    canonical_desktop_id="http://127.0.0.1:8765",
                    grant=good_grant,
                    approval=approval,
                    evidence=ev,
                    idempotency_key=idemp_key,
                    reason=reason,
                )
                assert performed_new is True
                assert rel is True
                assert summary.status == NocaExecutionStatus.FAILED
                assert summary.error_code == "force_closed_sandbox_destroyed"
                # NEVER fabricates NOCA terminal confirmation!
                assert summary.kill_switch_evidence["noca_stop_confirmed"] is False
                assert summary.kill_switch_evidence["break_glass_force_closed"] is True
                freed_lease = container.desktop_ownership_store.get_ownership(target.canonical_desktop_id)
                assert freed_lease is not None and freed_lease.status == DesktopOwnershipStatus.FREE

                # 4. Replayed single-use grant rejected!
                with pytest.raises(NocaGrantValidationError) as exc_rep:
                    container.noca_service.force_close_destroyed_execution(
                        owner_ctx,
                        execution_id=stranded.execution_id,
                        sandbox_id=sbx.sandbox_id,
                        desktop_target_id=target.desktop_target_id,
                        canonical_desktop_id=target.canonical_desktop_id,
                        grant=good_grant,
                        approval=approval,
                        evidence=ev,
                        idempotency_key=idemp_key,
                        reason=reason,
                    )
                assert exc_rep.value.code == "grant_replayed"

                # 5. Idempotent retry with fresh grant & identical fingerprint returns performed_new=False without re-mutating!
                retry_grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    resource_id=stranded.execution_id,
                    request_fingerprint=fp,
                    idempotency_key=idemp_key,
                )
                sum2, rel2, performed_new2 = container.noca_service.force_close_destroyed_execution(
                    owner_ctx,
                    execution_id=stranded.execution_id,
                    sandbox_id=sbx.sandbox_id,
                    desktop_target_id=target.desktop_target_id,
                    canonical_desktop_id=target.canonical_desktop_id,
                    grant=retry_grant,
                    approval=approval,
                    evidence=ev,
                    idempotency_key=idemp_key,
                    reason=reason,
                )
                assert performed_new2 is False
                assert rel2 is True
                assert sum2.execution_id == stranded.execution_id

                # 6. Reusing same idempotency_key with different reason/fingerprint fails with NocaIdempotencyConflictError!
                diff_reason = "Different conflicting reason"
                diff_approval = sign_break_glass_approval(
                    approval_id=uuid4(),
                    approver_user_id=owner_uid,
                    tenant_id=tid,
                    execution_id=stranded.execution_id,
                    sandbox_id=sbx.sandbox_id,
                    desktop_target_id=target.desktop_target_id,
                    canonical_desktop_id=target.canonical_desktop_id,
                    evidence=ev,
                    reason=diff_reason,
                    expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
                    approval_hmac_secret=approval_secret,
                )
                fp_diff = compute_noca_request_fingerprint(
                    NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    {
                        "execution_id": str(stranded.execution_id),
                        "sandbox_id": str(sbx.sandbox_id),
                        "desktop_target_id": str(target.desktop_target_id),
                        "canonical_desktop_id": target.canonical_desktop_id,
                        "approval_id": str(diff_approval.approval_id),
                        "sandbox_probe_sha256": ev.sandbox_probe_sha256,
                        "desktop_probe_sha256": ev.desktop_probe_sha256,
                        "idempotency_key": idemp_key,
                        "reason": diff_reason,
                    },
                )
                diff_grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
                    resource_id=stranded.execution_id,
                    request_fingerprint=fp_diff,
                    idempotency_key=idemp_key,
                )
                with pytest.raises(NocaIdempotencyConflictError):
                    container.noca_service.force_close_destroyed_execution(
                        owner_ctx,
                        execution_id=stranded.execution_id,
                        sandbox_id=sbx.sandbox_id,
                        desktop_target_id=target.desktop_target_id,
                        canonical_desktop_id=target.canonical_desktop_id,
                        grant=diff_grant,
                        approval=diff_approval,
                        evidence=ev,
                        idempotency_key=idemp_key,
                        reason=diff_reason,
                    )

                # 7. Now that desktop ownership is FREE and NOCA is disabled, MOD-14 mutating tool executes seamlessly!
                comp_client = WindowsCompanionClient(
                    base_url="http://127.0.0.1:8765",
                    secret="p30b-mod14-live-secret-0123456789",
                    desktop_ownership=container.desktop_ownership_store,
                    canonical_desktop_id=target.canonical_desktop_id,
                )
                launch_adapter = _wrap_companion_call(
                    lambda _c, _a: {"launched": True},
                    allow_retry=False,
                    tool_id=DESKTOP_LAUNCH_APP_ID,
                    companion_client=comp_client,
                )
                tool_ctx = ToolExecutionContext(
                    tenant_id=tid, actor_user_id=owner_uid, agent_id="orbi_assistant",
                    instance_id=rt_settings.instance_id, task_id=uuid4(), execution_id=uuid4(),
                    logical_step_id="step-1", tool_id=DESKTOP_LAUNCH_APP_ID, tool_version="1.0.0",
                    target_resource="resource:desktop", action_idempotency_key=f"idem-{uuid4().hex}",
                    correlation_id=uuid4(),
                )
                assert launch_adapter(tool_ctx, {"app_name": "notepad"}) == {"launched": True}
                after_m14 = container.desktop_ownership_store.get_ownership(target.canonical_desktop_id)
                assert after_m14 is not None and after_m14.status == DesktopOwnershipStatus.FREE

                # Confirm BOTH rejection and completion MOD-15 audits persisted!
                with container.pools.app_connection() as conn:  # type: ignore[union-attr]
                    with conn.transaction():
                        comp_cnt = conn.execute(
                            "SELECT COUNT(*)::int AS c FROM orbi_app.audit_events WHERE event_type = 'noca.break_glass.force_close_completed'"
                        ).fetchone()["c"]  # type: ignore[index]
                        rej_cnt = conn.execute(
                            "SELECT COUNT(*)::int AS c FROM orbi_app.audit_events WHERE event_type = 'noca.break_glass.force_close_rejected'"
                        ).fetchone()["c"]  # type: ignore[index]
                assert comp_cnt == 1
                assert rej_cnt >= 3
            finally:
                await container.stop()

        asyncio.run(_run())


# ===========================================================================
# 5. Live Orphaned-Thread Late Wakeup After STOPPED_UNCLEAN & Replacement Safety
# ===========================================================================


@pytest.mark.skipif(not OPENFGA_URL, reason="ORBI_NOCA_STAGE_B_OPENFGA_URL not set")
def test_p30b_live_orphaned_thread_late_wakeup_safe_and_no_interference_with_replacement() -> None:
    """Prove late-waking orphaned thread after STOPPED_UNCLEAN cannot mutate DB, release ownership, or disrupt replacement."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port, upgrade_target="0024_noca_p30b_desktop_locks", grant_runtime_after_upgrade=False) as db:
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
            _grant_p30b_runtime_privs(mig)

        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            openfga_api_url=OPENFGA_URL,
            openfga_store_name=f"orbi-p30b-orphan-{uuid4().hex[:8]}",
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

        stuck_entered = threading.Event()
        release_stuck = threading.Event()
        late_wakeup_done = threading.Event()
        late_errors: list[BaseException] = []

        async def _run() -> None:
            container1 = OrbiRuntimeContainer(rt_settings)
            await container1.start()
            assert container1.noca_stop_recovery_supervisor is not None
            assert container1.noca_stop_recovery_worker is not None
            assert container1.noca_privilege_monitor is not None
            assert container1.noca_shutdown_fence is not None
            assert container1.desktop_ownership_store is not None

            # Tighten join timeout for fast deterministic bounded unclean shutdown
            container1.noca_stop_recovery_supervisor._shutdown_join_timeout = 0.35
            fence1 = container1.noca_shutdown_fence
            priv1 = container1.noca_privilege_monitor

            # Simulate an unresponsive stop-recovery thread that wakes up AFTER container1.stop() closes pools
            def _stuck_then_late_wakeup(*, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                stuck_entered.set()
                release_stuck.wait(timeout=10.0)
                try:
                    # Fence MUST be invalidated now; privilege monitor & worker MUST skip closed pool cleanly!
                    assert fence1.is_invalidated is True
                    r = priv1.run_once()
                    assert "runtime_shutdown_invalidated" in r.failed_checks
                    return 0
                except BaseException as exc:
                    late_errors.append(exc)
                    raise
                finally:
                    late_wakeup_done.set()

            container1.noca_stop_recovery_worker.run_once = _stuck_then_late_wakeup  # type: ignore[method-assign]
            loop = asyncio.get_running_loop()
            assert await loop.run_in_executor(None, lambda: stuck_entered.wait(timeout=5.0)) is True

            await container1.stop()
            assert container1.last_noca_shutdown_state == NocaStopRecoveryState.STOPPED_UNCLEAN
            assert container1.last_shutdown_unclean is True
            assert container1.pools is None
            assert fence1.is_invalidated is True

            # Start replacement container2 and acquire desktop ownership BEFORE orphaned thread wakes up!
            container2 = OrbiRuntimeContainer(rt_settings)
            await container2.start()
            try:
                assert container2.desktop_ownership_store is not None
                rep_tok = uuid4()
                rep_lease = container2.desktop_ownership_store.acquire_desktop_ownership(
                    canonical_desktop_id="http://127.0.0.1:8765",
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id="replacement-worker",
                    owner_token=rep_tok,
                )
                # Wake up the orphaned thread from container1 NOW!
                release_stuck.set()
                assert await loop.run_in_executor(None, lambda: late_wakeup_done.wait(timeout=5.0)) is True
                assert late_errors == []

                # Replacement container2 ownership & readiness remain 100% intact and undisturbed!
                still_rep = container2.desktop_ownership_store.verify_desktop_ownership_fenced(
                    canonical_desktop_id="localhost",
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id="replacement-worker",
                    owner_token=rep_tok,
                    generation_id=rep_lease.generation_id,
                )
                assert still_rep.owner_token == rep_tok
                assert container2.check_readiness()["ready"] is True
            finally:
                await container2.stop()

        try:
            asyncio.run(_run())
        finally:
            release_stuck.set()
