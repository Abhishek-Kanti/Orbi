"""Stage B Live Infrastructure Verification Suite for Orbi x NVIDIA NOCA Phase 2 (v7.2).

Opt-in live infrastructure suite controlled by environment variables:
- ``ORBI_NOCA_STAGE_B_PG_PORTS``: e.g. ``14:55414,15:55415,16:55416,17:55417``
- ``ORBI_NOCA_STAGE_B_OPENFGA_URL``: e.g. ``http://127.0.0.1:58080``
- ``ORBI_NOCA_STAGE_B_PG_PASSWORD``: superuser password for disposable test containers

All tests execute EXCLUSIVELY against ephemeral databases named ``orbi_noca_p2_test_<uuid8>``,
dropped cleanly in ``finally:``. Zero existing Orbi dev/prod databases are ever touched,
``docker-compose.yml`` is unmodified, and live NOCA execution remains hard-disabled.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any, Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
import psycopg
from psycopg.rows import dict_row
import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod04_runtime import OrbiPostgresCheckpointer
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    LaunchProvenance,
    NocaAuthorizer,
    NocaCallerContext,
    NocaCancelledError,
    NocaDesktopTargetBusyError,
    NocaExecutionStatus,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaGrantValidationError,
    NocaIdempotencyConflictError,
    NocaPrivilegeContractError,
    NocaPrivilegeDriftMonitor,
    NocaProtocolClient,
    NocaSandboxBusyError,
    NocaStaleLeaseError,
    NocaStopRecoveryState,
    NocaTaskState,
    ObservationKind,
    PostgresNocaIdentityLookup,
    PostgresNocaStore,
    SubprocessNocaTransport,
    TransportSource,
    VerifiedNocaObservation,
    WorkerMode,
    compute_noca_request_fingerprint,
    verify_noca_db_privilege_contract,
)
from orbi.modules.mod19_noca.privileges import PRIVILEGE_AUDIT_SQL, REQUIRED_PRIVILEGE_AUDIT_KEYS

REPO_ROOT = Path(__file__).resolve().parents[2]


def _parse_pg_matrix() -> list[tuple[int, int]]:
    raw = os.environ.get("ORBI_NOCA_STAGE_B_PG_PORTS", "").strip()
    if not raw:
        return []
    entries: list[tuple[int, int]] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        ver_s, port_s = part.split(":", 1)
        entries.append((int(ver_s.strip()), int(port_s.strip())))
    return entries


PG_MATRIX = _parse_pg_matrix()
PG_PASSWORD = os.environ.get("ORBI_NOCA_STAGE_B_PG_PASSWORD", "sb_pg_pass")
OPENFGA_URL = os.environ.get("ORBI_NOCA_STAGE_B_OPENFGA_URL", "").strip()

pytestmark = pytest.mark.skipif(
    not PG_MATRIX,
    reason="Stage B live infrastructure env vars (ORBI_NOCA_STAGE_B_PG_PORTS) not set",
)


def _pg16_port() -> int:
    for ver, port in PG_MATRIX:
        if ver == 16:
            return port
    return PG_MATRIX[0][1]


def _admin_dsn(port: int, dbname: str = "postgres") -> str:
    return f"postgresql://postgres:{PG_PASSWORD}@127.0.0.1:{port}/{dbname}"


def _role_dsn(port: int, role: str, password: str, dbname: str) -> str:
    return f"postgresql://{role}:{password}@127.0.0.1:{port}/{dbname}"


def _run_alembic(dsn: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["ORBI_DATABASE_URL"] = dsn
    env["ORBI_MODEL_PROVIDER"] = "stub"
    env["ORBI_MODEL_NAME"] = "stub-v1"
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _grant_baseline_runtime_privs(admin_conn: psycopg.Connection[Any]) -> None:
    """Grant non-NOCA baseline DML to orbi_app_runtime without granting schema CREATE or obs UPDATE."""
    admin_conn.execute("GRANT USAGE ON SCHEMA orbi_app TO orbi_app_runtime")
    admin_conn.execute("GRANT USAGE ON SCHEMA orbi_memory TO orbi_app_runtime")
    admin_conn.execute("GRANT USAGE ON SCHEMA langgraph_checkpoints TO orbi_app_runtime")
    admin_conn.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA orbi_app TO orbi_app_runtime"
    )
    admin_conn.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA orbi_memory TO orbi_app_runtime"
    )
    admin_conn.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA langgraph_checkpoints TO orbi_app_runtime"
    )
    # Re-apply exact F-02 NOCA table restrictions (never UPDATE/DELETE/TRUNCATE on obs; never TRUNCATE on exec/grants)
    admin_conn.execute("REVOKE CREATE ON SCHEMA orbi_app FROM orbi_app_runtime")
    admin_conn.execute("REVOKE ALL ON TABLE orbi_app.noca_observations FROM orbi_app_runtime")
    admin_conn.execute("GRANT SELECT, INSERT ON TABLE orbi_app.noca_observations TO orbi_app_runtime")
    admin_conn.execute("REVOKE ALL ON TABLE orbi_app.noca_consumed_grants FROM orbi_app_runtime")
    admin_conn.execute(
        "GRANT SELECT, INSERT, DELETE ON TABLE orbi_app.noca_consumed_grants TO orbi_app_runtime"
    )
    admin_conn.execute("REVOKE TRUNCATE ON TABLE orbi_app.noca_executions FROM orbi_app_runtime")
    admin_conn.execute(
        """
        GRANT EXECUTE ON FUNCTION orbi_app.consume_noca_observation(
            UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ
        ) TO orbi_app_runtime
        """
    )


@contextmanager
def disposable_noca_db(
    port: int,
    *,
    upgrade_target: str = "0023_noca_p2_idemp_reconcile",
    grant_runtime_after_upgrade: bool = True,
) -> Iterator[dict[str, str]]:
    """Create an ephemeral DB ``orbi_noca_p2_test_<uuid8>`` with ``orbi_migrator`` & ``orbi_app_runtime``."""
    db_name = f"orbi_noca_p2_test_{uuid4().hex[:8]}"
    migrator_pass = "migrator_sb_pass"
    runtime_pass = "runtime_sb_pass"

    with psycopg.connect(_admin_dsn(port, "postgres"), autocommit=True) as su:
        # Idempotently ensure cluster roles exist inside this disposable PG container
        su.execute(
            f"""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orbi_migrator') THEN
                    CREATE ROLE orbi_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{migrator_pass}';
                END IF;
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orbi_app_runtime') THEN
                    CREATE ROLE orbi_app_runtime LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{runtime_pass}';
                END IF;
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orbi_leaky_parent') THEN
                    CREATE ROLE orbi_leaky_parent NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
                END IF;
            END;
            $$;
            """
        )
        su.execute(f"CREATE DATABASE {db_name} OWNER orbi_migrator")

    try:
        with psycopg.connect(_admin_dsn(port, db_name), autocommit=True) as db_su:
            db_su.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")
            db_su.execute("CREATE EXTENSION IF NOT EXISTS vector")
            db_su.execute("CREATE SCHEMA IF NOT EXISTS orbi_app AUTHORIZATION orbi_migrator")
            db_su.execute("CREATE SCHEMA IF NOT EXISTS orbi_memory AUTHORIZATION orbi_migrator")
            db_su.execute(
                "CREATE SCHEMA IF NOT EXISTS langgraph_checkpoints AUTHORIZATION orbi_migrator"
            )
            db_su.execute("REVOKE ALL ON SCHEMA orbi_app FROM PUBLIC")

        migrator_dsn = _role_dsn(port, "orbi_migrator", migrator_pass, db_name)
        runtime_dsn = _role_dsn(port, "orbi_app_runtime", runtime_pass, db_name)
        su_dsn = _admin_dsn(port, db_name)

        if upgrade_target:
            res = _run_alembic(migrator_dsn, "upgrade", upgrade_target)
            assert res.returncode == 0, f"alembic upgrade {upgrade_target} failed:\n{res.stdout}\n{res.stderr}"

        if grant_runtime_after_upgrade and upgrade_target == "0023_noca_p2_idemp_reconcile":
            with psycopg.connect(migrator_dsn, autocommit=True) as mig_conn:
                _grant_baseline_runtime_privs(mig_conn)

        yield {
            "db_name": db_name,
            "su_dsn": su_dsn,
            "migrator_dsn": migrator_dsn,
            "runtime_dsn": runtime_dsn,
        }
    finally:
        with psycopg.connect(_admin_dsn(port, "postgres"), autocommit=True) as su:
            su.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (db_name,),
            )
            su.execute(f"DROP DATABASE IF EXISTS {db_name}")


def _seed_tenant_user_target_sandbox(
    dsn: str,
    *,
    role: str = "OWNER",
    user_status: str = "ACTIVE",
) -> dict[str, UUID]:
    tid, uid, dtid, sid = uuid4(), uuid4(), uuid4(), uuid4()
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(
            "INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) VALUES (%s, %s, %s, 'PERSONAL')",
            (tid, f"sb-t-{tid.hex[:8]}", "Stage B Tenant"),
        )
        conn.execute(
            "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, %s, %s)",
            (uid, f"sb_u_{uid.hex[:8]}", "Stage B User", user_status),
        )
        conn.execute(
            "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, %s)",
            (tid, uid, role),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.noca_desktop_targets (
                desktop_target_id, tenant_id, owner_user_id, slug, display_name, host_identity, os_kind
            ) VALUES (%s, %s, %s, %s, 'SB Desktop', %s, 'windows')
            """,
            (dtid, tid, uid, f"dt-{dtid.hex[:8]}", f"host-{dtid.hex[:8]}.local"),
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


def _make_obs(
    kind: ObservationKind,
    *,
    sandbox_name: str,
    noca_task_id: str,
    reported_state: NocaTaskState | None = None,
    captured_at: datetime | None = None,
    transport_source: TransportSource = TransportSource.INJECTED_TEST_TRANSPORT,
) -> VerifiedNocaObservation:
    ts = captured_at or datetime.now(timezone.utc)
    sha = "a" * 64
    if kind == ObservationKind.TASK_STATUS:
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name=sandbox_name,
            noca_task_id=noca_task_id,
            observation_kind=ObservationKind.TASK_STATUS,
            reported_state=reported_state or NocaTaskState.RUNNING,
            noca_revision=5,
            status_exit_code=0,
            status_error_code=None,
            status_response_sha256=sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=transport_source,
            captured_at=ts,
            expires_at=ts + timedelta(seconds=60),
        )
    if kind == ObservationKind.DEFENSIVE_ABSENCE:
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name=sandbox_name,
            noca_task_id=noca_task_id,
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=4,
            status_error_code="task_not_found",
            status_response_sha256=sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=transport_source,
            captured_at=ts,
            expires_at=ts + timedelta(seconds=60),
        )
    return VerifiedNocaObservation(
        observation_id=uuid4(),
        sandbox_name=sandbox_name,
        noca_task_id=noca_task_id,
        observation_kind=ObservationKind.CORROBORATED_ABSENCE,
        reported_state=None,
        noca_revision=None,
        status_exit_code=4,
        status_error_code="task_not_found",
        status_response_sha256=sha,
        list_corroborated=True,
        list_complete=True,
        list_task_count=0,
        list_response_sha256=sha,
        transport_source=transport_source,
        captured_at=ts,
        expires_at=ts + timedelta(seconds=60),
    )


# ===========================================================================
# GATE SB-1: Migrations, Round-Trip, Drift Preflight & Legacy Markers (PG 14–17)
# ===========================================================================


@pytest.mark.parametrize("pg_version,pg_port", PG_MATRIX)
def test_sb1_migration_0023_legacy_backfill_roundtrip_and_drift(pg_version: int, pg_port: int) -> None:
    """Verify PG 14-17: 0022->0023 legacy backfill, trigger immutability, drift abort, and round-trip."""
    with disposable_noca_db(pg_port, upgrade_target="0022_noca_execution_bridge", grant_runtime_after_upgrade=False) as db:
        # Verify actual server major version
        with psycopg.connect(db["migrator_dsn"]) as conn:
            ver_num = int(conn.execute("SHOW server_version_num").fetchone()[0])  # type: ignore[index]
            assert ver_num // 10000 == pg_version

        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        legacy_stopping_id = uuid4()
        legacy_queued_id = uuid4()
        with psycopg.connect(db["migrator_dsn"], autocommit=False) as conn:
            # Pre-0023 STOPPING row with kill_switch_state='NONE' (permitted in 0022)
            conn.execute(
                """
                INSERT INTO orbi_app.noca_executions (
                    execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                    noca_task_id, authorization_ref, status, kill_switch_state
                ) VALUES (%s, %s, %s, %s, %s, 'legacy-stop-1', 'auth-0022', 'STOPPING', 'NONE')
                """,
                (legacy_stopping_id, ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"]),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.noca_executions (
                    execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                    noca_task_id, authorization_ref, status, kill_switch_state
                ) VALUES (%s, %s, %s, %s, %s, 'legacy-q-1', 'auth-0022', 'QUEUED', 'NONE')
                """,
                (legacy_queued_id, ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"]),
            )
            conn.commit()

        # Upgrade 0022 -> 0023
        up = _run_alembic(db["migrator_dsn"], "upgrade", "0023_noca_p2_idemp_reconcile")
        assert up.returncode == 0, f"PG {pg_version} upgrade 0023 failed:\n{up.stdout}\n{up.stderr}"

        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig_conn:
            _grant_baseline_runtime_privs(mig_conn)

        # Verify Step 1b legacy backfill ran BEFORE Step 1c trigger
        with psycopg.connect(db["runtime_dsn"], row_factory=dict_row) as rt:
            stop_row = rt.execute(
                "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %s",
                (legacy_stopping_id,),
            ).fetchone()
            q_row = rt.execute(
                "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %s",
                (legacy_queued_id,),
            ).fetchone()
            assert stop_row is not None and q_row is not None
            assert stop_row["is_legacy_0022_backfill"] is True
            assert stop_row["launch_provenance"] == "UNKNOWN"
            assert stop_row["active_stop_operation_id"] is not None
            assert stop_row["kill_switch_state"] == "STOP_REQUESTED"
            assert stop_row["kill_switch_evidence"]["legacy_0022_stop_backfill"] is True
            assert q_row["is_legacy_0022_backfill"] is True
            assert q_row["launch_provenance"] == "UNKNOWN"

            # F-05 Runtime enforcement: cannot insert UNKNOWN, cannot forge legacy marker, cannot flip marker
            with pytest.raises(psycopg.errors.CheckViolation):
                with rt.transaction():
                    rt.execute(
                        """
                        INSERT INTO orbi_app.noca_executions (
                            execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                            noca_task_id, authorization_ref, status, launch_provenance
                        ) VALUES (%s, %s, %s, %s, %s, 'rt-unk', 'auth', 'QUEUED', 'UNKNOWN')
                        """,
                        (uuid4(), ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"]),
                    )
            with pytest.raises(psycopg.errors.RaiseException):
                with rt.transaction():
                    rt.execute(
                        """
                        INSERT INTO orbi_app.noca_executions (
                            execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                            noca_task_id, authorization_ref, status, is_legacy_0022_backfill
                        ) VALUES (%s, %s, %s, %s, %s, 'rt-forge', 'auth', 'QUEUED', TRUE)
                        """,
                        (uuid4(), ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"]),
                    )
            with pytest.raises(psycopg.errors.RaiseException):
                with rt.transaction():
                    rt.execute(
                        "UPDATE orbi_app.noca_executions SET is_legacy_0022_backfill = FALSE WHERE execution_id = %s",
                        (legacy_stopping_id,),
                    )
            with pytest.raises(psycopg.errors.RaiseException):
                with rt.transaction():
                    rt.execute(
                        "UPDATE orbi_app.noca_executions SET kill_switch_evidence = '{}'::jsonb WHERE execution_id = %s",
                        (legacy_stopping_id,),
                    )

            # Default launch_provenance for post-0023 rows is CLAIMED_NOT_LAUNCHED
            new_id = uuid4()
            with rt.transaction():
                ins = rt.execute(
                    """
                    INSERT INTO orbi_app.noca_executions (
                        execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                        noca_task_id, authorization_ref, status
                    ) VALUES (%s, %s, %s, %s, %s, 'rt-post-0023', 'auth', 'QUEUED')
                    RETURNING launch_provenance, is_legacy_0022_backfill
                    """,
                    (new_id, ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"]),
                ).fetchone()
            assert ins is not None
            assert ins["launch_provenance"] == "CLAIMED_NOT_LAUNCHED"
            assert ins["is_legacy_0022_backfill"] is False

        # Downgrade 0023 -> 0022
        down = _run_alembic(db["migrator_dsn"], "downgrade", "0022_noca_execution_bridge")
        assert down.returncode == 0, f"PG {pg_version} downgrade failed:\n{down.stdout}\n{down.stderr}"

        # Drift Preflight (PG-F04): pre-creating a 0023 object aborts cleanly leaving 0022 intact!
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            mig.execute("CREATE TABLE orbi_app.noca_consumed_grants (dummy INT)")
        drift_up = _run_alembic(db["migrator_dsn"], "upgrade", "0023_noca_p2_idemp_reconcile")
        assert drift_up.returncode != 0
        assert "Schema drift detected" in (drift_up.stderr + drift_up.stdout)
        with psycopg.connect(db["migrator_dsn"]) as mig:
            rev = mig.execute("SELECT version_num FROM orbi_app.alembic_version").fetchone()[0]  # type: ignore[index]
            assert rev == "0022_noca_execution_bridge"
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            mig.execute("DROP TABLE orbi_app.noca_consumed_grants")

        # Re-upgrade 0022 -> 0023 succeeds cleanly
        up2 = _run_alembic(db["migrator_dsn"], "upgrade", "0023_noca_p2_idemp_reconcile")
        assert up2.returncode == 0, f"PG {pg_version} re-upgrade failed:\n{up2.stdout}\n{up2.stderr}"


# ===========================================================================
# GATE SB-2: Least-Privilege 37 Checks, Tamper Detection, Drift Latch & proconfig (PG 14–17)
# ===========================================================================


@pytest.mark.parametrize("pg_version,pg_port", PG_MATRIX)
def test_sb2_privilege_audit_37_checks_tamper_drift_latch_and_proconfig(pg_version: int, pg_port: int) -> None:
    """Verify PG 14-17: 37/37 privilege contract, PUBLIC/grant-opt/column/seq/owner/trigger tamper, latch, proconfig."""
    with disposable_noca_db(pg_port) as db:
        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            model_provider="stub",
            model_name="stub-v1",
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            # 1. Clean 37/37 startup pass as orbi_app_runtime
            audit_svc = AuditService(pools)
            monitor = NocaPrivilegeDriftMonitor(pools, enforce=True, interval_seconds=30.0, audit_service=audit_svc)
            res = monitor.run_startup_check()
            assert res.passed is True, f"PG {pg_version} failed checks: {res.failed_checks}"
            assert len(res.checks) == len(REQUIRED_PRIVILEGE_AUDIT_KEYS) == 37
            assert monitor.is_verified is True and monitor.drift_latched is False

            # 2. Direct prohibited DML / DDL as orbi_app_runtime fails with InsufficientPrivilege
            with pools.app_connection() as rt_conn:
                for sql in (
                    "UPDATE orbi_app.noca_observations SET consumed_at = now()",
                    "DELETE FROM orbi_app.noca_observations",
                    "TRUNCATE TABLE orbi_app.noca_observations",
                    "CREATE TABLE orbi_app.illegal_runtime_tbl (id INT)",
                ):
                    with pytest.raises(psycopg.errors.InsufficientPrivilege):
                        with rt_conn.transaction():
                            rt_conn.execute(sql)

            # 3. Tamper detection matrix (each tamper MUST fail PRIVILEGE_AUDIT_SQL, then restore)
            tamper_cases = [
                (
                    "public_schema",
                    "GRANT USAGE ON SCHEMA orbi_app TO PUBLIC",
                    "REVOKE USAGE ON SCHEMA orbi_app FROM PUBLIC",
                    "public_lacks_schema_privs",
                ),
                (
                    "grant_option",
                    "GRANT SELECT ON TABLE orbi_app.noca_observations TO orbi_app_runtime WITH GRANT OPTION",
                    "REVOKE GRANT OPTION FOR SELECT ON TABLE orbi_app.noca_observations FROM orbi_app_runtime",
                    "no_table_grant_options",
                ),
                (
                    "column_acl",
                    "GRANT UPDATE (consumed_at) ON TABLE orbi_app.noca_observations TO orbi_app_runtime",
                    "REVOKE UPDATE (consumed_at) ON TABLE orbi_app.noca_observations FROM orbi_app_runtime",
                    "no_obs_column_update",
                ),
                (
                    "linked_sequence",
                    "CREATE SEQUENCE orbi_app.noca_obs_test_seq OWNED BY orbi_app.noca_observations.status_exit_code; GRANT USAGE ON SEQUENCE orbi_app.noca_obs_test_seq TO PUBLIC",
                    "DROP SEQUENCE orbi_app.noca_obs_test_seq",
                    "linked_sequences_clean",
                ),
                (
                    "disabled_trigger",
                    "ALTER TABLE orbi_app.noca_observations DISABLE TRIGGER trg_noca_observations_guard",
                    "ALTER TABLE orbi_app.noca_observations ENABLE TRIGGER trg_noca_observations_guard",
                    "obs_guard_trigger_exact",
                ),
            ]
            for label, tamper_sql, restore_sql, expected_failed_key in tamper_cases:
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute(tamper_sql)
                try:
                    with pytest.raises(NocaPrivilegeContractError) as exc_info:
                        verify_noca_db_privilege_contract(pools, enforce=True)
                    assert expected_failed_key in exc_info.value.failed_checks, (
                        f"PG {pg_version} tamper {label}: expected {expected_failed_key} in {exc_info.value.failed_checks}"
                    )
                finally:
                    with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                        mig.execute(restore_sql)

            # Ownership tamper (needs superuser to reassign owner cleanly)
            with psycopg.connect(db["su_dsn"], autocommit=True) as su:
                su.execute("ALTER TABLE orbi_app.noca_observations OWNER TO orbi_app_runtime")
            try:
                with pytest.raises(NocaPrivilegeContractError) as exc_own:
                    verify_noca_db_privilege_contract(pools, enforce=True)
                assert "does_not_own_observations" in exc_own.value.failed_checks
            finally:
                with psycopg.connect(db["su_dsn"], autocommit=True) as su:
                    su.execute("ALTER TABLE orbi_app.noca_observations OWNER TO orbi_migrator")
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    _grant_baseline_runtime_privs(mig)

            # 4. proconfig SQL regex parity across PG 14-17
            fn_sig = (
                "orbi_app.consume_noca_observation("
                "uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)"
            )
            proconfig_cases = [
                ('SET search_path = "pg_catalog", "orbi_app"', True),
                ("SET search_path = pg_catalog, orbi_app", True),
                ("SET search_path = orbi_app, pg_catalog", False),
                ("SET search_path = pg_catalog, orbi_app, public", False),
                ('SET search_path = "$user", pg_catalog, orbi_app', False),
                ('SET search_path = "PG_CATALOG", orbi_app', False),
                ("RESET search_path", False),
            ]
            try:
                for alter_clause, should_pass in proconfig_cases:
                    with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                        mig.execute(f"ALTER FUNCTION {fn_sig} {alter_clause}")
                    with pools.app_connection() as rt_conn:
                        with rt_conn.transaction():
                            row = rt_conn.execute(PRIVILEGE_AUDIT_SQL).fetchone()
                    assert row is not None
                    assert row["consume_fn_hardened"] is should_pass, (
                        f"PG {pg_version} proconfig {alter_clause!r}: expected {should_pass}, got {row['consume_fn_hardened']}"
                    )
            finally:
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute(f"ALTER FUNCTION {fn_sig} SET search_path = pg_catalog, orbi_app")

            # 5. Permanent 30-second runtime drift latch + MOD-15 audit event
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute("GRANT USAGE ON SCHEMA orbi_app TO PUBLIC")
            try:
                drift_res = monitor.run_once()
                assert drift_res.passed is False
                assert monitor.drift_latched is True
                assert monitor.is_verified is False
            finally:
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute("REVOKE USAGE ON SCHEMA orbi_app FROM PUBLIC")

            # Even AFTER restoring ACL, permanent latch MUST keep is_verified == False!
            after_restore = monitor.run_once()
            assert after_restore.passed is True
            assert monitor.drift_latched is True
            assert monitor.is_verified is False

            with pools.app_connection() as rt_conn:
                with rt_conn.transaction():
                    ev = rt_conn.execute(
                        "SELECT COUNT(*)::int AS cnt FROM orbi_app.audit_events WHERE event_type = 'noca.security.privilege_drift_detected'"
                    ).fetchone()
            assert ev is not None and ev["cnt"] >= 1
        finally:
            pools.close(timeout=5.0)


# ===========================================================================
# GATE SB-3: Live §12 SQL Contracts, F-01 Lease Fencing, F-03 Guards & Concurrency (PG 16)
# ===========================================================================


def test_sb3_live_sql_contracts_f01_f03_and_barrier_concurrency() -> None:
    """Verify §12.1-§12.10 live execution, F-01 fencing, F-03 STOP_REQUESTED, and threading.Barrier races."""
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
            audit_svc = AuditService(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="stage-b-master-secret-0123456789")

            # 1. create_execution_with_grant + idempotent replay + fingerprint conflict
            fp1 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"q": "task-1"})
            g1 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"],
                request_fingerprint=fp1, idempotency_key="sb3-idemp-1",
            )
            exec1, created1 = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="sb3-task-1", grant=g1, queued_query="secret task 1",
                idempotency_key="sb3-idemp-1", request_fingerprint=fp1,
                audit_service=audit_svc,
            )
            assert created1 is True
            assert exec1.status == NocaExecutionStatus.QUEUED
            assert exec1.launch_provenance == LaunchProvenance.CLAIMED_NOT_LAUNCHED

            # Grant replay rejected + independent-conn grant_rejected audit persisted
            with pytest.raises(NocaGrantValidationError) as exc_rep:
                store.create_execution_with_grant(
                    tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id="sb3-task-dup", grant=g1, queued_query="secret task 1",
                    idempotency_key="sb3-idemp-1", request_fingerprint=fp1,
                    audit_service=audit_svc,
                )
            assert exc_rep.value.code == "grant_replayed"

            # Mismatched fingerprint on same idempotency_key rejected
            g1_bad = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"],
                request_fingerprint="f" * 64, idempotency_key="sb3-idemp-1",
            )
            with pytest.raises(NocaIdempotencyConflictError):
                store.create_execution_with_grant(
                    tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id="sb3-task-diff", grant=g1_bad, queued_query="different",
                    idempotency_key="sb3-idemp-1", request_fingerprint="f" * 64,
                )

            # 2. FIFO claim (§12.7) + F-01 non-version-bumping heartbeat (§12.3) + §12.4 mark_launch_attempted
            tok1 = uuid4()
            claimed = store.claim_next_queued_for_dispatch(worker_id="disp-1", lease_token=tok1, lease_ttl_seconds=60.0)
            assert claimed is not None and claimed.execution_id == exec1.execution_id
            assert store.startup_drain_gate() == 1
            # Uniform scrub (§12.10) rejects while lease is active!
            assert store.scrub_queued_query(execution_id=exec1.execution_id, tenant_id=ids["tenant_id"]) is False

            # 3 heartbeats MUST NOT bump version!
            v_before_hb = claimed.version
            for _ in range(3):
                renewed = store.renew_reconciliation_lease(
                    execution_id=exec1.execution_id, worker_id="disp-1", lease_token=tok1, lease_ttl_seconds=60.0
                )
                assert renewed is not None and renewed[1] == v_before_hb

            # Mark launch attempted (§12.4) -> post-attempt DISPATCHER_START->FAILED MUST affect 0 rows!
            attempted = store.mark_launch_attempted(
                execution_id=exec1.execution_id, expected_version=v_before_hb, worker_id="disp-1", lease_token=tok1
            )
            assert attempted.launch_provenance == LaunchProvenance.LAUNCH_ATTEMPTED
            assert attempted.launch_attempted_at is not None
            with pytest.raises(NocaStaleLeaseError):
                store.update_execution_state_fenced(
                    execution_id=exec1.execution_id, expected_version=attempted.version,
                    worker_id="disp-1", lease_token=tok1, worker_mode=WorkerMode.DISPATCHER_START,
                    new_status=NocaExecutionStatus.FAILED, error_code="invalid_arguments",
                )

            # Uncertain outcome -> INTERRUPTED holding active sandbox/desktop-target slots (no replacement assignment!)
            interrupted = store.update_execution_state_fenced(
                execution_id=exec1.execution_id, expected_version=attempted.version,
                worker_id="disp-1", lease_token=tok1, worker_mode=WorkerMode.DISPATCHER_START,
                new_status=NocaExecutionStatus.INTERRUPTED, error_code="launch_timeout",
            )
            assert interrupted.status == NocaExecutionStatus.INTERRUPTED
            with pytest.raises((NocaSandboxBusyError, NocaDesktopTargetBusyError)):
                store.create_execution(
                    tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id="replacement-blocked", authorization_ref="auth-x",
                    initial_status=NocaExecutionStatus.STARTING,
                )

            # 3. §12.9g TX-OBSERVE-ACTIVE-STATE promotes LAUNCH_CONFIRMED, clears queued_query, rejects terminal obs
            with pytest.raises(NocaStaleLeaseError):
                store.observe_active_state_atomic(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-task-1", reported_state=NocaTaskState.COMPLETED),
                    execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=interrupted.version, worker_id="disp-1", lease_token=tok1,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            # Confirm 0 orphaned observations left after rollback!
            with pools.app_connection() as c:
                with c.transaction():
                    obs_cnt = c.execute("SELECT COUNT(*)::int AS cnt FROM orbi_app.noca_observations").fetchone()["cnt"]  # type: ignore[index]
            assert obs_cnt == 0

            running = store.observe_active_state_atomic(
                observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-task-1", reported_state=NocaTaskState.RUNNING),
                execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=interrupted.version, worker_id="disp-1", lease_token=tok1,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert running.status == NocaExecutionStatus.RUNNING
            assert running.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED
            assert running.noca_reported_state == "running"
            assert running.queued_query is None

            # 4. TX-STOP-1 (§12.8) fences disp-1 immediately; stale disp-1 write fails & rolls back Statement 1
            stop_tok = uuid4()
            stop_fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"execution_id": str(exec1.execution_id)})
            g_stop = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_STOP, resource_id=exec1.execution_id,
                request_fingerprint=stop_fp,
            )
            stopping, disp = store.request_stop_atomic(
                execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], grant=g_stop,
                stop_worker_id="stop-w-1", stop_lease_token=stop_tok, lease_ttl_seconds=60.0,
                audit_service=audit_svc,
            )
            assert disp == "STOP_REQUESTED"
            assert stopping.status == NocaExecutionStatus.STOPPING
            assert stopping.kill_switch_state == KillSwitchTier.STOP_REQUESTED
            assert stopping.active_stop_operation_id is not None

            # Stale disp-1 write fenced out (0 rows + Statement 1 rolled back!)
            with pytest.raises(NocaStaleLeaseError):
                store.observe_active_state_atomic(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-task-1", reported_state=NocaTaskState.RUNNING),
                    execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=running.version, worker_id="disp-1", lease_token=tok1,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )

            # F-03: Table CHECK rejects STOPPING + NONE; §12.9g on STOPPING rejects already-advanced NOCA_TASK_STOP_CONFIRMED!
            with pools.app_connection() as c:
                with pytest.raises(psycopg.errors.CheckViolation):
                    with c.transaction():
                        c.execute(
                            "UPDATE orbi_app.noca_executions SET kill_switch_state = 'NONE' WHERE execution_id = %s",
                            (exec1.execution_id,),
                        )
            # Temporarily advance kill_switch_state to NOCA_TASK_STOP_CONFIRMED while still STOPPING
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET kill_switch_state = 'NOCA_TASK_STOP_CONFIRMED' WHERE execution_id = %s",
                    (exec1.execution_id,),
                )
            with pytest.raises(NocaStaleLeaseError):
                store.observe_active_state_atomic(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-task-1", reported_state=NocaTaskState.RUNNING),
                    execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=stopping.version, worker_id="stop-w-1", lease_token=stop_tok,
                    stop_operation_id=stopping.active_stop_operation_id,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            # Restore STOP_REQUESTED and complete via §12.9a TX-STOP-2-POSITIVE-STOP!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET kill_switch_state = 'STOP_REQUESTED' WHERE execution_id = %s",
                    (exec1.execution_id,),
                )
            stopped = store.complete_stop_positive_confirmed(
                observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-task-1", reported_state=NocaTaskState.STOPPED),
                execution_id=exec1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=stopping.version, worker_id="stop-w-1", lease_token=stop_tok,
                stop_operation_id=stopping.active_stop_operation_id,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert stopped.status == NocaExecutionStatus.STOPPED
            assert stopped.kill_switch_state == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED
            assert stopped.terminal_observation_id is not None
            assert store.startup_drain_gate() == 0

            # 5. threading.Barrier concurrency race on single-use grant consumption (exactly 1 wins; 1 rejected!)
            shared_grant = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"],
                request_fingerprint=fp1,
            )
            barrier = threading.Barrier(2)
            race_outcomes: list[str] = []

            def _race_worker(idx: int) -> None:
                barrier.wait(timeout=5.0)
                try:
                    store.create_execution_with_grant(
                        tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                        sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                        noca_task_id=f"race-{idx}", grant=shared_grant, queued_query=f"q-{idx}",
                        audit_service=audit_svc,
                    )
                    race_outcomes.append("WIN")
                except NocaGrantValidationError as exc:
                    race_outcomes.append(exc.code)

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                futs = [pool_exec.submit(_race_worker, i) for i in range(2)]
                for f in futs:
                    f.result(timeout=10.0)
            assert sorted(race_outcomes) == ["WIN", "grant_replayed"]

            # Confirm rollback-surviving grant_rejected audit persisted in orbi_app.audit_events!
            with pools.app_connection() as c:
                with c.transaction():
                    rej_cnt = c.execute(
                        "SELECT COUNT(*)::int AS cnt FROM orbi_app.audit_events WHERE event_type = 'noca.authz.grant_rejected'"
                    ).fetchone()["cnt"]  # type: ignore[index]
            assert rej_cnt >= 2  # initial replay + barrier race replay

            # 6. Verify §12.9b (DEFENSIVE_ABSENCE), §12.9f-i (DEFENSIVE_ABSENCE), §12.9f-ii (grace enforcement)
            # 6a. Pre-launch STARTING + CLAIMED_NOT_LAUNCHED -> §12.9f-i FAILED via DEFENSIVE_ABSENCE
            tok_f1 = uuid4()
            ex_f1 = store.claim_next_queued_for_dispatch(worker_id="disp-f1", lease_token=tok_f1, lease_ttl_seconds=60.0)
            assert ex_f1 is not None
            failed_f1 = store.complete_reconcile_absent_never_launched(
                observation=_make_obs(ObservationKind.DEFENSIVE_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id=ex_f1.noca_task_id),
                execution_id=ex_f1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=ex_f1.version, worker_id="disp-f1", lease_token=tok_f1,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert failed_f1.status == NocaExecutionStatus.FAILED
            assert failed_f1.error_code == "crashed_before_launch"

            # 6b. Early CORROBORATED_ABSENCE BEFORE grace deadline rejected (0 rows + rollback), succeeds past grace!
            g_grace = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"],
                request_fingerprint=fp1,
            )
            ex_g, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="sb3-grace-1", grant=g_grace, queued_query="grace test",
            )
            tok_g = uuid4()
            ex_g = store.claim_next_queued_for_dispatch(worker_id="disp-g", lease_token=tok_g, lease_ttl_seconds=60.0)
            assert ex_g is not None
            ex_g = store.mark_launch_attempted(
                execution_id=ex_g.execution_id, expected_version=ex_g.version, worker_id="disp-g", lease_token=tok_g
            )
            # Before 45s grace -> MUST fail with NocaStaleLeaseError
            with pytest.raises(NocaStaleLeaseError):
                store.complete_reconcile_absent_after_grace(
                    observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-grace-1"),
                    execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_g.version, worker_id="disp-g", lease_token=tok_g,
                    grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            # Backdate launch_attempted_at past 45s grace -> CORROBORATED_ABSENCE succeeds!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET launch_attempted_at = pg_catalog.clock_timestamp() - interval '60 seconds' WHERE execution_id = %s",
                    (ex_g.execution_id,),
                )
            failed_g = store.complete_reconcile_absent_after_grace(
                observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="sb3-grace-1"),
                execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=ex_g.version, worker_id="disp-g", lease_token=tok_g,
                grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert failed_g.status == NocaExecutionStatus.FAILED
            assert failed_g.error_code == "launch_confirmed_absent_after_grace"
            assert store.prune_expired_consumed_grants() >= 0
        finally:
            pools.close(timeout=5.0)


# ===========================================================================
# GATE SB-4: Live OpenFGA Authz, Real OrbiRuntimeContainer Lifespan & Stub Reaping
# ===========================================================================


@pytest.mark.skipif(not OPENFGA_URL, reason="ORBI_NOCA_STAGE_B_OPENFGA_URL not set")
def test_sb4_live_openfga_authz_container_lifespan_and_stub_reaping() -> None:
    """Verify live OpenFGA + PG authz, real OrbiRuntimeContainer start/readyz/drift/stop, and stub reaping."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        # Pre-setup langgraph_checkpoints tables as migrator and grant runtime DML
        mig_settings = OrbiSettings(
            _env_file=None,
            database_url=db["migrator_dsn"],
            model_provider="stub",
            model_name="stub-v1",
        )
        mig_pools = DatabasePools(mig_settings)
        mig_pools.open(wait=True, timeout=10.0)
        try:
            OrbiPostgresCheckpointer(mig_pools).setup_once()
        finally:
            mig_pools.close(timeout=5.0)
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_baseline_runtime_privs(mig)

        # 1. Real OrbiRuntimeContainer startup, /readyz 200, mid-run F-02 drift -> /readyz 503, clean stop
        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            openfga_api_url=OPENFGA_URL,
            openfga_store_name=f"orbi-sb4-{uuid4().hex[:8]}",
            model_provider="stub",
            model_name="stub-v1",
            enable_background_workers=False,
            memory_tools_enabled=False,
            conversation_memory_enabled=False,
            noca_enabled=False,
            noca_emergency_control_enabled=False,
            noca_enforce_least_privilege_db_role=True,
            noca_grant_hmac_master_secret="stage-b4-active-secret-0123456789",
            noca_grant_active_key_id="k1",
        )

        async def _run_container_lifecycle() -> None:
            container = OrbiRuntimeContainer(rt_settings)
            await container.start()
            try:
                assert container.is_started is True
                assert container.noca_service is not None
                assert container.noca_privilege_monitor is not None
                assert container.noca_stop_recovery_supervisor is not None

                # Plane 2 started unconditionally even with enable_background_workers=False & noca_enabled=False!
                app = create_app(settings=rt_settings, container=container)
                client = TestClient(app)
                r_ok = client.get("/readyz")
                assert r_ok.status_code == 200, r_ok.text
                body_ok = r_ok.json()
                assert body_ok["ready"] is True
                noca_sec = body_ok["components"]["noca"]
                assert noca_sec["noca_db_least_privilege_verified"] is True
                assert noca_sec["noca_stop_recovery_worker_state"] == "HEALTHY"
                assert noca_sec["noca_stop_recovery_worker_running"] is True
                assert noca_sec["noca_emergency_stop_api_enabled"] is True
                assert noca_sec["noca_emergency_stop_transport_live"] is False
                assert noca_sec["noca_live_execution_allowed"] is False

                # 2. Live OpenFGA + PG NocaAuthorizer matrix against unmodified model.fga!
                assert container.owner_bootstrap is not None
                assert container.authz_service is not None
                assert container.noca_authorizer is not None
                owner_tid = container.owner_bootstrap.tenant_id
                owner_uid = container.owner_bootstrap.owner_user_id
                owner_ctx = NocaCallerContext(
                    tenant_id=owner_tid, user_id=owner_uid, instance_id=rt_settings.instance_id
                )
                # Bootstrapped owner has tenant#admin + instance#operator -> TARGET_REGISTER allowed!
                t_id = uuid4()
                fp = compute_noca_request_fingerprint(NocaGrantAction.TARGET_REGISTER, {"id": str(t_id)})
                grant = container.noca_authorizer.issue_grant(
                    owner_ctx,
                    action=NocaGrantAction.TARGET_REGISTER,
                    resource_id=t_id,
                    request_fingerprint=fp,
                )
                container.noca_authorizer.verify_grant_for_consumption(
                    owner_ctx,
                    grant,
                    expected_action=NocaGrantAction.TARGET_REGISTER,
                    expected_resource_id=t_id,
                    expected_request_fingerprint=fp,
                )

                # Create a non-owner MEMBER in PG + OpenFGA tenant#member ONLY (no tenant#admin / instance#operator)
                member_uid = uuid4()
                with psycopg.connect(db["migrator_dsn"], autocommit=False) as mig:
                    mig.execute(
                        "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Member', 'ACTIVE')",
                        (member_uid, f"sb4_m_{member_uid.hex[:8]}"),
                    )
                    mig.execute(
                        "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
                        (owner_tid, member_uid),
                    )
                    mig.commit()
                container.authz_service.register_entity_tuples(
                    writes=[
                        TupleKey(
                            user=f"user:{member_uid}",
                            relation="member",
                            object=f"tenant:{owner_tid}",
                        )
                    ],
                    actor="system:sb4_test",
                )
                member_ctx = NocaCallerContext(
                    tenant_id=owner_tid, user_id=member_uid, instance_id=rt_settings.instance_id
                )
                # Plane 1 read allowed for member; admin TARGET_REGISTER denied!
                container.noca_authorizer.authorize_plane1_read(member_ctx)
                with pytest.raises(NocaGrantValidationError):
                    container.noca_authorizer.issue_grant(
                        member_ctx,
                        action=NocaGrantAction.TARGET_REGISTER,
                        resource_id=uuid4(),
                        request_fingerprint=fp,
                    )

                # 3. Mid-run F-02 privilege drift -> /readyz flips to HTTP 503 permanently!
                with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                    mig.execute("GRANT USAGE ON SCHEMA orbi_app TO PUBLIC")
                try:
                    drift_res = container.noca_privilege_monitor.run_once()
                    assert drift_res.passed is False
                    r_503 = client.get("/readyz")
                    assert r_503.status_code == 503
                    assert r_503.json()["ready"] is False
                    assert "noca_db_least_privilege" in r_503.json()["degraded_components"]
                finally:
                    with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                        mig.execute("REVOKE USAGE ON SCHEMA orbi_app FROM PUBLIC")
            finally:
                await container.stop()
                assert container.is_started is False

        asyncio.run(_run_container_lifecycle())

    # 4. Controlled real stub-process cancellation & reaping (harmless python -c, zero real NOCA!)
    transport = SubprocessNocaTransport(allow_live_execution=True)
    cancel = threading.Event()
    started = time.monotonic()

    def _cancel_after_100ms() -> None:
        time.sleep(0.1)
        cancel.set()

    t = threading.Thread(target=_cancel_after_100ms, daemon=True)
    t.start()
    with pytest.raises(NocaCancelledError):
        transport.execute(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            timeout_seconds=10.0,
            cancel_event=cancel,
        )
    t.join(timeout=2.0)
    elapsed = time.monotonic() - started
    assert elapsed < 5.0
