"""M1 pure unit & static contract tests for Migration 0023 and MOD-19 privilege verification.

ZERO real PostgreSQL connections, ZERO Alembic execution, ZERO NOCA subprocesses.
Validates static SQL/AST invariants of ``0023_noca_phase2_idempotency_and_reconcile.py``
and in-memory runtime behavior of ``orbi.modules.mod19_noca.privileges``.
"""

from __future__ import annotations

from contextlib import contextmanager
import importlib.util
from pathlib import Path
import re
from typing import Any

import pytest

from orbi.modules.mod19_noca.privileges import (
    CONSUME_OBSERVATION_SIGNATURE,
    LEGACY_GUARD_FN_SIGNATURE,
    OBS_GUARD_FN_SIGNATURE,
    PRIVILEGE_AUDIT_SQL,
    REQUIRED_PRIVILEGE_AUDIT_KEYS,
    NocaPrivilegeContractError,
    NocaPrivilegeDriftMonitor,
    evaluate_privilege_audit_row,
    validate_search_path_proconfig,
    verify_noca_db_privilege_contract,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATION_0023_PATH = (
    REPO_ROOT / "alembic" / "versions" / "0023_noca_phase2_idempotency_and_reconcile.py"
)


def _load_migration_0023():
    spec = importlib.util.spec_from_file_location("migration_0023", MIGRATION_0023_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeResult:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row

    def fetchone(self) -> dict[str, Any] | None:
        return self._row


class _FakeConnection:
    def __init__(
        self,
        *,
        row: dict[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self._row = row
        self._error = error
        self.tx_entered = 0
        self.tx_exited = 0
        self.executed_sql: list[str] = []

    @contextmanager
    def transaction(self):
        self.tx_entered += 1
        try:
            yield self
        finally:
            self.tx_exited += 1

    def execute(self, sql: str) -> _FakeResult:
        self.executed_sql.append(sql)
        if self._error is not None:
            raise self._error
        return _FakeResult(self._row)


class _FakePools:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn

    @contextmanager
    def app_connection(self):
        yield self._conn


class _FakeAuditService:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def record_event(self, **kwargs: Any) -> None:
        self.events.append(kwargs)


def _all_true_row() -> dict[str, bool]:
    return {k: True for k in REQUIRED_PRIVILEGE_AUDIT_KEYS}


# ---------------------------------------------------------------------------
# Migration 0023 static & structural contract tests (F-02, F-03, F-04, F-05)
# ---------------------------------------------------------------------------


def test_migration_0023_metadata_and_no_replace_or_ddl_if_not_exists() -> None:
    mod = _load_migration_0023()
    assert mod.revision == "0023_noca_p2_idemp_reconcile"
    assert mod.down_revision == "0022_noca_execution_bridge"

    source = MIGRATION_0023_PATH.read_text(encoding="utf-8")
    upgrade_src = source.split("def downgrade()")[0]

    assert "CREATE OR REPLACE" not in upgrade_src
    assert not re.search(
        r"(?:CREATE\s+(?:UNIQUE\s+)?(?:TABLE|INDEX)|ADD\s+COLUMN)\s+IF\s+NOT\s+EXISTS",
        upgrade_src,
        re.I,
    )
    assert "CREATE FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard()" in upgrade_src
    assert "CREATE FUNCTION orbi_app.fn_noca_observations_guard()" in upgrade_src
    assert "CREATE FUNCTION orbi_app.consume_noca_observation(" in upgrade_src


def test_migration_0023_legacy_marker_backfill_before_trigger_and_unknown_only_legacy() -> None:
    source = MIGRATION_0023_PATH.read_text(encoding="utf-8")
    upgrade_src = source.split("def downgrade()")[0]

    # Single unified legacy marker contract (no separate is_legacy_unknown column)
    assert "is_legacy_unknown" not in source
    assert "is_legacy_0022_backfill BOOLEAN NOT NULL DEFAULT FALSE" in upgrade_src
    assert "ALTER COLUMN launch_provenance SET DEFAULT 'CLAIMED_NOT_LAUNCHED'" in upgrade_src
    assert "ck_noca_executions_unknown_only_legacy" in upgrade_src
    assert "launch_provenance <> 'UNKNOWN' OR is_legacy_0022_backfill = TRUE" in upgrade_src

    # F-05: Backfill UPDATE + default switch strictly precede legacy marker trigger creation
    add_col_idx = upgrade_src.index("ADD COLUMN idempotency_key TEXT")
    backfill_idx = upgrade_src.index("UPDATE orbi_app.noca_executions")
    default_idx = upgrade_src.index("SET DEFAULT 'CLAIMED_NOT_LAUNCHED'")
    trigger_idx = upgrade_src.index("CREATE TRIGGER trg_noca_executions_legacy_marker_guard")
    assert add_col_idx < backfill_idx < default_idx < trigger_idx

    # F-03: General table CHECK constraint exists cleanly in Step 3
    assert "ck_noca_executions_stopping_has_kill_switch" in upgrade_src
    assert "status <> 'STOPPING' OR kill_switch_state <> 'NONE'" in upgrade_src


def test_migration_0023_upgrade_and_downgrade_sql_balanced_and_symmetric() -> None:
    mod = _load_migration_0023()
    executed_upgrade: list[str] = []
    executed_downgrade: list[str] = []

    orig_execute = mod.op.execute
    try:
        mod.op.execute = executed_upgrade.append  # type: ignore[assignment]
        mod.upgrade()
        mod.op.execute = executed_downgrade.append  # type: ignore[assignment]
        mod.downgrade()
    finally:
        mod.op.execute = orig_execute  # type: ignore[assignment]

    assert len(executed_upgrade) == 10
    assert len(executed_downgrade) == 1

    for stmt in [*executed_upgrade, *executed_downgrade]:
        cleaned = re.sub(r"'(?:''|[^'])*'", "''", re.sub(r"--[^\n]*", "", stmt))
        assert cleaned.count("(") == cleaned.count(")")

    # Verify Step 5 covers PUBLIC revocation across all 6 NOCA tables
    step5 = executed_upgrade[-1]
    for tbl in (
        "orbi_app.noca_observations",
        "orbi_app.noca_consumed_grants",
        "orbi_app.noca_executions",
        "orbi_app.noca_desktop_targets",
        "orbi_app.noca_sandboxes",
        "orbi_app.noca_hil_requests",
    ):
        assert f"REVOKE ALL ON TABLE {tbl} FROM PUBLIC" in step5

    down_sql = executed_downgrade[0]
    for obj in (
        "ck_noca_executions_unknown_only_legacy",
        "ck_noca_executions_stopping_has_kill_switch",
        "ck_noca_executions_stopping_has_op_id",
        "trg_noca_executions_legacy_marker_guard",
        "fn_noca_executions_legacy_marker_guard()",
        "is_legacy_0022_backfill",
        "consume_noca_observation",
        "trg_noca_observations_guard",
        "fn_noca_observations_guard()",
        "noca_observations",
        "noca_consumed_grants",
    ):
        assert obj in down_sql


# ---------------------------------------------------------------------------
# F-02 & B-2: proconfig validator & PostgreSQL 14–17 SQL contract tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "proconfig",
    [
        ["search_path=pg_catalog, orbi_app"],
        ["search_path=pg_catalog,orbi_app"],
        ['search_path="pg_catalog", "orbi_app"'],
        ['search_path="pg_catalog", orbi_app'],
        ['search_path=pg_catalog, "orbi_app"'],
        ["statement_timeout=5000", "search_path=pg_catalog, orbi_app"],
    ],
)
def test_validate_search_path_proconfig_accepts_exact_permitted_forms(
    proconfig: list[str],
) -> None:
    assert validate_search_path_proconfig(proconfig) is True


@pytest.mark.parametrize(
    "proconfig",
    [
        None,
        [],
        ["statement_timeout=5000"],
        ["search_path=orbi_app, pg_catalog"],
        ["search_path=pg_catalog, orbi_app, public"],
        ['search_path="$user", pg_catalog, orbi_app'],
        ['search_path="pg_catalog, evil", orbi_app'],
        ['search_path="pg_catalog""x", orbi_app'],
        ['search_path="PG_CATALOG", orbi_app'],
        ["search_path=PG_CATALOG, orbi_app"],
        ['search_path=""'],
        ["search_path="],
        ["search_path=pg_catalog, orbi_app\n"],
        ["search_path=pg_catalog, orbi_app\r\n"],
        ['search_path=pg_catalog, "orbi_app'],
        ["search_path=pg_catalog, orbi_app", "search_path=public"],
    ],
)
def test_validate_search_path_proconfig_rejects_malformed_or_unsafe_forms(
    proconfig: list[str] | None,
) -> None:
    assert validate_search_path_proconfig(proconfig) is False


def test_privilege_audit_sql_contains_all_37_f02_f05_b2_clauses() -> None:
    assert len(REQUIRED_PRIVILEGE_AUDIT_KEYS) == 37
    assert "FROM pg_catalog.unnest(COALESCE(p.proconfig, ARRAY[]::text[])) AS cfg(setting)" in PRIVILEGE_AUDIT_SQL
    assert "cfg.setting !~ E'[\\r\\n]'" in PRIVILEGE_AUDIT_SQL
    assert f"t.tgfoid = '{OBS_GUARD_FN_SIGNATURE}'::regprocedure" in PRIVILEGE_AUDIT_SQL
    assert f"t.tgfoid = '{LEGACY_GUARD_FN_SIGNATURE}'::regprocedure" in PRIVILEGE_AUDIT_SQL
    assert "(t.tgtype & 31) = 31" in PRIVILEGE_AUDIT_SQL
    assert "(t.tgtype & 23) = 23" in PRIVILEGE_AUDIT_SQL
    assert "pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE')" in PRIVILEGE_AUDIT_SQL
    assert CONSUME_OBSERVATION_SIGNATURE in PRIVILEGE_AUDIT_SQL
    for key in REQUIRED_PRIVILEGE_AUDIT_KEYS:
        assert f"AS {key}" in PRIVILEGE_AUDIT_SQL


# ---------------------------------------------------------------------------
# Fail-closed verification & permanently latched 30-second drift monitor tests
# ---------------------------------------------------------------------------


def test_verify_privilege_contract_passes_when_all_37_checks_true() -> None:
    conn = _FakeConnection(row=_all_true_row())
    audit = _FakeAuditService()
    res = verify_noca_db_privilege_contract(
        _FakePools(conn),  # type: ignore[arg-type]
        enforce=True,
        audit_service=audit,
    )
    assert res.passed is True
    assert res.failed_checks == ()
    assert conn.tx_entered == 1 and conn.tx_exited == 1
    assert audit.events == []


@pytest.mark.parametrize("failing_key", REQUIRED_PRIVILEGE_AUDIT_KEYS)
def test_verify_privilege_contract_fails_closed_on_any_single_false_or_null_check(
    failing_key: str,
) -> None:
    for bad_val in (False, None):
        row = _all_true_row()
        row[failing_key] = bad_val  # type: ignore[assignment]
        conn = _FakeConnection(row=row)
        audit = _FakeAuditService()
        with pytest.raises(NocaPrivilegeContractError) as exc_info:
            verify_noca_db_privilege_contract(
                _FakePools(conn),  # type: ignore[arg-type]
                enforce=True,
                audit_service=audit,
            )
        assert exc_info.value.failed_checks == (failing_key,)
        assert len(audit.events) == 1
        assert audit.events[0]["event_type"] == "noca.security.privilege_drift_detected"
        assert audit.events[0]["conn"] is None


def test_verify_privilege_contract_fails_closed_on_empty_row_or_db_error() -> None:
    empty_res = evaluate_privilege_audit_row(None, enforced=True)
    assert empty_res.passed is False
    assert empty_res.failed_checks == ("catalog_query_empty_row",)

    conn = _FakeConnection(error=RuntimeError("catalog unreachable"))
    audit = _FakeAuditService()
    with pytest.raises(NocaPrivilegeContractError) as exc_info:
        verify_noca_db_privilege_contract(
            _FakePools(conn),  # type: ignore[arg-type]
            enforce=True,
            audit_service=audit,
        )
    assert exc_info.value.failed_checks == ("catalog_query_failed",)
    assert len(audit.events) == 1


def test_verify_privilege_contract_local_dev_override_returns_failed_result_without_raising() -> None:
    row = _all_true_row()
    row["is_non_super_noinherit"] = False
    conn = _FakeConnection(row=row)
    res = verify_noca_db_privilege_contract(
        _FakePools(conn),  # type: ignore[arg-type]
        enforce=False,
    )
    assert res.passed is False
    assert res.enforced is False
    assert res.failed_checks == ("is_non_super_noinherit",)


def test_privilege_drift_monitor_latches_fail_closed_and_cannot_restore_readiness() -> None:
    with pytest.raises(ValueError):
        NocaPrivilegeDriftMonitor(_FakePools(_FakeConnection()), interval_seconds=5.0)  # type: ignore[arg-type]

    row = _all_true_row()
    conn = _FakeConnection(row=row)
    audit = _FakeAuditService()
    drift_callbacks: list[tuple[str, ...]] = []

    monitor = NocaPrivilegeDriftMonitor(
        _FakePools(conn),  # type: ignore[arg-type]
        enforce=True,
        interval_seconds=30.0,
        audit_service=audit,
        on_drift_detected=lambda r: drift_callbacks.append(r.failed_checks),
    )

    # Periodic check BEFORE startup check cannot establish readiness
    pre_startup_res = monitor.run_once()
    assert pre_startup_res.passed is True
    assert monitor.is_verified is False

    # Passing startup check establishes readiness
    startup_res = monitor.run_startup_check()
    assert startup_res.passed is True
    assert monitor.is_verified is True
    assert monitor.drift_latched is False
    assert monitor.consecutive_failures == 0

    # Simulate mid-run column ACL drift detected on 30-second periodic tick
    row["no_obs_column_update"] = False
    drift_res = monitor.run_once()
    assert drift_res.passed is False
    assert monitor.is_verified is False
    assert monitor.drift_latched is True
    assert monitor.consecutive_failures == 1
    assert drift_callbacks == [("no_obs_column_update",)]
    assert len(audit.events) == 1

    # Even if ACL reverts to clean on the next 30-second tick, readiness MUST NOT self-restore!
    row["no_obs_column_update"] = True
    later_res = monitor.run_once()
    assert later_res.passed is True
    assert monitor.drift_latched is True
    assert monitor.is_verified is False

    # Even re-running startup check on the same latched monitor cannot clear the latch!
    recheck_res = monitor.run_startup_check()
    assert recheck_res.passed is True
    assert monitor.drift_latched is True
    assert monitor.is_verified is False


def test_privilege_drift_monitor_incomplete_or_failed_startup_latches_permanently() -> None:
    row = _all_true_row()
    row["public_lacks_exec_privs"] = False
    conn = _FakeConnection(row=row)
    monitor = NocaPrivilegeDriftMonitor(
        _FakePools(conn),  # type: ignore[arg-type]
        enforce=True,
        interval_seconds=30.0,
    )
    with pytest.raises(NocaPrivilegeContractError):
        monitor.run_startup_check()
    assert monitor.is_verified is False
    assert monitor.drift_latched is True

    # Fixing the row later cannot restore readiness via periodic run_once()
    row["public_lacks_exec_privs"] = True
    later = monitor.run_once()
    assert later.passed is True
    assert monitor.is_verified is False
    assert monitor.drift_latched is True
