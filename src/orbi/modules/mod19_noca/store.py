"""MOD-19: Authoritative PostgreSQL repository for NOCA targets, sandboxes, executions, and HIL state.

Relies on Migration ``0022_noca_execution_bridge`` and PostgreSQL-enforced partial unique
constraints:
- ``uq_noca_executions_one_active_per_sandbox``
- ``uq_noca_executions_one_active_per_desktop_target``
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Protocol
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod19_noca.errors import (
    NocaConcurrencyConflictError,
    NocaDesktopTargetBusyError,
    NocaKillSwitchInvariantError,
    NocaNotFoundError,
    NocaSandboxBusyError,
)
from orbi.modules.mod19_noca.models import (
    KillSwitchTier,
    NocaDesktopTargetRecord,
    NocaDesktopTargetStatus,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaHilRecord,
    NocaHilRequest,
    NocaHilRequestKind,
    NocaRequestStatus,
    NocaSandboxRecord,
    NocaSandboxStatus,
    OrbiDispatchStatus,
)

SANDBOX_ACTIVE_CONSTRAINT = "uq_noca_executions_one_active_per_sandbox"
DESKTOP_TARGET_ACTIVE_CONSTRAINT = "uq_noca_executions_one_active_per_desktop_target"


class NocaStorePort(Protocol):
    """Repository interface implemented by ``PostgresNocaStore`` (and in-memory test doubles)."""

    def register_desktop_target(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord: ...

    def get_desktop_target(self, desktop_target_id: UUID) -> NocaDesktopTargetRecord | None: ...

    def register_sandbox(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        desktop_target_id: UUID,
        sandbox_name: str,
        agent_runtime: str = "native",
        openshell_workspace: str = "default",
        noca_version_pin: str = "v0.0.2",
        openshell_version_pin: str = "v0.1.4",
        is_lite: bool = False,
        metadata: dict[str, Any] | None = None,
        sandbox_id: UUID | None = None,
    ) -> NocaSandboxRecord: ...

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None: ...

    def create_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        authorization_ref: str,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.STARTING,
        orbi_task_id: UUID | None = None,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        execution_id: UUID | None = None,
    ) -> NocaExecutionRecord: ...

    def activate_queued_execution(
        self,
        execution_id: UUID,
        *,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
    ) -> NocaExecutionRecord: ...

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None: ...

    def update_execution_state(
        self,
        execution_id: UUID,
        *,
        status: NocaExecutionStatus,
        noca_reported_state: str | None = None,
        noca_revision: int | None = None,
        last_event_seq: int | None = None,
        last_event_at: datetime | None = None,
        last_polled_at: datetime | None = None,
        stale_runner_suspected: bool | None = None,
        final_payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        completed_at: datetime | None = None,
    ) -> NocaExecutionRecord: ...

    def update_kill_switch_state(
        self,
        execution_id: UUID,
        *,
        tier: KillSwitchTier,
        evidence: dict[str, Any],
    ) -> NocaExecutionRecord: ...

    def upsert_hil_request(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        request: NocaHilRequest,
        expires_at: datetime | None = None,
    ) -> NocaHilRecord: ...

    def get_hil_request(self, execution_id: UUID, noca_request_id: str) -> NocaHilRecord | None: ...

    def list_hil_requests(self, execution_id: UUID) -> tuple[NocaHilRecord, ...]: ...

    def update_hil_dispatch_state(
        self,
        execution_id: UUID,
        noca_request_id: str,
        *,
        orbi_dispatch_status: OrbiDispatchStatus,
        noca_status: NocaRequestStatus | None = None,
        dispatched_response: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        response_recorded_seq: int | None = None,
        response_consumed_seq: int | None = None,
        superseded_seq: int | None = None,
    ) -> NocaHilRecord: ...


def validate_kill_switch_transition(
    current: KillSwitchTier,
    target: KillSwitchTier,
    evidence: dict[str, Any],
) -> None:
    """Enforce ADR-015 §1 monotonic 3-tier kill-switch verification invariants."""
    if target.rank < current.rank:
        raise NocaKillSwitchInvariantError(
            f"Kill-switch tier cannot regress from {current.value} to {target.value}"
        )
    if target == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED:
        if not evidence.get("noca_stop_confirmed"):
            raise NocaKillSwitchInvariantError(
                "NOCA_TASK_STOP_CONFIRMED requires evidence['noca_stop_confirmed']=True"
            )
    elif target == KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED:
        if current.rank < KillSwitchTier.NOCA_TASK_STOP_CONFIRMED.rank:
            raise NocaKillSwitchInvariantError(
                "CONTROLLER_ACTIVITY_DRAINED requires NOCA_TASK_STOP_CONFIRMED first"
            )
        if not evidence.get("controller_drained_verified"):
            raise NocaKillSwitchInvariantError(
                "CONTROLLER_ACTIVITY_DRAINED requires independent evidence['controller_drained_verified']=True"
            )
    elif target == KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED:
        if current.rank < KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED.rank:
            raise NocaKillSwitchInvariantError(
                "DESKTOP_INPUT_HALT_VERIFIED requires CONTROLLER_ACTIVITY_DRAINED first; "
                "a stopped NOCA task alone NEVER proves desktop input isolation (ADR-015 §1)"
            )
        if not evidence.get("independent_host_halt_verified"):
            raise NocaKillSwitchInvariantError(
                "DESKTOP_INPUT_HALT_VERIFIED requires independent host verification "
                "evidence['independent_host_halt_verified']=True"
            )


def _map_unique_violation(exc: psycopg.errors.UniqueViolation) -> NocaConcurrencyConflictError:
    constraint = (exc.diag.constraint_name or "").strip() if exc.diag else ""
    if constraint == SANDBOX_ACTIVE_CONSTRAINT:
        return NocaSandboxBusyError(
            "Sandbox already has an active NOCA execution (uq_noca_executions_one_active_per_sandbox)"
        )
    if constraint == DESKTOP_TARGET_ACTIVE_CONSTRAINT:
        return NocaDesktopTargetBusyError(
            "Desktop target already has an active NOCA execution on another sandbox "
            "(uq_noca_executions_one_active_per_desktop_target)"
        )
    return NocaConcurrencyConflictError(
        f"Unique constraint violation ({constraint or 'unknown'}): {exc}"
    )


def _row_to_desktop_target(row: dict[str, Any]) -> NocaDesktopTargetRecord:
    return NocaDesktopTargetRecord(
        desktop_target_id=row["desktop_target_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        slug=row["slug"],
        display_name=row["display_name"],
        host_identity=row["host_identity"],
        os_kind=row["os_kind"],
        controller_port=int(row["controller_port"]),
        companion_endpoint=row["companion_endpoint"],
        status=NocaDesktopTargetStatus(row["status"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_sandbox(row: dict[str, Any]) -> NocaSandboxRecord:
    return NocaSandboxRecord(
        sandbox_id=row["sandbox_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        desktop_target_id=row["desktop_target_id"],
        sandbox_name=row["sandbox_name"],
        agent_runtime=row["agent_runtime"],
        openshell_workspace=row["openshell_workspace"],
        noca_version_pin=row["noca_version_pin"],
        openshell_version_pin=row["openshell_version_pin"],
        is_lite=bool(row["is_lite"]),
        status=NocaSandboxStatus(row["status"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_execution(row: dict[str, Any]) -> NocaExecutionRecord:
    return NocaExecutionRecord(
        execution_id=row["execution_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        orbi_task_id=row["orbi_task_id"],
        sandbox_id=row["sandbox_id"],
        desktop_target_id=row["desktop_target_id"],
        noca_task_id=row["noca_task_id"],
        authorization_ref=row["authorization_ref"],
        status=NocaExecutionStatus(row["status"]),
        noca_reported_state=row["noca_reported_state"],
        noca_revision=int(row["noca_revision"]),
        last_event_seq=int(row["last_event_seq"]),
        last_event_at=row["last_event_at"],
        last_polled_at=row["last_polled_at"],
        stale_runner_suspected=bool(row["stale_runner_suspected"]),
        kill_switch_state=KillSwitchTier(row["kill_switch_state"]),
        kill_switch_evidence=dict(row["kill_switch_evidence"] or {}),
        claimed_by_worker_id=row["claimed_by_worker_id"],
        lease_token=row["lease_token"],
        lease_expires_at=row["lease_expires_at"],
        version=int(row["version"]),
        final_payload=dict(row["final_payload"]) if row["final_payload"] is not None else None,
        error_code=row["error_code"],
        error_message=row["error_message"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        completed_at=row["completed_at"],
    )


def _row_to_hil(row: dict[str, Any]) -> NocaHilRecord:
    return NocaHilRecord(
        hil_record_id=row["hil_record_id"],
        execution_id=row["execution_id"],
        tenant_id=row["tenant_id"],
        noca_request_id=row["noca_request_id"],
        request_kind=NocaHilRequestKind(row["request_kind"]),
        question=row["question"],
        approvals_payload=list(row["approvals_payload"] or []),
        noca_status=NocaRequestStatus(row["noca_status"]),
        orbi_dispatch_status=OrbiDispatchStatus(row["orbi_dispatch_status"]),
        dispatched_response=(
            dict(row["dispatched_response"]) if row["dispatched_response"] is not None else None
        ),
        idempotency_key=row["idempotency_key"],
        response_recorded_seq=row["response_recorded_seq"],
        response_consumed_seq=row["response_consumed_seq"],
        superseded_seq=row["superseded_seq"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class PostgresNocaStore:
    """PostgreSQL implementation of ``NocaStorePort`` on ``orbi_app``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def register_desktop_target(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord:
        target_id = desktop_target_id or uuid4()
        normalized_host = host_identity.strip().lower()
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.noca_desktop_targets (
                        desktop_target_id,
                        tenant_id,
                        owner_user_id,
                        slug,
                        display_name,
                        host_identity,
                        os_kind,
                        controller_port,
                        companion_endpoint,
                        metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        target_id,
                        tenant_id,
                        owner_user_id,
                        slug.strip(),
                        display_name.strip(),
                        normalized_host,
                        os_kind.strip().lower(),
                        controller_port,
                        companion_endpoint,
                        Jsonb(metadata or {}),
                    ),
                ).fetchone()
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_desktop_target(row)

    def get_desktop_target(self, desktop_target_id: UUID) -> NocaDesktopTargetRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_desktop_targets WHERE desktop_target_id = %s",
                (desktop_target_id,),
            ).fetchone()
        return _row_to_desktop_target(row) if row is not None else None

    def register_sandbox(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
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
        sid = sandbox_id or uuid4()
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.noca_sandboxes (
                        sandbox_id,
                        tenant_id,
                        owner_user_id,
                        desktop_target_id,
                        sandbox_name,
                        agent_runtime,
                        openshell_workspace,
                        noca_version_pin,
                        openshell_version_pin,
                        is_lite,
                        metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        sid,
                        tenant_id,
                        owner_user_id,
                        desktop_target_id,
                        sandbox_name.strip(),
                        agent_runtime.strip(),
                        openshell_workspace.strip(),
                        noca_version_pin.strip(),
                        openshell_version_pin.strip(),
                        is_lite,
                        Jsonb(metadata or {}),
                    ),
                ).fetchone()
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_sandbox(row)

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_sandboxes WHERE sandbox_id = %s",
                (sandbox_id,),
            ).fetchone()
        return _row_to_sandbox(row) if row is not None else None

    def create_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        authorization_ref: str,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.STARTING,
        orbi_task_id: UUID | None = None,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        execution_id: UUID | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> NocaExecutionRecord:
        eid = execution_id or uuid4()
        params = (
            eid,
            tenant_id,
            owner_user_id,
            orbi_task_id,
            sandbox_id,
            desktop_target_id,
            noca_task_id,
            authorization_ref,
            initial_status.value,
            claimed_by_worker_id,
            lease_token,
            lease_expires_at,
        )
        sql = """
            INSERT INTO orbi_app.noca_executions (
                execution_id,
                tenant_id,
                owner_user_id,
                orbi_task_id,
                sandbox_id,
                desktop_target_id,
                noca_task_id,
                authorization_ref,
                status,
                claimed_by_worker_id,
                lease_token,
                lease_expires_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
        """
        if conn is not None:
            try:
                row = conn.execute(sql, params).fetchone()
            except psycopg.errors.UniqueViolation as exc:
                raise _map_unique_violation(exc) from exc
            assert row is not None
            return _row_to_execution(row)

        with self._pools.app_connection() as owned:
            try:
                row = owned.execute(sql, params).fetchone()
                owned.commit()
            except psycopg.errors.UniqueViolation as exc:
                owned.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                owned.rollback()
                raise
        assert row is not None
        return _row_to_execution(row)

    def activate_queued_execution(
        self,
        execution_id: UUID,
        *,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> NocaExecutionRecord:
        sql = """
            UPDATE orbi_app.noca_executions
            SET status = %s,
                claimed_by_worker_id = %s,
                lease_token = %s,
                lease_expires_at = %s,
                version = version + 1,
                updated_at = now()
            WHERE execution_id = %s
              AND status = 'QUEUED'
            RETURNING *
        """
        params = (
            NocaExecutionStatus.STARTING.value,
            claimed_by_worker_id,
            lease_token,
            lease_expires_at,
            execution_id,
        )
        if conn is not None:
            try:
                row = conn.execute(sql, params).fetchone()
            except psycopg.errors.UniqueViolation as exc:
                raise _map_unique_violation(exc) from exc
            if row is None:
                raise NocaNotFoundError(f"Queued execution {execution_id} not found")
            return _row_to_execution(row)

        with self._pools.app_connection() as owned:
            try:
                row = owned.execute(sql, params).fetchone()
                if row is None:
                    owned.rollback()
                    raise NocaNotFoundError(f"Queued execution {execution_id} not found")
                owned.commit()
            except psycopg.errors.UniqueViolation as exc:
                owned.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                owned.rollback()
                raise
        return _row_to_execution(row)

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %s",
                (execution_id,),
            ).fetchone()
        return _row_to_execution(row) if row is not None else None

    def update_execution_state(
        self,
        execution_id: UUID,
        *,
        status: NocaExecutionStatus,
        noca_reported_state: str | None = None,
        noca_revision: int | None = None,
        last_event_seq: int | None = None,
        last_event_at: datetime | None = None,
        last_polled_at: datetime | None = None,
        stale_runner_suspected: bool | None = None,
        final_payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        completed_at: datetime | None = None,
    ) -> NocaExecutionRecord:
        effective_completed = completed_at
        if effective_completed is None and status.is_terminal:
            effective_completed = datetime.now(timezone.utc)
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET status = %s,
                        noca_reported_state = COALESCE(%s, noca_reported_state),
                        noca_revision = GREATEST(noca_revision, COALESCE(%s, noca_revision)),
                        last_event_seq = GREATEST(last_event_seq, COALESCE(%s, last_event_seq)),
                        last_event_at = COALESCE(%s, last_event_at),
                        last_polled_at = COALESCE(%s, last_polled_at),
                        stale_runner_suspected = COALESCE(%s, stale_runner_suspected),
                        final_payload = COALESCE(%s, final_payload),
                        error_code = COALESCE(%s, error_code),
                        error_message = COALESCE(%s, error_message),
                        completed_at = COALESCE(%s, completed_at),
                        version = version + 1,
                        updated_at = now()
                    WHERE execution_id = %s
                    RETURNING *
                    """,
                    (
                        status.value,
                        noca_reported_state,
                        noca_revision,
                        last_event_seq,
                        last_event_at,
                        last_polled_at,
                        stale_runner_suspected,
                        Jsonb(final_payload) if final_payload is not None else None,
                        error_code,
                        error_message,
                        effective_completed,
                        execution_id,
                    ),
                ).fetchone()
                if row is None:
                    conn.rollback()
                    raise NocaNotFoundError(f"Execution {execution_id} not found")
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        return _row_to_execution(row)

    def update_kill_switch_state(
        self,
        execution_id: UUID,
        *,
        tier: KillSwitchTier,
        evidence: dict[str, Any],
    ) -> NocaExecutionRecord:
        with self._pools.app_connection() as conn:
            try:
                existing = conn.execute(
                    """
                    SELECT kill_switch_state, kill_switch_evidence
                    FROM orbi_app.noca_executions
                    WHERE execution_id = %s
                    FOR UPDATE
                    """,
                    (execution_id,),
                ).fetchone()
                if existing is None:
                    conn.rollback()
                    raise NocaNotFoundError(f"Execution {execution_id} not found")
                current_tier = KillSwitchTier(existing["kill_switch_state"])
                merged_evidence = {**dict(existing["kill_switch_evidence"] or {}), **evidence}
                validate_kill_switch_transition(current_tier, tier, merged_evidence)
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET kill_switch_state = %s,
                        kill_switch_evidence = %s,
                        version = version + 1,
                        updated_at = now()
                    WHERE execution_id = %s
                    RETURNING *
                    """,
                    (tier.value, Jsonb(merged_evidence), execution_id),
                ).fetchone()
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_execution(row)

    def upsert_hil_request(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        request: NocaHilRequest,
        expires_at: datetime | None = None,
    ) -> NocaHilRecord:
        approvals_json = [
            {
                "call_id": c.call_id,
                "tool": c.tool,
                "args": c.args,
                "step_id": c.step_id,
                "profile": c.profile,
                **({"coordinate_scale": c.coordinate_scale} if c.coordinate_scale is not None else {}),
            }
            for c in request.approvals
        ]
        default_orbi_status = (
            OrbiDispatchStatus.SUPERSEDED
            if request.noca_status == NocaRequestStatus.SUPERSEDED
            else OrbiDispatchStatus.CONSUMED_CONFIRMED
            if request.noca_status == NocaRequestStatus.CONSUMED
            else OrbiDispatchStatus.ANSWERED_CONFIRMED
            if request.noca_status == NocaRequestStatus.ANSWERED
            else OrbiDispatchStatus.PENDING
        )
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.noca_hil_requests (
                        hil_record_id,
                        execution_id,
                        tenant_id,
                        noca_request_id,
                        request_kind,
                        question,
                        approvals_payload,
                        noca_status,
                        orbi_dispatch_status,
                        dispatched_response,
                        expires_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (execution_id, noca_request_id)
                    DO UPDATE SET
                        noca_status = EXCLUDED.noca_status,
                        orbi_dispatch_status = CASE
                            WHEN EXCLUDED.noca_status = 'superseded' THEN 'SUPERSEDED'
                            WHEN EXCLUDED.noca_status = 'consumed' THEN 'CONSUMED_CONFIRMED'
                            WHEN orbi_app.noca_hil_requests.orbi_dispatch_status = 'EXPIRED_ESCALATED'
                                AND EXCLUDED.noca_status = 'pending'
                                THEN 'EXPIRED_ESCALATED'
                            ELSE orbi_app.noca_hil_requests.orbi_dispatch_status
                        END,
                        dispatched_response = COALESCE(
                            EXCLUDED.dispatched_response,
                            orbi_app.noca_hil_requests.dispatched_response
                        ),
                        updated_at = now()
                    RETURNING *
                    """,
                    (
                        uuid4(),
                        execution_id,
                        tenant_id,
                        request.request_id,
                        request.request_kind.value,
                        request.question,
                        Jsonb(approvals_json),
                        request.noca_status.value,
                        default_orbi_status.value,
                        Jsonb(request.response) if request.response is not None else None,
                        expires_at,
                    ),
                ).fetchone()
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_hil(row)

    def get_hil_request(self, execution_id: UUID, noca_request_id: str) -> NocaHilRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_app.noca_hil_requests
                WHERE execution_id = %s AND noca_request_id = %s
                """,
                (execution_id, noca_request_id),
            ).fetchone()
        return _row_to_hil(row) if row is not None else None

    def list_hil_requests(self, execution_id: UUID) -> tuple[NocaHilRecord, ...]:
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM orbi_app.noca_hil_requests
                WHERE execution_id = %s
                ORDER BY created_at ASC, noca_request_id ASC
                """,
                (execution_id,),
            ).fetchall()
        return tuple(_row_to_hil(r) for r in rows)

    def update_hil_dispatch_state(
        self,
        execution_id: UUID,
        noca_request_id: str,
        *,
        orbi_dispatch_status: OrbiDispatchStatus,
        noca_status: NocaRequestStatus | None = None,
        dispatched_response: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        response_recorded_seq: int | None = None,
        response_consumed_seq: int | None = None,
        superseded_seq: int | None = None,
    ) -> NocaHilRecord:
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_hil_requests
                    SET orbi_dispatch_status = %s,
                        noca_status = COALESCE(%s, noca_status),
                        dispatched_response = COALESCE(%s, dispatched_response),
                        idempotency_key = COALESCE(%s, idempotency_key),
                        response_recorded_seq = COALESCE(%s, response_recorded_seq),
                        response_consumed_seq = COALESCE(%s, response_consumed_seq),
                        superseded_seq = COALESCE(%s, superseded_seq),
                        updated_at = now()
                    WHERE execution_id = %s AND noca_request_id = %s
                    RETURNING *
                    """,
                    (
                        orbi_dispatch_status.value,
                        noca_status.value if noca_status is not None else None,
                        Jsonb(dispatched_response) if dispatched_response is not None else None,
                        idempotency_key,
                        response_recorded_seq,
                        response_consumed_seq,
                        superseded_seq,
                        execution_id,
                        noca_request_id,
                    ),
                ).fetchone()
                if row is None:
                    conn.rollback()
                    raise NocaNotFoundError(
                        f"HIL request {noca_request_id!r} for execution {execution_id} not found"
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return _row_to_hil(row)
