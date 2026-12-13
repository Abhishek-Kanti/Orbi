"""MOD-10 M6.7 Stage 5 (Increment 2): Commit-safe resumable rebuild coordinator and atomic cutover.

Implements the M6.7 v5 three-barrier + atomic cutover handshake strictly over the existing
``orbi_memory.memory_projection_builds`` and ``orbi_memory.memory_projection_targets`` schema:
- Monotonic fresh generation allocation: ``G_new = max_observed_gen(all 5 sources) + 1``
  (never reuses or resurrects historical, cancelled, failed, or decommissioned generations).
- Preserves existing ``serving_generation_id = G_old`` throughout the rebuild so live serving
  remains uninterrupted until atomic cutover.
- Non-blocking ``xid8`` Barrier A (post-registration visibility) & Barrier C (post-snapshot
  in-flight commit drain) via ``pg_current_snapshot()`` / ``pg_snapshot_xmin`` / ``pg_snapshot_xmax``
  (zero table locks on ``memory_units``).
- Lease-fenced resumable chunked keyset snapshotting (zero DB locks during adapter I/O;
  durable cursor checkpoints fenced by ``(build_id, lease_token, claimed_by_worker_id)``).
- Generation-scoped outbox catch-up delegated to ``GraphProjectionSyncWorker``.
- Off-lock canonical digest parity & tombstone-absence verification.
- Atomic cutover TX (``SET LOCAL lock_timeout = '5s'``, ``L3.5 EXCLUSIVE -> L4 FOR UPDATE ->
  L5 FOR UPDATE (lease_token) -> L7 count == 0``), bounded micro-catch-up retries
  (``max_cutover_attempts = 5``), and safe retention of ``G_old`` in the 5-source deletion
  barrier until Stage 4 decommissioning completes.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID, uuid4

import psycopg

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService
from orbi.modules.mod10_memory.errors import (
    LeaseBudgetExceededError,
    MemoryAuthorizationError,
    MemoryNotFoundError,
    MemoryProjectionRebuildError,
)
from orbi.modules.mod10_memory.graph_projection_worker import GraphProjectionSyncWorker
from orbi.modules.mod10_memory.ports import DerivedGraphProjectionSyncPort
from orbi.modules.mod10_memory.projection_decommission import (
    GlobalProjectionOperatorAuthGuard,
    GlobalProjectionOperatorCapability,
    _INCOMPLETE_OP_STATUSES,
    _validate_projection_name,
)
from orbi.modules.mod10_memory.projection_diagnostics import (
    format_projection_error,
    sanitize_projection_diagnostic_text,
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.store import (
    MemoryFoundationStore,
    _IN_PROGRESS_BUILD_STATUSES,
    _MAX_PG_BIGINT,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
    _parse_audit_generation_id,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory.projection_rebuild")

PostCutoverTargetStatus = Literal["SHADOW", "ACTIVE"]

_BUILD_COLUMNS = """
    build_id,
    projection_name,
    generation_id,
    tenant_id,
    status,
    barrier_a_xmax,
    barrier_c_xmax,
    cursor_tenant_id,
    cursor_memory_unit_id,
    units_scanned,
    units_projected,
    cutover_attempts,
    claimed_by_worker_id,
    lease_token,
    locked_until,
    last_error,
    started_at,
    completed_at,
    updated_at
"""


@dataclass(frozen=True)
class ProjectionBuildRecord:
    """Durable build state row from ``orbi_memory.memory_projection_builds``."""

    build_id: UUID
    projection_name: str
    generation_id: int
    tenant_id: UUID | None
    status: str
    barrier_a_xmax: int | None
    barrier_c_xmax: int | None
    cursor_tenant_id: UUID | None
    cursor_memory_unit_id: UUID | None
    units_scanned: int
    units_projected: int
    cutover_attempts: int
    claimed_by_worker_id: str | None
    lease_token: UUID | None
    locked_until: datetime | None
    last_error: str | None
    started_at: datetime
    completed_at: datetime | None
    updated_at: datetime


@dataclass(frozen=True)
class RebuildStepResult:
    """Outcome of advancing one rebuild lease/step."""

    build_id: UUID
    projection_name: str
    generation_id: int
    status: str
    units_scanned_delta: int = 0
    units_projected_delta: int = 0
    cutover_completed: bool = False
    cutover_attempts: int = 0
    stale_lease: bool = False
    last_error: str | None = None


def _row_to_build(row: Mapping[str, Any]) -> ProjectionBuildRecord:
    return ProjectionBuildRecord(
        build_id=row["build_id"],
        projection_name=str(row["projection_name"]),
        generation_id=int(row["generation_id"]),
        tenant_id=row.get("tenant_id"),
        status=str(row["status"]),
        barrier_a_xmax=(
            int(row["barrier_a_xmax"]) if row.get("barrier_a_xmax") is not None else None
        ),
        barrier_c_xmax=(
            int(row["barrier_c_xmax"]) if row.get("barrier_c_xmax") is not None else None
        ),
        cursor_tenant_id=row.get("cursor_tenant_id"),
        cursor_memory_unit_id=row.get("cursor_memory_unit_id"),
        units_scanned=int(row.get("units_scanned") or 0),
        units_projected=int(row.get("units_projected") or 0),
        cutover_attempts=int(row.get("cutover_attempts") or 0),
        claimed_by_worker_id=row.get("claimed_by_worker_id"),
        lease_token=row.get("lease_token"),
        locked_until=row.get("locked_until"),
        last_error=row.get("last_error"),
        started_at=row["started_at"],
        completed_at=row.get("completed_at"),
        updated_at=row["updated_at"],
    )


def _compute_next_monotonic_generation(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    projection_name: str,
    target_row: Mapping[str, Any],
) -> int:
    """Compute ``max_observed_gen + 1`` across targets, builds, decomm ops, receipts, outbox, and audits under L3.5 EXCL."""
    sql_row = conn.execute(
        """
        SELECT GREATEST(
            COALESCE(%s::bigint, 0),
            COALESCE(%s::bigint, 0),
            COALESCE((SELECT MAX(generation_id) FROM orbi_memory.memory_projection_builds WHERE projection_name = %s), 0),
            COALESCE((SELECT MAX(generation_id) FROM orbi_memory.memory_projection_decommission_ops WHERE projection_name = %s), 0),
            COALESCE((SELECT MAX(generation_id) FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s), 0),
            COALESCE((
                SELECT MAX(generation_id)
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND generation_id IS NOT NULL
            ), 0)
        ) AS max_gen
        """,
        (
            int(target_row.get("active_generation_id") or 0),
            int(target_row.get("serving_generation_id") or 0),
            projection_name,
            projection_name,
            projection_name,
            projection_name,
        ),
    ).fetchone()
    max_gen = int(sql_row["max_gen"]) if sql_row is not None else 0

    audit_rows = conn.execute(
        """
        SELECT details
        FROM orbi_app.audit_events
        WHERE event_type LIKE 'memory.projection.%%'
          AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
        """,
        (projection_name,),
    ).fetchall()
    for arow in audit_rows:
        dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
        for key in ("generation_id", "destroyed_through_generation_id"):
            if key in dmap:
                parsed_g, err_g = _parse_audit_generation_id(dmap.get(key), allow_zero=True)
                if err_g is None and parsed_g is not None and parsed_g > max_gen:
                    max_gen = parsed_g

    if max_gen >= _MAX_PG_BIGINT:
        raise MemoryProjectionRebuildError(
            f"Generation ID exhausted PostgreSQL BIGINT range for {projection_name!r}",
            code="GENERATION_ID_OVERFLOW",
            retryable=False,
        )
    return max_gen + 1


def _restored_target_status_for_aborted_build(target_row: Mapping[str, Any]) -> str:
    """Return safe target status when a rebuild is cancelled or fails without cutover."""
    if target_row.get("serving_generation_id") is not None:
        return "SHADOW"
    if target_row.get("decommission_proof") is not None:
        return "DISABLED"
    return "DRAINING"


class ProjectionRebuildCoordinator:
    """Resumable, lease-fenced rebuild coordinator with Barrier A/C and atomic cutover handshake."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        worker: GraphProjectionSyncWorker,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        hmac_secret: str,
        lease_ttl_seconds: float = 30.0,
        adapter_timeout_seconds: float = 5.0,
        barrier_timeout_seconds: float = 30.0,
        barrier_poll_interval_seconds: float = 0.05,
        snapshot_batch_size: int = 100,
        catchup_batch_size: int = 50,
        max_catchup_drain_rounds: int = 100,
        max_cutover_attempts: int = 5,
        cutover_lock_timeout_ms: int = 5000,
        # Deterministic test hooks (strictly None in production):
        on_after_snapshot_chunk: Callable[[UUID, int], None] | None = None,
        on_before_cutover_lock: Callable[[UUID], None] | None = None,
        on_after_cutover_lock: Callable[[UUID], None] | None = None,
        on_before_l35_lock: Callable[[], None] | None = None,
        on_before_l8_insert: Callable[[], None] | None = None,
        on_after_l8_insert: Callable[[], None] | None = None,
    ) -> None:
        if lease_ttl_seconds <= 0.0:
            raise ValueError("lease_ttl_seconds must be > 0")
        if adapter_timeout_seconds <= 0.0:
            raise ValueError("adapter_timeout_seconds must be > 0")
        if barrier_timeout_seconds <= 0.0:
            raise ValueError("barrier_timeout_seconds must be > 0")
        if barrier_poll_interval_seconds <= 0.0:
            raise ValueError("barrier_poll_interval_seconds must be > 0")
        if snapshot_batch_size < 1:
            raise ValueError("snapshot_batch_size must be >= 1")
        if catchup_batch_size < 1:
            raise ValueError("catchup_batch_size must be >= 1")
        if max_catchup_drain_rounds < 1:
            raise ValueError("max_catchup_drain_rounds must be >= 1")
        if max_cutover_attempts < 1:
            raise ValueError("max_cutover_attempts must be >= 1")
        if cutover_lock_timeout_ms < 100:
            raise ValueError("cutover_lock_timeout_ms must be >= 100")

        self._pools = pools
        self._store = store
        self._worker = worker
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._adapters: dict[str, DerivedGraphProjectionSyncPort] = (
            dict(adapters) if adapters else {}
        )
        self._auth_guard = GlobalProjectionOperatorAuthGuard(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            hmac_secret=hmac_secret,
            denial_event_type="memory.rebuild.denied",
        )
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._adapter_timeout_seconds = float(adapter_timeout_seconds)
        self._barrier_timeout_seconds = float(barrier_timeout_seconds)
        self._barrier_poll_interval_seconds = float(barrier_poll_interval_seconds)
        self._snapshot_batch_size = int(snapshot_batch_size)
        self._catchup_batch_size = int(catchup_batch_size)
        self._max_catchup_drain_rounds = int(max_catchup_drain_rounds)
        self._max_cutover_attempts = int(max_cutover_attempts)
        self._cutover_lock_timeout_ms = int(cutover_lock_timeout_ms)
        self._on_after_snapshot_chunk = on_after_snapshot_chunk
        self._on_before_cutover_lock = on_before_cutover_lock
        self._on_after_cutover_lock = on_after_cutover_lock
        self._on_before_l35_lock = on_before_l35_lock
        self._on_before_l8_insert = on_before_l8_insert
        self._on_after_l8_insert = on_after_l8_insert

    # ------------------------------------------------------------------
    # Read / Inspection Helpers
    # ------------------------------------------------------------------

    def get_build(self, *, build_id: UUID) -> ProjectionBuildRecord | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_BUILD_COLUMNS}
                FROM orbi_memory.memory_projection_builds
                WHERE build_id = %s
                """,
                (build_id,),
            ).fetchone()
        return _row_to_build(row) if row is not None else None

    def list_active_builds(
        self,
        *,
        projection_name: str | None = None,
        limit: int = 50,
    ) -> tuple[ProjectionBuildRecord, ...]:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        clauses = ["status = ANY(%s)"]
        params: list[Any] = [list(_IN_PROGRESS_BUILD_STATUSES)]
        if projection_name is not None:
            clauses.append("projection_name = %s")
            params.append(_validate_projection_name(projection_name))
        params.append(int(limit))
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_BUILD_COLUMNS}
                FROM orbi_memory.memory_projection_builds
                WHERE {" AND ".join(clauses)}
                ORDER BY started_at ASC, build_id ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()
        return tuple(_row_to_build(r) for r in rows)

    def _require_healthy_adapter(self, projection_name: str) -> DerivedGraphProjectionSyncPort:
        adapter = self._adapters.get(projection_name)
        if adapter is None:
            raise MemoryProjectionRebuildError(
                f"No derived graph adapter registered for {projection_name!r}",
                code="NO_ADAPTER_REGISTERED",
                retryable=False,
            )
        try:
            ok = bool(adapter.healthcheck(timeout_seconds=self._adapter_timeout_seconds))
        except Exception as exc:
            raise MemoryProjectionRebuildError(
                f"Adapter healthcheck failed for {projection_name!r}: {type(exc).__name__}",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            ) from exc
        if not ok:
            raise MemoryProjectionRebuildError(
                f"Adapter for {projection_name!r} is unhealthy",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            )
        return adapter

    # ------------------------------------------------------------------
    # Authorized Start & Cancel API (Global Platform Operator)
    # ------------------------------------------------------------------

    def start_projection_rebuild(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        tenant_id: UUID | None = None,
    ) -> ProjectionBuildRecord:
        """Allocate a fresh monotonic generation ``G_new`` and persist an ``INITIALIZING`` build.

        Global projection targets span all tenants; ``tenant_id`` must be ``None``.
        Preserves existing ``active_generation_id`` and ``serving_generation_id`` untouched while
        ``G_new`` snapshots, catches up via in-progress build fan-out, verifies, and cuts over
        atomically.
        """
        if tenant_id is not None:
            raise MemoryProjectionRebuildError(
                "Tenant-scoped rebuilds are unsupported for global projection targets; pass tenant_id=None",
                code="TENANT_SCOPED_REBUILD_UNSUPPORTED",
                retryable=False,
            )

        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="START_PROJECTION_REBUILD",
            expected_projection_name=projection_name,
            expected_generation_id=None,
            expected_op_id=None,
        )
        self._require_healthy_adapter(pname)

        if self._on_before_l35_lock is not None:
            self._on_before_l35_lock()

        denial_reason_code: str | None = None
        try:
            with self._pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                    ),
                )
                if not self._auth_guard.require_pg_active_platform_operator(
                    conn, user_id=capability.operator_user_id
                ):
                    denial_reason_code = "PG_PLATFORM_OPERATOR_DENIED"
                    raise MemoryAuthorizationError(
                        f"User {capability.operator_user_id} is not an active PostgreSQL platform operator"
                    )

                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommissioned_at, decommission_proof, last_verified_at, created_at, updated_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")

                # P1-2: Preserve Stage 4 ENTIRE_PROJECTION_DESTROYED break-glass permanence!
                # Rebuilding the same projection_name would invalidate anti-reuse guards for
                # previously cleared historical generations & NULL-generation outbox blockers.
                entire_bg = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_app.audit_events
                    WHERE event_type = 'memory.projection.decommissioned_entire_projection_break_glass'
                      AND outcome = 'SUCCESS'
                      AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
                      AND details ->> 'scope' = 'ENTIRE_PROJECTION_DESTROYED'
                      AND created_at >= %s
                    LIMIT 1
                    """,
                    (pname, target_row["created_at"]),
                ).fetchone()
                if entire_bg is not None:
                    raise MemoryProjectionRebuildError(
                        f"Projection target {pname!r} was permanently destroyed via ENTIRE_PROJECTION_DESTROYED "
                        "break-glass; register a new projection_name instead of rebuilding",
                        code="PROJECTION_DESTROYED_BY_BREAK_GLASS",
                        retryable=False,
                    )

                open_decomm = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE projection_name = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, list(_INCOMPLETE_OP_STATUSES)),
                ).fetchone()
                if open_decomm is not None:
                    raise MemoryProjectionRebuildError(
                        f"Cannot start rebuild for {pname!r} while a decommission operation is in progress",
                        code="DECOMMISSION_IN_PROGRESS",
                        retryable=True,
                    )

                existing_build = conn.execute(
                    """
                    SELECT build_id, generation_id, status
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                ).fetchone()
                if existing_build is not None:
                    raise MemoryProjectionRebuildError(
                        f"Rebuild already in progress for {pname!r} "
                        f"(build_id={existing_build['build_id']}, gen={existing_build['generation_id']})",
                        code="REBUILD_ALREADY_IN_PROGRESS",
                        retryable=True,
                        build_id=str(existing_build["build_id"]),
                    )

                gen_new = _compute_next_monotonic_generation(
                    conn, projection_name=pname, target_row=target_row
                )

                denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                db_now_2 = self._auth_guard.consume_global_capability_with_dual_clock_check(
                    conn,
                    capability=capability,
                    on_before_l8_insert=self._on_before_l8_insert,
                    on_after_l8_insert=self._on_after_l8_insert,
                )
                denial_reason_code = None

                audit_ts = self._auth_guard.compute_strict_post_evidence_audit_ts(
                    conn,
                    projection_name=pname,
                    generation_id=gen_new,
                    target_row=target_row,
                    extra_timestamps=(db_now_2,),
                )

                prior_serving = target_row.get("serving_generation_id")
                prior_active = int(target_row.get("active_generation_id") or 0)
                # Keep active_generation_id, serving_generation_id, and any prior decommission_proof
                # untouched until atomic cutover; producers fan out to G_new via the in-progress build row.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = 'REBUILDING',
                        updated_at = %s
                    WHERE projection_name = %s
                    """,
                    (db_now_2, pname),
                )

                build_id = uuid4()
                inserted = conn.execute(
                    f"""
                    INSERT INTO orbi_memory.memory_projection_builds (
                        build_id,
                        projection_name,
                        generation_id,
                        tenant_id,
                        status,
                        started_at,
                        updated_at
                    )
                    VALUES (%s, %s, %s, NULL, 'INITIALIZING', %s, %s)
                    RETURNING {_BUILD_COLUMNS}
                    """,
                    (build_id, pname, gen_new, db_now_2, db_now_2),
                ).fetchone()
                assert inserted is not None

                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.projection.rebuild_started",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "generation_id": str(gen_new),
                        "build_id": str(build_id),
                        "prior_active_generation_id": prior_active,
                        "prior_serving_generation_id": prior_serving,
                        "target_created_at": target_row["created_at"].isoformat(),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
                build_record = _row_to_build(inserted)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="START_PROJECTION_REBUILD",
                projection_name=pname,
                generation_id=None,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.projection.rebuild_started",
            f"Started projection rebuild ({pname!r}, gen={build_record.generation_id})",
            module="MOD-10",
            correlation_id=capability.correlation_id,
            metadata={
                "projection_name": pname,
                "generation_id": build_record.generation_id,
                "build_id": str(build_record.build_id),
            },
        )
        return build_record

    def cancel_projection_rebuild(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        build_id: UUID | None = None,
    ) -> ProjectionBuildRecord:
        """Cancel an in-progress rebuild without dropping its generation from deletion barriers."""
        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="CANCEL_PROJECTION_REBUILD",
            expected_projection_name=projection_name,
            expected_generation_id=None,
            expected_op_id=None,
        )

        if self._on_before_l35_lock is not None:
            self._on_before_l35_lock()

        denial_reason_code: str | None = None
        try:
            with self._pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                    ),
                )
                if not self._auth_guard.require_pg_active_platform_operator(
                    conn, user_id=capability.operator_user_id
                ):
                    denial_reason_code = "PG_PLATFORM_OPERATOR_DENIED"
                    raise MemoryAuthorizationError(
                        f"User {capability.operator_user_id} is not an active PostgreSQL platform operator"
                    )

                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommission_proof, created_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")

                if build_id is not None:
                    b_row = conn.execute(
                        f"""
                        SELECT {_BUILD_COLUMNS}
                        FROM orbi_memory.memory_projection_builds
                        WHERE build_id = %s
                          AND projection_name = %s
                          AND status = ANY(%s)
                        FOR UPDATE
                        """,
                        (build_id, pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                    ).fetchone()
                else:
                    b_row = conn.execute(
                        f"""
                        SELECT {_BUILD_COLUMNS}
                        FROM orbi_memory.memory_projection_builds
                        WHERE projection_name = %s
                          AND status = ANY(%s)
                        ORDER BY started_at DESC
                        LIMIT 1
                        FOR UPDATE
                        """,
                        (pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                    ).fetchone()
                if b_row is None:
                    raise MemoryProjectionRebuildError(
                        f"No active in-progress rebuild found for {pname!r}",
                        code="NO_ACTIVE_BUILD",
                        retryable=False,
                    )

                denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                db_now_2 = self._auth_guard.consume_global_capability_with_dual_clock_check(
                    conn,
                    capability=capability,
                    on_before_l8_insert=self._on_before_l8_insert,
                    on_after_l8_insert=self._on_after_l8_insert,
                )
                denial_reason_code = None

                cancelled = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_builds
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        completed_at = %s,
                        last_error = 'CANCELLED_BY_OPERATOR',
                        updated_at = %s
                    WHERE build_id = %s
                    RETURNING {_BUILD_COLUMNS}
                    """,
                    (db_now_2, db_now_2, b_row["build_id"]),
                ).fetchone()
                assert cancelled is not None

                # Restore safe target status: preserve G_old in SHADOW if still serving,
                # DISABLED if target retains prior decommission_proof, else DRAINING.
                # active_generation_id was never bumped early, so cancelled G_new stops receiving writes!
                next_target_status = _restored_target_status_for_aborted_build(target_row)
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = %s,
                        updated_at = %s
                    WHERE projection_name = %s
                    """,
                    (next_target_status, db_now_2, pname),
                )

                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=b_row.get("tenant_id"),
                    event_type="memory.rebuild.cancelled",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "build_id": str(b_row["build_id"]),
                        "generation_id": int(b_row["generation_id"]),
                        "restored_target_status": next_target_status,
                        "serving_generation_id": target_row.get("serving_generation_id"),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=db_now_2,
                )
                return _row_to_build(cancelled)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="CANCEL_PROJECTION_REBUILD",
                projection_name=pname,
                generation_id=None,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

    # ------------------------------------------------------------------
    # Lease Acquisition, Fencing & Resumable Step Execution
    # ------------------------------------------------------------------

    def claim_build_lease(
        self,
        *,
        build_id: UUID,
        worker_id: str,
        lease_ttl_seconds: float | None = None,
    ) -> ProjectionBuildRecord | None:
        """Acquire or reclaim an expired lease on an in-progress build with a fresh ``lease_token``."""
        ttl = float(lease_ttl_seconds if lease_ttl_seconds is not None else self._lease_ttl_seconds)
        if ttl <= 0.0:
            raise ValueError("lease_ttl_seconds must be > 0")
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                WITH target AS (
                    SELECT build_id
                    FROM orbi_memory.memory_projection_builds
                    WHERE build_id = %s
                      AND status = ANY(%s)
                      AND (locked_until IS NULL OR locked_until <= clock_timestamp())
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_memory.memory_projection_builds b
                SET claimed_by_worker_id = %s,
                    lease_token = gen_random_uuid(),
                    locked_until = clock_timestamp() + (%s::double precision * interval '1 second'),
                    updated_at = clock_timestamp()
                FROM target
                WHERE b.build_id = target.build_id
                RETURNING b.build_id,
                          b.projection_name,
                          b.generation_id,
                          b.tenant_id,
                          b.status,
                          b.barrier_a_xmax,
                          b.barrier_c_xmax,
                          b.cursor_tenant_id,
                          b.cursor_memory_unit_id,
                          b.units_scanned,
                          b.units_projected,
                          b.cutover_attempts,
                          b.claimed_by_worker_id,
                          b.lease_token,
                          b.locked_until,
                          b.last_error,
                          b.started_at,
                          b.completed_at,
                          b.updated_at
                """,
                (build_id, list(_IN_PROGRESS_BUILD_STATUSES), worker_id, ttl),
            ).fetchone()
        return _row_to_build(row) if row is not None else None

    def _fenced_transition(
        self,
        *,
        build_id: UUID,
        lease_token: UUID,
        worker_id: str,
        expected_status: str,
        new_status: str,
        barrier_a_xmax: int | None = None,
        barrier_c_xmax: int | None = None,
        capture_barrier_a_xid: bool = False,
        capture_barrier_c_xid: bool = False,
        cursor_tenant_id: UUID | None = None,
        cursor_memory_unit_id: UUID | None = None,
        update_cursor: bool = False,
        units_scanned_delta: int = 0,
        units_projected_delta: int = 0,
        last_error: str | None = None,
        release_lease: bool = False,
        mark_completed: bool = False,
        lease_ttl_seconds: float | None = None,
    ) -> ProjectionBuildRecord | None:
        ttl = float(lease_ttl_seconds if lease_ttl_seconds is not None else self._lease_ttl_seconds)
        sanitized_err = sanitize_projection_diagnostic_text(last_error) if last_error else None
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_projection_builds
                SET status = %s,
                    barrier_a_xmax = CASE
                        WHEN %s THEN COALESCE(barrier_a_xmax, pg_current_xact_id()::text::bigint)
                        ELSE COALESCE(%s, barrier_a_xmax)
                    END,
                    barrier_c_xmax = CASE
                        WHEN %s THEN COALESCE(barrier_c_xmax, pg_current_xact_id()::text::bigint)
                        ELSE COALESCE(%s, barrier_c_xmax)
                    END,
                    cursor_tenant_id = CASE WHEN %s THEN %s ELSE cursor_tenant_id END,
                    cursor_memory_unit_id = CASE WHEN %s THEN %s ELSE cursor_memory_unit_id END,
                    units_scanned = units_scanned + %s,
                    units_projected = units_projected + %s,
                    last_error = %s,
                    claimed_by_worker_id = CASE WHEN %s THEN NULL ELSE claimed_by_worker_id END,
                    lease_token = CASE WHEN %s THEN NULL ELSE lease_token END,
                    locked_until = CASE
                        WHEN %s THEN NULL
                        ELSE clock_timestamp() + (%s::double precision * interval '1 second')
                    END,
                    completed_at = CASE WHEN %s THEN COALESCE(completed_at, clock_timestamp()) ELSE completed_at END,
                    updated_at = clock_timestamp()
                WHERE build_id = %s
                  AND status = %s
                  AND lease_token = %s
                  AND claimed_by_worker_id = %s
                RETURNING {_BUILD_COLUMNS}
                """,
                (
                    new_status,
                    bool(capture_barrier_a_xid),
                    barrier_a_xmax,
                    bool(capture_barrier_c_xid),
                    barrier_c_xmax,
                    bool(update_cursor),
                    cursor_tenant_id,
                    bool(update_cursor),
                    cursor_memory_unit_id,
                    int(units_scanned_delta),
                    int(units_projected_delta),
                    sanitized_err,
                    bool(release_lease),
                    bool(release_lease),
                    bool(release_lease),
                    ttl,
                    bool(mark_completed),
                    build_id,
                    expected_status,
                    lease_token,
                    worker_id,
                ),
            ).fetchone()
        return _row_to_build(row) if row is not None else None

    def _fail_build_and_restore_target_tx(
        self,
        *,
        build_id: UUID,
        projection_name: str,
        lease_token: UUID,
        worker_id: str,
        expected_status: str,
        last_error: str,
    ) -> ProjectionBuildRecord | None:
        """Atomically transition a build to ``FAILED`` and restore target status under ``L3.5 EXCL -> L4 -> L5``."""
        sanitized_err = sanitize_projection_diagnostic_text(last_error)
        with self._pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s, %s)",
                (
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                ),
            )
            target_row = conn.execute(
                """
                SELECT projection_name, status, active_generation_id, serving_generation_id, decommission_proof
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR UPDATE
                """,
                (projection_name,),
            ).fetchone()
            failed_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_projection_builds
                SET status = 'FAILED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = %s,
                    completed_at = COALESCE(completed_at, clock_timestamp()),
                    updated_at = clock_timestamp()
                WHERE build_id = %s
                  AND status = %s
                  AND lease_token = %s
                  AND claimed_by_worker_id = %s
                RETURNING {_BUILD_COLUMNS}
                """,
                (sanitized_err, build_id, expected_status, lease_token, worker_id),
            ).fetchone()
            if failed_row is None:
                return None
            if target_row is not None and str(target_row["status"]) == "REBUILDING":
                next_target_status = _restored_target_status_for_aborted_build(target_row)
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = %s,
                        updated_at = clock_timestamp()
                    WHERE projection_name = %s
                    """,
                    (next_target_status, projection_name),
                )
        return _row_to_build(failed_row)

    def _wait_xid8_barrier(self, *, target_xmax: int, timeout_seconds: float) -> bool:
        """Non-blocking ``xid8`` snapshot visibility wait: returns True once ``xmin >= target_xmax``."""
        deadline = time.monotonic() + float(timeout_seconds)
        while True:
            with self._pools.memory_connection() as conn:
                row = conn.execute(
                    "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint AS cur_xmin"
                ).fetchone()
            assert row is not None
            if int(row["cur_xmin"]) >= int(target_xmax):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False
            time.sleep(min(self._barrier_poll_interval_seconds, remaining))

    def _capture_current_snapshot_xmax(self) -> int:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                "SELECT pg_current_xact_id()::text::bigint AS snap_xid"
            ).fetchone()
        assert row is not None
        return int(row["snap_xid"])

    def run_build_to_completion(
        self,
        *,
        build_id: UUID,
        worker_id: str = "mod10-rebuild-worker",
        post_cutover_status: PostCutoverTargetStatus = "SHADOW",
        lease_ttl_seconds: float | None = None,
        max_snapshot_chunks: int | None = None,
        correlation_id: UUID | None = None,
    ) -> RebuildStepResult:
        """Claim a build lease and drive it through Barrier A -> Snapshot -> Barrier C -> Catch-Up -> Verify -> Cutover."""
        if post_cutover_status not in ("SHADOW", "ACTIVE"):
            raise ValueError("post_cutover_status must be 'SHADOW' or 'ACTIVE'")
        ttl = float(lease_ttl_seconds if lease_ttl_seconds is not None else self._lease_ttl_seconds)
        corr_id = correlation_id or uuid4()

        claimed = self.claim_build_lease(
            build_id=build_id,
            worker_id=worker_id,
            lease_ttl_seconds=ttl,
        )
        if claimed is None:
            existing = self.get_build(build_id=build_id)
            if existing is None:
                raise MemoryNotFoundError(f"Unknown build_id: {build_id}")
            return RebuildStepResult(
                build_id=existing.build_id,
                projection_name=existing.projection_name,
                generation_id=existing.generation_id,
                status=existing.status,
                cutover_completed=(existing.status == "READY"),
                cutover_attempts=existing.cutover_attempts,
                stale_lease=(existing.status in _IN_PROGRESS_BUILD_STATUSES),
                last_error=existing.last_error,
            )

        return self._drive_claimed_build(
            build=claimed,
            worker_id=worker_id,
            post_cutover_status=post_cutover_status,
            lease_ttl_seconds=ttl,
            max_snapshot_chunks=max_snapshot_chunks,
            correlation_id=corr_id,
        )

    def _drive_claimed_build(
        self,
        *,
        build: ProjectionBuildRecord,
        worker_id: str,
        post_cutover_status: PostCutoverTargetStatus,
        lease_ttl_seconds: float,
        max_snapshot_chunks: int | None,
        correlation_id: UUID,
    ) -> RebuildStepResult:
        assert build.lease_token is not None
        lease_token = build.lease_token
        pname = build.projection_name
        gen_id = build.generation_id
        scanned_delta = 0
        projected_delta = 0
        lease_deadline = time.monotonic() + lease_ttl_seconds

        adapter = self._adapters.get(pname)
        if adapter is None:
            self._fenced_transition(
                build_id=build.build_id,
                lease_token=lease_token,
                worker_id=worker_id,
                expected_status=build.status,
                new_status=build.status,
                last_error=f"[ADAPTER_UNAVAILABLE] No adapter registered for {pname!r}",
                release_lease=True,
            )
            raise MemoryProjectionRebuildError(
                f"No adapter registered for {pname!r}",
                code="ADAPTER_UNAVAILABLE",
                retryable=True,
                build_id=str(build.build_id),
            )

        # Loop allows bounded micro-catch-up retries (VERIFYING -> CATCHING_UP -> VERIFYING -> READY).
        while True:
            # Phase 0: INITIALIZING -> BARRIER_A_WAIT
            if build.status == "INITIALIZING":
                updated = self._fenced_transition(
                    build_id=build.build_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    expected_status="INITIALIZING",
                    new_status="BARRIER_A_WAIT",
                    capture_barrier_a_xid=True,
                    lease_ttl_seconds=lease_ttl_seconds,
                )
                if updated is None:
                    return RebuildStepResult(
                        build_id=build.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="STALE",
                        stale_lease=True,
                    )
                build = updated
                lease_deadline = time.monotonic() + lease_ttl_seconds

            # Phase 0b: BARRIER_A_WAIT -> SNAPSHOTTING (non-blocking xid8 wait)
            if build.status == "BARRIER_A_WAIT":
                target_xmax = (
                    build.barrier_a_xmax
                    if build.barrier_a_xmax is not None
                    else self._capture_current_snapshot_xmax()
                )
                wait_budget = min(
                    self._barrier_timeout_seconds,
                    max(0.1, lease_deadline - time.monotonic() - 0.2),
                )
                if not self._wait_xid8_barrier(target_xmax=target_xmax, timeout_seconds=wait_budget):
                    self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="BARRIER_A_WAIT",
                        new_status="BARRIER_A_WAIT",
                        barrier_a_xmax=target_xmax,
                        last_error="[BARRIER_A_TIMEOUT] Timed out waiting for pre-registration TXs to complete",
                        release_lease=True,
                    )
                    raise MemoryProjectionRebuildError(
                        f"Barrier A wait timed out for ({pname!r}, gen={gen_id})",
                        code="BARRIER_A_TIMEOUT",
                        retryable=True,
                        build_id=str(build.build_id),
                    )
                updated = self._fenced_transition(
                    build_id=build.build_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    expected_status="BARRIER_A_WAIT",
                    new_status="SNAPSHOTTING",
                    barrier_a_xmax=target_xmax,
                    lease_ttl_seconds=lease_ttl_seconds,
                )
                if updated is None:
                    return RebuildStepResult(
                        build_id=build.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="STALE",
                        stale_lease=True,
                    )
                build = updated
                lease_deadline = time.monotonic() + lease_ttl_seconds

            # Phase 1: SNAPSHOTTING (resumable keyset chunks; ZERO DB locks during adapter I/O!)
            if build.status == "SNAPSHOTTING":
                chunks_done = 0
                while build.status == "SNAPSHOTTING":
                    if max_snapshot_chunks is not None and chunks_done >= max_snapshot_chunks:
                        # Bounded incremental step: release lease cleanly at durable cursor for resume!
                        self._fenced_transition(
                            build_id=build.build_id,
                            lease_token=lease_token,
                            worker_id=worker_id,
                            expected_status="SNAPSHOTTING",
                            new_status="SNAPSHOTTING",
                            release_lease=True,
                        )
                        return RebuildStepResult(
                            build_id=build.build_id,
                            projection_name=pname,
                            generation_id=gen_id,
                            status="SNAPSHOTTING",
                            units_scanned_delta=scanned_delta,
                            units_projected_delta=projected_delta,
                        )

                    page = self._store.graph_fact_store.load_projection_unit_keyset_page(
                        limit=self._snapshot_batch_size,
                        tenant_id=build.tenant_id,
                        after_tenant_id=build.cursor_tenant_id,
                        after_memory_unit_id=build.cursor_memory_unit_id,
                        active_only=True,
                    )
                    chunk_projected = 0
                    for snap in page.units:
                        remaining = lease_deadline - time.monotonic()
                        if remaining <= 0.05:
                            self._fenced_transition(
                                build_id=build.build_id,
                                lease_token=lease_token,
                                worker_id=worker_id,
                                expected_status="SNAPSHOTTING",
                                new_status="SNAPSHOTTING",
                                last_error="[LEASE_EXPIRED] Insufficient lease budget for snapshot write",
                                release_lease=True,
                            )
                            raise LeaseBudgetExceededError(
                                f"Rebuild lease budget exhausted for build {build.build_id}"
                            )
                        eff_timeout = min(self._adapter_timeout_seconds, remaining)
                        try:
                            apply_res = adapter.upsert_unit_projection(
                                projection_name=pname,
                                generation_id=gen_id,
                                snapshot=snap,
                                timeout_seconds=eff_timeout,
                            )
                        except Exception as exc:
                            _, err_txt = format_projection_error(exc)
                            self._fenced_transition(
                                build_id=build.build_id,
                                lease_token=lease_token,
                                worker_id=worker_id,
                                expected_status="SNAPSHOTTING",
                                new_status="SNAPSHOTTING",
                                last_error=err_txt,
                                release_lease=True,
                            )
                            raise MemoryProjectionRebuildError(
                                f"Snapshot adapter write failed: {err_txt}",
                                code="ADAPTER_WRITE_FAILED",
                                retryable=True,
                                build_id=str(build.build_id),
                            ) from exc

                        if bool(getattr(apply_res, "generation_sealed_rejected", False)):
                            failed_rec = self._fail_build_and_restore_target_tx(
                                build_id=build.build_id,
                                projection_name=pname,
                                lease_token=lease_token,
                                worker_id=worker_id,
                                expected_status="SNAPSHOTTING",
                                last_error="[GENERATION_SEALED] Generation sealed during rebuild",
                            )
                            if failed_rec is None:
                                return RebuildStepResult(
                                    build_id=build.build_id,
                                    projection_name=pname,
                                    generation_id=gen_id,
                                    status="STALE",
                                    units_scanned_delta=scanned_delta,
                                    units_projected_delta=projected_delta,
                                    stale_lease=True,
                                )
                            raise MemoryProjectionRebuildError(
                                f"Generation ({pname!r}, gen={gen_id}) was sealed during rebuild",
                                code="GENERATION_SEALED",
                                retryable=False,
                                build_id=str(build.build_id),
                            )
                        if apply_res.applied:
                            chunk_projected += 1

                    next_status = "SNAPSHOTTING" if page.has_more else "BARRIER_C_WAIT"
                    updated = self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="SNAPSHOTTING",
                        new_status=next_status,
                        capture_barrier_c_xid=(not page.has_more),
                        cursor_tenant_id=page.next_cursor_tenant_id,
                        cursor_memory_unit_id=page.next_cursor_memory_unit_id,
                        update_cursor=bool(page.units),
                        units_scanned_delta=len(page.units),
                        units_projected_delta=chunk_projected,
                        lease_ttl_seconds=lease_ttl_seconds,
                    )
                    if updated is None:
                        return RebuildStepResult(
                            build_id=build.build_id,
                            projection_name=pname,
                            generation_id=gen_id,
                            status="STALE",
                            units_scanned_delta=scanned_delta,
                            units_projected_delta=projected_delta,
                            stale_lease=True,
                        )
                    build = updated
                    lease_deadline = time.monotonic() + lease_ttl_seconds
                    scanned_delta += len(page.units)
                    projected_delta += chunk_projected
                    chunks_done += 1

                    if self._on_after_snapshot_chunk is not None:
                        self._on_after_snapshot_chunk(build.build_id, chunks_done)

            # Phase 2a: BARRIER_C_WAIT -> CATCHING_UP
            if build.status == "BARRIER_C_WAIT":
                target_c_xmax = (
                    build.barrier_c_xmax
                    if build.barrier_c_xmax is not None
                    else self._capture_current_snapshot_xmax()
                )
                wait_budget = min(
                    self._barrier_timeout_seconds,
                    max(0.1, lease_deadline - time.monotonic() - 0.2),
                )
                if not self._wait_xid8_barrier(target_xmax=target_c_xmax, timeout_seconds=wait_budget):
                    self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="BARRIER_C_WAIT",
                        new_status="BARRIER_C_WAIT",
                        barrier_c_xmax=target_c_xmax,
                        last_error="[BARRIER_C_TIMEOUT] Timed out waiting for in-flight snapshot writers",
                        release_lease=True,
                    )
                    raise MemoryProjectionRebuildError(
                        f"Barrier C wait timed out for ({pname!r}, gen={gen_id})",
                        code="BARRIER_C_TIMEOUT",
                        retryable=True,
                        build_id=str(build.build_id),
                    )
                updated = self._fenced_transition(
                    build_id=build.build_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    expected_status="BARRIER_C_WAIT",
                    new_status="CATCHING_UP",
                    barrier_c_xmax=target_c_xmax,
                    lease_ttl_seconds=lease_ttl_seconds,
                )
                if updated is None:
                    return RebuildStepResult(
                        build_id=build.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="STALE",
                        units_scanned_delta=scanned_delta,
                        units_projected_delta=projected_delta,
                        stale_lease=True,
                    )
                build = updated
                lease_deadline = time.monotonic() + lease_ttl_seconds

            # Phase 2b: CATCHING_UP -> VERIFYING (drain ALL outbox rows for (P, G_new))
            if build.status == "CATCHING_UP":
                for _ in range(self._max_catchup_drain_rounds):
                    pending_cnt, dlq_cnt = self._count_generation_outbox(pname, gen_id)
                    if dlq_cnt > 0:
                        self._fenced_transition(
                            build_id=build.build_id,
                            lease_token=lease_token,
                            worker_id=worker_id,
                            expected_status="CATCHING_UP",
                            new_status="CATCHING_UP",
                            last_error=f"[CUTOVER_BLOCKED_BY_DLQ] {dlq_cnt} DEAD_LETTERED event(s) block catch-up",
                            release_lease=True,
                        )
                        raise MemoryProjectionRebuildError(
                            f"Rebuild catch-up blocked by {dlq_cnt} DEAD_LETTERED event(s) on ({pname!r}, gen={gen_id})",
                            code="CUTOVER_BLOCKED_BY_DLQ",
                            retryable=True,
                            build_id=str(build.build_id),
                        )
                    if pending_cnt == 0:
                        break
                    summary = self._worker.reconcile_once(
                        projection_name=pname,
                        generation_id=gen_id,
                        worker_id=f"{worker_id}-catchup",
                        batch_size=self._catchup_batch_size,
                        lease_ttl_seconds=min(self._lease_ttl_seconds, 15.0),
                        ignore_backoff=True,
                        reconcile_receipts=False,
                        correlation_id=correlation_id,
                    )
                    # Heartbeat build lease while draining.
                    hb = self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="CATCHING_UP",
                        new_status="CATCHING_UP",
                        lease_ttl_seconds=lease_ttl_seconds,
                    )
                    if hb is None:
                        return RebuildStepResult(
                            build_id=build.build_id,
                            projection_name=pname,
                            generation_id=gen_id,
                            status="STALE",
                            units_scanned_delta=scanned_delta,
                            units_projected_delta=projected_delta,
                            stale_lease=True,
                        )
                    build = hb
                    lease_deadline = time.monotonic() + lease_ttl_seconds
                    if summary.dead_lettered > 0 or summary.swept_dead_lettered > 0:
                        self._fenced_transition(
                            build_id=build.build_id,
                            lease_token=lease_token,
                            worker_id=worker_id,
                            expected_status="CATCHING_UP",
                            new_status="CATCHING_UP",
                            last_error="[CUTOVER_BLOCKED_BY_DLQ] Event dead-lettered during catch-up",
                            release_lease=True,
                        )
                        raise MemoryProjectionRebuildError(
                            f"Event dead-lettered during catch-up for ({pname!r}, gen={gen_id})",
                            code="CUTOVER_BLOCKED_BY_DLQ",
                            retryable=True,
                            build_id=str(build.build_id),
                        )
                    if summary.claimed == 0 and summary.swept_cancelled == 0:
                        # Remaining row may be actively leased by another worker; pause briefly.
                        time.sleep(0.02)

                # P1-3: Never enter VERIFYING or burn cutover_attempts while known backlog or DLQ remains!
                rem_pending, rem_dlq = self._count_generation_outbox(pname, gen_id)
                if rem_dlq > 0:
                    self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="CATCHING_UP",
                        new_status="CATCHING_UP",
                        last_error=f"[CUTOVER_BLOCKED_BY_DLQ] {rem_dlq} DEAD_LETTERED event(s) block catch-up",
                        release_lease=True,
                    )
                    raise MemoryProjectionRebuildError(
                        f"Rebuild catch-up blocked by {rem_dlq} DEAD_LETTERED event(s) on ({pname!r}, gen={gen_id})",
                        code="CUTOVER_BLOCKED_BY_DLQ",
                        retryable=True,
                        build_id=str(build.build_id),
                    )
                if rem_pending > 0:
                    self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="CATCHING_UP",
                        new_status="CATCHING_UP",
                        last_error=f"[CATCHUP_INCOMPLETE] {rem_pending} pending/processing outbox event(s) remain after {self._max_catchup_drain_rounds} drain round(s)",
                        release_lease=True,
                    )
                    raise MemoryProjectionRebuildError(
                        f"Catch-up incomplete for ({pname!r}, gen={gen_id}): {rem_pending} outbox event(s) remain",
                        code="CATCHUP_INCOMPLETE",
                        retryable=True,
                        build_id=str(build.build_id),
                    )

                updated = self._fenced_transition(
                    build_id=build.build_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    expected_status="CATCHING_UP",
                    new_status="VERIFYING",
                    lease_ttl_seconds=lease_ttl_seconds,
                )
                if updated is None:
                    return RebuildStepResult(
                        build_id=build.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="STALE",
                        units_scanned_delta=scanned_delta,
                        units_projected_delta=projected_delta,
                        stale_lease=True,
                    )
                build = updated
                lease_deadline = time.monotonic() + lease_ttl_seconds

            # Phase 3: VERIFYING -> Off-Lock Parity + Tombstone Check -> Atomic Cutover Handshake
            if build.status == "VERIFYING":
                verify_ok, verify_code, verify_msg = self._verify_generation_parity_and_tombstones(
                    adapter=adapter,
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=build.tenant_id,
                )
                if not verify_ok:
                    pending_cnt, dlq_cnt = self._count_generation_outbox(pname, gen_id)
                    if dlq_cnt > 0:
                        self._fenced_transition(
                            build_id=build.build_id,
                            lease_token=lease_token,
                            worker_id=worker_id,
                            expected_status="VERIFYING",
                            new_status="CATCHING_UP",
                            last_error="[CUTOVER_BLOCKED_BY_DLQ] DLQ event prevents verification parity",
                            release_lease=True,
                        )
                        raise MemoryProjectionRebuildError(
                            f"Verification blocked by {dlq_cnt} DEAD_LETTERED event(s)",
                            code="CUTOVER_BLOCKED_BY_DLQ",
                            retryable=True,
                            build_id=str(build.build_id),
                        )
                    if pending_cnt > 0 and build.cutover_attempts + 1 < self._max_cutover_attempts:
                        # Concurrent writes arrived during verification -> revert to CATCHING_UP!
                        reverted = self._bump_cutover_attempt_and_revert(
                            build_id=build.build_id,
                            lease_token=lease_token,
                            worker_id=worker_id,
                            last_error=verify_msg,
                            lease_ttl_seconds=lease_ttl_seconds,
                        )
                        if reverted is None:
                            return RebuildStepResult(
                                build_id=build.build_id,
                                projection_name=pname,
                                generation_id=gen_id,
                                status="STALE",
                                units_scanned_delta=scanned_delta,
                                units_projected_delta=projected_delta,
                                stale_lease=True,
                            )
                        build = reverted
                        lease_deadline = time.monotonic() + lease_ttl_seconds
                        continue

                    self._fenced_transition(
                        build_id=build.build_id,
                        lease_token=lease_token,
                        worker_id=worker_id,
                        expected_status="VERIFYING",
                        new_status="VERIFYING",
                        last_error=verify_msg,
                        release_lease=True,
                    )
                    raise MemoryProjectionRebuildError(
                        verify_msg or "Verification parity failed",
                        code=verify_code or "VERIFICATION_FAILED",
                        retryable=True,
                        build_id=str(build.build_id),
                    )

                # Atomic Cutover Handshake TX!
                cutover_outcome, build_after = self._atomic_cutover_tx(
                    build_id=build.build_id,
                    projection_name=pname,
                    generation_id=gen_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    post_cutover_status=post_cutover_status,
                    correlation_id=correlation_id,
                    lease_ttl_seconds=lease_ttl_seconds,
                )
                if cutover_outcome == "stale_lease":
                    return RebuildStepResult(
                        build_id=build.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="STALE",
                        units_scanned_delta=scanned_delta,
                        units_projected_delta=projected_delta,
                        stale_lease=True,
                    )
                if cutover_outcome == "ready":
                    assert build_after is not None
                    return RebuildStepResult(
                        build_id=build_after.build_id,
                        projection_name=pname,
                        generation_id=gen_id,
                        status="READY",
                        units_scanned_delta=scanned_delta,
                        units_projected_delta=projected_delta,
                        cutover_completed=True,
                        cutover_attempts=build_after.cutover_attempts,
                    )
                if cutover_outcome == "retry_catchup":
                    assert build_after is not None
                    build = build_after
                    lease_deadline = time.monotonic() + lease_ttl_seconds
                    continue
                if cutover_outcome == "blocked_dlq":
                    raise MemoryProjectionRebuildError(
                        f"Cutover blocked by DEAD_LETTERED outbox rows on ({pname!r}, gen={gen_id})",
                        code="CUTOVER_BLOCKED_BY_DLQ",
                        retryable=True,
                        build_id=str(build.build_id),
                    )
                raise MemoryProjectionRebuildError(
                    f"Cutover exceeded max_cutover_attempts ({self._max_cutover_attempts}) for ({pname!r}, gen={gen_id})",
                    code="CUTOVER_MAX_ATTEMPTS_EXCEEDED",
                    retryable=True,
                    build_id=str(build.build_id),
                )

            # Terminal state reached concurrently.
            return RebuildStepResult(
                build_id=build.build_id,
                projection_name=pname,
                generation_id=gen_id,
                status=build.status,
                units_scanned_delta=scanned_delta,
                units_projected_delta=projected_delta,
                cutover_completed=(build.status == "READY"),
                cutover_attempts=build.cutover_attempts,
                last_error=build.last_error,
            )

    def _count_generation_outbox(self, projection_name: str, generation_id: int) -> tuple[int, int]:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status IN ('PENDING', 'PROCESSING')) AS pending_or_proc,
                    COUNT(*) FILTER (WHERE status = 'DEAD_LETTERED') AS dlq_cnt
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND generation_id = %s
                """,
                (projection_name, generation_id),
            ).fetchone()
        assert row is not None
        return int(row["pending_or_proc"] or 0), int(row["dlq_cnt"] or 0)

    def _verify_generation_parity_and_tombstones(
        self,
        *,
        adapter: DerivedGraphProjectionSyncPort,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID | None,
    ) -> tuple[bool, str | None, str | None]:
        """Off-lock structural digest parity + zero-tombstone verification."""
        pg_digest = self._store.graph_fact_store.compute_authoritative_projection_digest(
            tenant_id=tenant_id
        )
        try:
            adapter_digest = adapter.compute_generation_digest(
                projection_name=projection_name,
                generation_id=generation_id,
                tenant_id=tenant_id,
                timeout_seconds=self._adapter_timeout_seconds,
            )
        except Exception as exc:
            _, err_txt = format_projection_error(exc)
            return False, "ADAPTER_VERIFICATION_FAILED", err_txt

        if (
            adapter_digest.digest_sha256 != pg_digest.digest_sha256
            or adapter_digest.unit_count != pg_digest.unit_count
            or adapter_digest.assertion_count != pg_digest.assertion_count
            or adapter_digest.edge_source_count != pg_digest.edge_source_count
        ):
            return (
                False,
                "VERIFICATION_DIGEST_MISMATCH",
                f"[VERIFICATION_DIGEST_MISMATCH] PG(units={pg_digest.unit_count}, "
                f"assertions={pg_digest.assertion_count}, edges={pg_digest.edge_source_count}) != "
                f"Adapter(units={adapter_digest.unit_count}, assertions={adapter_digest.assertion_count}, "
                f"edges={adapter_digest.edge_source_count})",
            )

        # Verify ZERO tombstoned / non-ACTIVE units survive in generation_id!
        with self._pools.memory_connection() as conn:
            if tenant_id is not None:
                tomb_rows = conn.execute(
                    """
                    SELECT tenant_id, memory_unit_id, source_version
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s
                      AND deletion_state != 'ACTIVE'
                    ORDER BY tenant_id ASC, memory_unit_id ASC
                    """,
                    (tenant_id,),
                ).fetchall()
            else:
                tomb_rows = conn.execute(
                    """
                    SELECT tenant_id, memory_unit_id, source_version
                    FROM orbi_memory.memory_units
                    WHERE deletion_state != 'ACTIVE'
                    ORDER BY tenant_id ASC, memory_unit_id ASC
                    """
                ).fetchall()

        by_tenant: dict[UUID, dict[UUID, int]] = {}
        for trow in tomb_rows:
            by_tenant.setdefault(trow["tenant_id"], {})[trow["memory_unit_id"]] = int(
                trow["source_version"]
            )

        for tid, v_map in by_tenant.items():
            unit_ids = list(v_map.keys())
            try:
                report = adapter.verify_unit_sources_absent(
                    projection_name=projection_name,
                    generation_id=generation_id,
                    tenant_id=tid,
                    memory_unit_ids=unit_ids,
                    required_tombstone_versions=v_map,
                    timeout_seconds=self._adapter_timeout_seconds,
                )
            except Exception as exc:
                _, err_txt = format_projection_error(exc)
                return False, "ADAPTER_VERIFICATION_FAILED", err_txt
            ok, err_reason = validate_projection_absence_report(
                report,
                expected_projection_name=projection_name,
                expected_generation_id=generation_id,
                expected_tenant_id=tid,
                expected_unit_ids=unit_ids,
                required_tombstone_versions=v_map,
                require_resurrection_fence=False,
            )
            if not ok:
                is_invalid = (err_reason or "").startswith("ADAPTER_INVALID_RESPONSE")
                err_code = "ADAPTER_INVALID_RESPONSE" if is_invalid else "TOMBSTONE_LEAK_DETECTED"
                return (
                    False,
                    err_code,
                    f"[{err_code}] {err_reason or 'absence verification failed'} "
                    f"for ({projection_name!r}, gen={generation_id})",
                )
        return True, None, None

    def _bump_cutover_attempt_and_revert(
        self,
        *,
        build_id: UUID,
        lease_token: UUID,
        worker_id: str,
        last_error: str | None,
        lease_ttl_seconds: float,
    ) -> ProjectionBuildRecord | None:
        sanitized = sanitize_projection_diagnostic_text(last_error) if last_error else None
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_projection_builds
                SET status = 'CATCHING_UP',
                    cutover_attempts = cutover_attempts + 1,
                    last_error = %s,
                    locked_until = clock_timestamp() + (%s::double precision * interval '1 second'),
                    updated_at = clock_timestamp()
                WHERE build_id = %s
                  AND status = 'VERIFYING'
                  AND lease_token = %s
                  AND claimed_by_worker_id = %s
                RETURNING {_BUILD_COLUMNS}
                """,
                (sanitized, lease_ttl_seconds, build_id, lease_token, worker_id),
            ).fetchone()
        return _row_to_build(row) if row is not None else None

    def _atomic_cutover_tx(
        self,
        *,
        build_id: UUID,
        projection_name: str,
        generation_id: int,
        lease_token: UUID,
        worker_id: str,
        post_cutover_status: PostCutoverTargetStatus,
        correlation_id: UUID,
        lease_ttl_seconds: float,
    ) -> tuple[str, ProjectionBuildRecord | None]:
        """Atomic Cutover TX: ``SET LOCAL lock_timeout -> L3.5 EXCL -> L4 -> L5(lease) -> L7 count == 0``."""
        if self._on_before_cutover_lock is not None:
            self._on_before_cutover_lock(build_id)

        try:
            with self._pools.memory_connection() as conn:
                conn.execute(f"SET LOCAL lock_timeout = '{int(self._cutover_lock_timeout_ms)}ms'")
                # Canonical Level 3.5 EXCLUSIVE: blocks until ALL in-flight L3.5 SHARED producers commit!
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                    ),
                )
                # Canonical Level 4 FOR UPDATE: serializes against producer FOR SHARE & lifecycle writers!
                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommissioned_at, decommission_proof, last_verified_at, created_at, updated_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (projection_name,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {projection_name!r}")

                if self._on_after_cutover_lock is not None:
                    self._on_after_cutover_lock(build_id)

                # Canonical Level 5 FOR UPDATE: verify build lease_token + worker_id + status!
                b_row = conn.execute(
                    f"""
                    SELECT {_BUILD_COLUMNS}
                    FROM orbi_memory.memory_projection_builds
                    WHERE build_id = %s
                    FOR UPDATE
                    """,
                    (build_id,),
                ).fetchone()
                if (
                    b_row is None
                    or str(b_row["status"]) != "VERIFYING"
                    or b_row["lease_token"] != lease_token
                    or b_row["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease", None

                if str(target_row["status"]) != "REBUILDING":
                    raise MemoryProjectionRebuildError(
                        f"Target {projection_name!r} must be in REBUILDING status for cutover "
                        f"(current={target_row['status']})",
                        code="TARGET_NOT_REBUILDING",
                        retryable=False,
                        build_id=str(build_id),
                    )

                if generation_id <= int(target_row["active_generation_id"] or 0):
                    raise MemoryProjectionRebuildError(
                        f"Cannot cut over stale generation {generation_id} "
                        f"(active_generation_id={target_row['active_generation_id']})",
                        code="STALE_GENERATION_CANNOT_CUTOVER",
                        retryable=False,
                        build_id=str(build_id),
                    )

                # Canonical Level 7: verify ZERO unaccounted outbox events for (P, G_new)!
                cnt_row = conn.execute(
                    """
                    SELECT
                        COUNT(*) FILTER (WHERE status IN ('PENDING', 'PROCESSING')) AS pending_or_proc,
                        COUNT(*) FILTER (WHERE status = 'DEAD_LETTERED') AS dlq_cnt
                    FROM orbi_memory.memory_sync_outbox
                    WHERE target_consumer = 'GRAPH_PROJECTION'
                      AND target_projection_name = %s
                      AND generation_id = %s
                    """,
                    (projection_name, generation_id),
                ).fetchone()
                assert cnt_row is not None
                pending_or_proc = int(cnt_row["pending_or_proc"] or 0)
                dlq_cnt = int(cnt_row["dlq_cnt"] or 0)

                if dlq_cnt > 0:
                    updated_dlq = conn.execute(
                        f"""
                        UPDATE orbi_memory.memory_projection_builds
                        SET status = 'CATCHING_UP',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            last_error = %s,
                            updated_at = clock_timestamp()
                        WHERE build_id = %s
                        RETURNING {_BUILD_COLUMNS}
                        """,
                        (
                            f"[CUTOVER_BLOCKED_BY_DLQ] {dlq_cnt} DEAD_LETTERED row(s) remain",
                            build_id,
                        ),
                    ).fetchone()
                    return "blocked_dlq", _row_to_build(updated_dlq) if updated_dlq else None

                if pending_or_proc > 0:
                    new_attempts = int(b_row["cutover_attempts"] or 0) + 1
                    exhausted = new_attempts >= self._max_cutover_attempts
                    updated_retry = conn.execute(
                        f"""
                        UPDATE orbi_memory.memory_projection_builds
                        SET status = 'CATCHING_UP',
                            cutover_attempts = %s,
                            claimed_by_worker_id = CASE WHEN %s THEN NULL ELSE claimed_by_worker_id END,
                            lease_token = CASE WHEN %s THEN NULL ELSE lease_token END,
                            locked_until = CASE
                                WHEN %s THEN NULL
                                ELSE clock_timestamp() + (%s::double precision * interval '1 second')
                            END,
                            last_error = %s,
                            updated_at = clock_timestamp()
                        WHERE build_id = %s
                        RETURNING {_BUILD_COLUMNS}
                        """,
                        (
                            new_attempts,
                            exhausted,
                            exhausted,
                            exhausted,
                            lease_ttl_seconds,
                            f"[CUTOVER_DEFERRED_DELTA] {pending_or_proc} outbox event(s) arrived before cutover",
                            build_id,
                        ),
                    ).fetchone()
                    assert updated_retry is not None
                    return (
                        ("max_attempts" if exhausted else "retry_catchup"),
                        _row_to_build(updated_retry),
                    )

                # Strict Zero-Lag Cutover Proven -> commit READY + serving_generation_id = G_new + audit!
                audit_ts = self._auth_guard.compute_strict_post_evidence_audit_ts(
                    conn,
                    projection_name=projection_name,
                    generation_id=generation_id,
                    target_row=target_row,
                )
                prior_serving = target_row.get("serving_generation_id")

                ready_row = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_builds
                    SET status = 'READY',
                        cutover_attempts = cutover_attempts + 1,
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        completed_at = %s,
                        updated_at = %s
                    WHERE build_id = %s
                    RETURNING {_BUILD_COLUMNS}
                    """,
                    (audit_ts, audit_ts, build_id),
                ).fetchone()
                assert ready_row is not None

                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = %s,
                        active_generation_id = %s,
                        serving_generation_id = %s,
                        decommissioned_at = NULL,
                        decommission_proof = NULL,
                        decommission_reason = NULL,
                        last_verified_at = %s,
                        last_drift_count = 0,
                        updated_at = %s
                    WHERE projection_name = %s
                    """,
                    (
                        post_cutover_status,
                        generation_id,
                        generation_id,
                        audit_ts,
                        audit_ts,
                        projection_name,
                    ),
                )

                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=b_row.get("tenant_id"),
                    event_type="memory.projection.cutover",
                    actor=f"system:{worker_id}",
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": projection_name,
                        "generation_id": str(generation_id),
                        "build_id": str(build_id),
                        "prior_serving_generation_id": prior_serving,
                        "target_status": post_cutover_status,
                        "target_created_at": target_row["created_at"].isoformat(),
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
                return "ready", _row_to_build(ready_row)
        except psycopg.errors.LockNotAvailable as exc:
            self._fenced_transition(
                build_id=build_id,
                lease_token=lease_token,
                worker_id=worker_id,
                expected_status="VERIFYING",
                new_status="VERIFYING",
                last_error="[CUTOVER_LOCK_TIMEOUT] Cutover lock_timeout exceeded; safe to retry",
                release_lease=True,
            )
            raise MemoryProjectionRebuildError(
                f"Cutover lock_timeout ({self._cutover_lock_timeout_ms}ms) exceeded for ({projection_name!r}, gen={generation_id})",
                code="CUTOVER_LOCK_TIMEOUT",
                retryable=True,
                build_id=str(build_id),
            ) from exc
