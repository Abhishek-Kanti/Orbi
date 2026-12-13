"""MOD-10 M6.7 Stage 5 (Increment 1): Global platform-operator projection target lifecycle service.

Provides authorized, canonical-lock-ordered lifecycle management for derived graph projection targets:
- ``register_projection_target`` (``DISABLED``, ``active_generation_id=0``, ``serving_generation_id=NULL``)
- ``promote_projection_target`` (``SHADOW -> ACTIVE`` for the verified serving generation)
- ``drain_projection_target`` (``SHADOW | ACTIVE -> DRAINING``, clearing ``serving_generation_id``)
- ``rollback_projection_target`` (reverts ``serving_generation_id`` to a prior verified unsealed generation
  in conservative ``SHADOW`` mode, or clears ``serving_generation_id=NULL`` / ``DRAINING`` for PG-only fallback)

Security & Concurrency Invariants:
- Reuses Stage 4 ``GlobalProjectionOperatorAuthGuard`` (OpenFGA ``platform:global#projection_operator``
  + PostgreSQL ``orbi_app.platform_operators`` + HMAC-SHA256 capability + dual ``clock_timestamp()`` L8).
- External adapter health/seal checks run strictly outside PostgreSQL transactions.
- All mutations obey ``L3.5 EXCLUSIVE -> L4 -> L4.5 -> L5 -> L8`` with zero blocking locks after
  the second ``clock_timestamp()`` check.
- Never overwrites existing/disabled/decommissioned targets, never resurrects sealed or
  decommissioned generations, and preserves monotonic ``active_generation_id``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryNotFoundError,
    MemoryProjectionLifecycleError,
)
from orbi.modules.mod10_memory.graph_pg import PostgresAuthoritativeGraphFactStore
from orbi.modules.mod10_memory.ports import DerivedGraphProjectionSyncPort
from orbi.modules.mod10_memory.projection_decommission import (
    GlobalProjectionOperatorAuthGuard,
    GlobalProjectionOperatorCapability,
    _INCOMPLETE_OP_STATUSES,
    _validate_projection_name,
)
from orbi.modules.mod10_memory.projection_diagnostics import (
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.store import (
    _IN_PROGRESS_BUILD_STATUSES,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
    _WHITESPACE_TRIM_CHARS,
    _is_non_blank,
    _parse_audit_generation_id,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory.projection_lifecycle")

_PROJECTION_TARGET_COLUMNS = """
    projection_name,
    projection_kind,
    backend_type,
    status,
    active_generation_id,
    serving_generation_id,
    decommissioned_at,
    decommission_proof,
    decommission_reason,
    last_verified_at,
    last_drift_count,
    created_at,
    updated_at
"""

_SEALED_OR_COMMITTED_DECOMM_STATUSES: tuple[str, ...] = (
    "SEALING",
    "SEALED_NOT_EMPTY",
    "SEALED_VERIFIED",
    "COMMITTED",
)


@dataclass(frozen=True)
class ProjectionTargetRecord:
    """Authoritative target registry row from ``orbi_memory.memory_projection_targets``."""

    projection_name: str
    projection_kind: str
    backend_type: str
    status: str
    active_generation_id: int
    serving_generation_id: int | None
    decommissioned_at: datetime | None
    decommission_proof: str | None
    decommission_reason: str | None
    last_verified_at: datetime | None
    last_drift_count: int
    created_at: datetime
    updated_at: datetime


def _row_to_target(row: Mapping[str, Any]) -> ProjectionTargetRecord:
    return ProjectionTargetRecord(
        projection_name=str(row["projection_name"]),
        projection_kind=str(row["projection_kind"]),
        backend_type=str(row["backend_type"]),
        status=str(row["status"]),
        active_generation_id=int(row["active_generation_id"]),
        serving_generation_id=(
            int(row["serving_generation_id"])
            if row.get("serving_generation_id") is not None
            else None
        ),
        decommissioned_at=row.get("decommissioned_at"),
        decommission_proof=row.get("decommission_proof"),
        decommission_reason=row.get("decommission_reason"),
        last_verified_at=row.get("last_verified_at"),
        last_drift_count=int(row.get("last_drift_count") or 0),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _is_generation_decommissioned_in_pg(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    projection_name: str,
    generation_id: int,
    target_row: Mapping[str, Any],
) -> bool:
    """Return True if ``(projection_name, generation_id)`` has sealed/committed decommission evidence."""
    if (
        int(target_row.get("active_generation_id") or 0) == generation_id
        and target_row.get("decommission_proof") is not None
    ):
        return True

    op_row = conn.execute(
        """
        SELECT 1
        FROM orbi_memory.memory_projection_decommission_ops
        WHERE projection_name = %s
          AND generation_id = %s
          AND status = ANY(%s)
          AND target_created_at_snapshot = %s
        LIMIT 1
        """,
        (
            projection_name,
            generation_id,
            list(_SEALED_OR_COMMITTED_DECOMM_STATUSES),
            target_row["created_at"],
        ),
    ).fetchone()
    if op_row is not None:
        return True

    audit_rows = conn.execute(
        """
        SELECT event_type, details, created_at
        FROM orbi_app.audit_events
        WHERE outcome = 'SUCCESS'
          AND event_type IN (
              'memory.projection.decommissioned',
              'memory.projection.decommissioned_break_glass',
              'memory.projection.decommissioned_entire_projection_break_glass'
          )
          AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
          AND created_at >= %s
        """,
        (projection_name, target_row["created_at"]),
    ).fetchall()
    for arow in audit_rows:
        ev_t = str(arow["event_type"])
        dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
        if ev_t in (
            "memory.projection.decommissioned",
            "memory.projection.decommissioned_break_glass",
        ):
            parsed_g, err_g = _parse_audit_generation_id(dmap.get("generation_id"), allow_zero=False)
            if err_g is None and parsed_g == generation_id:
                return True
        elif ev_t == "memory.projection.decommissioned_entire_projection_break_glass":
            parsed_through, err_t = _parse_audit_generation_id(
                dmap.get("destroyed_through_generation_id"), allow_zero=True
            )
            if err_t is None and parsed_through is not None and parsed_through >= generation_id:
                return True
    return False


class ProjectionLifecycleService:
    """Isolated global platform-operator service for derived projection target registration and lifecycle."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        hmac_secret: str,
        adapter_timeout_seconds: float = 5.0,
        on_before_l35_lock: Callable[[], None] | None = None,
        on_before_l8_insert: Callable[[], None] | None = None,
        on_after_l8_insert: Callable[[], None] | None = None,
    ) -> None:
        if adapter_timeout_seconds <= 0.0:
            raise ValueError("adapter_timeout_seconds must be > 0")
        self._pools = pools
        self._graph_fact_store = PostgresAuthoritativeGraphFactStore(pools)
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._adapters: dict[str, DerivedGraphProjectionSyncPort] = (
            dict(adapters) if adapters else {}
        )
        self._adapter_timeout_seconds = float(adapter_timeout_seconds)
        self._auth_guard = GlobalProjectionOperatorAuthGuard(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            hmac_secret=hmac_secret,
            denial_event_type="memory.projection_lifecycle.denied",
        )
        self._on_before_l35_lock = on_before_l35_lock
        self._on_before_l8_insert = on_before_l8_insert
        self._on_after_l8_insert = on_after_l8_insert

    def _require_healthy_adapter(self, projection_name: str) -> DerivedGraphProjectionSyncPort:
        adapter = self._adapters.get(projection_name)
        if adapter is None:
            raise MemoryProjectionLifecycleError(
                f"No derived graph projection adapter registered for {projection_name!r}",
                code="NO_ADAPTER_REGISTERED",
                retryable=False,
            )
        try:
            healthy = bool(adapter.healthcheck(timeout_seconds=self._adapter_timeout_seconds))
        except Exception as exc:
            raise MemoryProjectionLifecycleError(
                f"Adapter healthcheck failed for {projection_name!r}: {type(exc).__name__}",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            ) from exc
        if not healthy:
            raise MemoryProjectionLifecycleError(
                f"Adapter for {projection_name!r} reported unhealthy",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            )
        return adapter

    # ------------------------------------------------------------------
    # Read / Inspection API
    # ------------------------------------------------------------------

    def get_target(self, *, projection_name: str) -> ProjectionTargetRecord | None:
        """Fetch one registered projection target row by name."""
        pname = _validate_projection_name(projection_name)
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_PROJECTION_TARGET_COLUMNS}
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                """,
                (pname,),
            ).fetchone()
        return _row_to_target(row) if row is not None else None

    def list_targets(self) -> tuple[ProjectionTargetRecord, ...]:
        """List all registered projection targets in ascending name order."""
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_PROJECTION_TARGET_COLUMNS}
                FROM orbi_memory.memory_projection_targets
                ORDER BY projection_name ASC
                """
            ).fetchall()
        return tuple(_row_to_target(r) for r in rows)

    # ------------------------------------------------------------------
    # Authorized Global Operator Lifecycle Mutations
    # ------------------------------------------------------------------

    def register_projection_target(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        backend_type: str,
        projection_kind: str = "DERIVED_GRAPH",
    ) -> ProjectionTargetRecord:
        """Register a new derived graph projection target in ``DISABLED`` state (generation 0).

        Duplicate registration (including disabled or decommissioned targets) is rejected fail-closed;
        re-enabling an existing target must go through ``ProjectionRebuildCoordinator.start_projection_rebuild``
        to allocate a strictly newer monotonic generation.
        """
        if projection_kind != "DERIVED_GRAPH":
            raise ValueError("projection_kind must be 'DERIVED_GRAPH'")
        cleaned_backend = (
            backend_type.strip(_WHITESPACE_TRIM_CHARS) if isinstance(backend_type, str) else ""
        )
        if not cleaned_backend or len(cleaned_backend) > 64:
            raise ValueError("backend_type must be a non-empty string (<= 64 chars)")

        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="REGISTER_PROJECTION_TARGET",
            expected_projection_name=projection_name,
            expected_generation_id=None,
            expected_op_id=None,
        )
        # External adapter presence & health check strictly outside DB locks!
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

                existing = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if existing is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Projection target {pname!r} is already registered "
                        f"(status={existing['status']}, active_generation_id={existing['active_generation_id']})",
                        code="PROJECTION_ALREADY_REGISTERED",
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

                # Compute monotonic post-evidence audit timestamp (dominates any historical audit for pname).
                audit_ts = self._auth_guard.compute_strict_post_evidence_audit_ts(
                    conn,
                    projection_name=pname,
                    generation_id=None,
                    target_row=None,
                    extra_timestamps=(db_now_2,),
                )
                inserted = conn.execute(
                    f"""
                    INSERT INTO orbi_memory.memory_projection_targets (
                        projection_name,
                        projection_kind,
                        backend_type,
                        status,
                        active_generation_id,
                        serving_generation_id,
                        created_at,
                        updated_at
                    )
                    VALUES (%s, %s, %s, 'DISABLED', 0, NULL, %s, %s)
                    RETURNING {_PROJECTION_TARGET_COLUMNS}
                    """,
                    (pname, projection_kind, cleaned_backend, db_now_2, db_now_2),
                ).fetchone()
                assert inserted is not None

                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=None,
                    event_type="memory.projection.registered",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "projection_kind": projection_kind,
                        "backend_type": cleaned_backend,
                        "generation_id": "0",
                        "target_created_at": db_now_2.isoformat(),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
                record = _row_to_target(inserted)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="REGISTER_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=None,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.projection.registered",
            f"Registered derived graph projection target {pname!r}",
            module="MOD-10",
            correlation_id=capability.correlation_id,
            metadata={
                "projection_name": pname,
                "backend_type": cleaned_backend,
            },
        )
        return record

    def promote_projection_target(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        generation_id: int,
    ) -> ProjectionTargetRecord:
        """Promote a verified ``SHADOW`` generation to ``ACTIVE`` under canonical locks."""
        if not isinstance(generation_id, int) or isinstance(generation_id, bool) or generation_id < 1:
            raise ValueError("generation_id must be a positive integer")

        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="PROMOTE_PROJECTION_TARGET",
            expected_projection_name=projection_name,
            expected_generation_id=generation_id,
            expected_op_id=None,
        )
        adapter = self._require_healthy_adapter(pname)

        # Off-lock seal guard: never promote a generation sealed on the adapter!
        try:
            empty_probe = adapter.verify_generation_empty(
                projection_name=pname,
                generation_id=generation_id,
                timeout_seconds=self._adapter_timeout_seconds,
            )
        except Exception as exc:
            raise MemoryProjectionLifecycleError(
                f"Failed to verify adapter generation seal state for ({pname!r}, gen={generation_id}): {type(exc).__name__}",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            ) from exc
        if bool(getattr(empty_probe, "generation_sealed", False)):
            raise MemoryProjectionLifecycleError(
                f"Cannot promote permanently sealed generation ({pname!r}, gen={generation_id})",
                code="GENERATION_SEALED",
                retryable=False,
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
                    f"""
                    SELECT {_PROJECTION_TARGET_COLUMNS}
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")

                if str(target_row["status"]) != "SHADOW":
                    raise MemoryProjectionLifecycleError(
                        f"Target {pname!r} must be in SHADOW state to promote (current={target_row['status']})",
                        code="INVALID_TARGET_STATUS_FOR_PROMOTE",
                        retryable=False,
                    )
                if target_row.get("serving_generation_id") is None or int(
                    target_row["serving_generation_id"]
                ) != generation_id:
                    raise MemoryProjectionLifecycleError(
                        f"Target {pname!r} serving_generation_id={target_row.get('serving_generation_id')} "
                        f"does not match requested generation_id={generation_id}",
                        code="GENERATION_NOT_SERVING",
                        retryable=False,
                    )
                if int(target_row["active_generation_id"] or 0) != generation_id:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot promote stale generation {generation_id} while active_generation_id={target_row['active_generation_id']}",
                        code="STALE_GENERATION_CANNOT_PROMOTE",
                        retryable=False,
                    )
                if _is_generation_decommissioned_in_pg(
                    conn,
                    projection_name=pname,
                    generation_id=generation_id,
                    target_row=target_row,
                ):
                    raise MemoryProjectionLifecycleError(
                        f"Cannot promote decommissioned generation ({pname!r}, gen={generation_id})",
                        code="GENERATION_DECOMMISSIONED",
                        retryable=False,
                    )

                open_decomm = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, generation_id, list(_INCOMPLETE_OP_STATUSES)),
                ).fetchone()
                if open_decomm is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot promote ({pname!r}, gen={generation_id}) while decommission op is active",
                        code="DECOMMISSION_IN_PROGRESS",
                        retryable=True,
                    )

                active_build = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                ).fetchone()
                if active_build is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot promote {pname!r} while a rebuild is in progress",
                        code="ACTIVE_BUILD_IN_PROGRESS",
                        retryable=True,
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
                    generation_id=generation_id,
                    target_row=target_row,
                    extra_timestamps=(db_now_2,),
                )
                updated = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = 'ACTIVE',
                        updated_at = %s
                    WHERE projection_name = %s
                    RETURNING {_PROJECTION_TARGET_COLUMNS}
                    """,
                    (audit_ts, pname),
                ).fetchone()
                assert updated is not None

                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=None,
                    event_type="memory.projection.activated",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "generation_id": str(generation_id),
                        "target_created_at": target_row["created_at"].isoformat(),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
                return _row_to_target(updated)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="PROMOTE_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=generation_id,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

    def drain_projection_target(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
    ) -> ProjectionTargetRecord:
        """Transition ``SHADOW`` or ``ACTIVE`` target to ``DRAINING`` and clear ``serving_generation_id``."""
        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="DRAIN_PROJECTION_TARGET",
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
                    f"""
                    SELECT {_PROJECTION_TARGET_COLUMNS}
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")

                if str(target_row["status"]) not in ("SHADOW", "ACTIVE"):
                    raise MemoryProjectionLifecycleError(
                        f"Target {pname!r} must be SHADOW or ACTIVE to drain (current={target_row['status']})",
                        code="INVALID_TARGET_STATUS_FOR_DRAIN",
                        retryable=False,
                    )

                active_build = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                ).fetchone()
                if active_build is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot drain {pname!r} while a rebuild is in progress; cancel rebuild first",
                        code="ACTIVE_BUILD_IN_PROGRESS",
                        retryable=True,
                    )

                denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                db_now_2 = self._auth_guard.consume_global_capability_with_dual_clock_check(
                    conn,
                    capability=capability,
                    on_before_l8_insert=self._on_before_l8_insert,
                    on_after_l8_insert=self._on_after_l8_insert,
                )
                denial_reason_code = None

                prior_status = str(target_row["status"])
                prior_serving = target_row.get("serving_generation_id")
                updated = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = 'DRAINING',
                        serving_generation_id = NULL,
                        updated_at = %s
                    WHERE projection_name = %s
                    RETURNING {_PROJECTION_TARGET_COLUMNS}
                    """,
                    (db_now_2, pname),
                ).fetchone()
                assert updated is not None

                # Non-lifecycle audit (never under memory.projection.%) so draining never trips anti-reuse!
                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=None,
                    event_type="memory.projection_lifecycle.draining",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "prior_status": prior_status,
                        "prior_serving_generation_id": prior_serving,
                        "active_generation_id": int(target_row["active_generation_id"]),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=db_now_2,
                )
                return _row_to_target(updated)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="DRAIN_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=None,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

    def _capture_rollback_watermark(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        projection_name: str,
    ) -> tuple[int, int, int, int, int]:
        """Capture deterministic PG mutation & outbox watermark for rollback revalidation."""
        o_row = conn.execute(
            """
            SELECT COALESCE(MAX(event_seq), 0) AS max_seq
            FROM orbi_memory.memory_sync_outbox
            WHERE target_consumer = 'GRAPH_PROJECTION'
              AND target_projection_name = %s
            """,
            (projection_name,),
        ).fetchone()
        u_row = conn.execute(
            """
            SELECT COUNT(*) AS total_units,
                   COALESCE(SUM(source_version), 0) AS version_sum,
                   COUNT(*) FILTER (WHERE deletion_state != 'ACTIVE') AS non_active_units,
                   COUNT(*) FILTER (WHERE recorded_to IS NOT NULL) AS retired_units
            FROM orbi_memory.memory_units
            """
        ).fetchone()
        assert o_row is not None and u_row is not None
        return (
            int(o_row["max_seq"] or 0),
            int(u_row["total_units"] or 0),
            int(u_row["version_sum"] or 0),
            int(u_row["non_active_units"] or 0),
            int(u_row["retired_units"] or 0),
        )

    def _verify_rollback_generation_parity_off_lock(
        self,
        *,
        adapter: DerivedGraphProjectionSyncPort,
        projection_name: str,
        generation_id: int,
    ) -> tuple[int, int, int, int, int]:
        """Verify complete global digest parity and zero tombstone leaks off-lock before rollback."""
        with self._pools.memory_connection() as conn:
            watermark = self._capture_rollback_watermark(conn, projection_name=projection_name)
            tomb_rows = conn.execute(
                """
                SELECT tenant_id, memory_unit_id, source_version
                FROM orbi_memory.memory_units
                WHERE deletion_state != 'ACTIVE'
                ORDER BY tenant_id ASC, memory_unit_id ASC
                """
            ).fetchall()

        pg_digest = self._graph_fact_store.compute_authoritative_projection_digest(tenant_id=None)
        try:
            adapter_digest = adapter.compute_generation_digest(
                projection_name=projection_name,
                generation_id=generation_id,
                tenant_id=None,
                timeout_seconds=self._adapter_timeout_seconds,
            )
        except Exception as exc:
            raise MemoryProjectionLifecycleError(
                f"Cannot verify adapter digest parity for rollback target ({projection_name!r}, gen={generation_id}): {type(exc).__name__}",
                code="ADAPTER_UNHEALTHY",
                retryable=True,
            ) from exc

        if (
            adapter_digest.digest_sha256 != pg_digest.digest_sha256
            or adapter_digest.unit_count != pg_digest.unit_count
            or adapter_digest.assertion_count != pg_digest.assertion_count
            or adapter_digest.edge_source_count != pg_digest.edge_source_count
        ):
            raise MemoryProjectionLifecycleError(
                f"Cannot roll back to diverged generation ({projection_name!r}, gen={generation_id}): "
                f"PG(units={pg_digest.unit_count}, assertions={pg_digest.assertion_count}, edges={pg_digest.edge_source_count}) != "
                f"Adapter(units={adapter_digest.unit_count}, assertions={adapter_digest.assertion_count}, edges={adapter_digest.edge_source_count}); "
                "use PG-only rollback (target_generation_id=None) and run a fresh rebuild",
                code="ROLLBACK_GENERATION_DIVERGED",
                retryable=False,
            )

        tombs_by_tenant: dict[UUID, dict[UUID, int]] = {}
        for trow in tomb_rows:
            tombs_by_tenant.setdefault(trow["tenant_id"], {})[trow["memory_unit_id"]] = int(
                trow["source_version"]
            )
        for tid, v_map in tombs_by_tenant.items():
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
                raise MemoryProjectionLifecycleError(
                    f"Cannot verify tombstone absence for rollback target ({projection_name!r}, gen={generation_id}): {type(exc).__name__}",
                    code="ADAPTER_UNHEALTHY",
                    retryable=True,
                ) from exc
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
                raise MemoryProjectionLifecycleError(
                    f"Cannot roll back to generation ({projection_name!r}, gen={generation_id}) "
                    f"with unverified or leaked tombstones: {err_reason}",
                    code="ROLLBACK_GENERATION_DIVERGED",
                    retryable=False,
                )
        return watermark

    def rollback_projection_target(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        target_generation_id: int | None = None,
    ) -> ProjectionTargetRecord:
        """Roll back serving to a prior verified unsealed generation (in ``SHADOW``) or PG-only (``None``).

        - ``target_generation_id=None``: atomically clears ``serving_generation_id`` and sets ``DRAINING``
          (immediate fallback to authoritative PostgreSQL query adapter).
        - ``target_generation_id=G``: strictly allowed only from ``SHADOW`` or ``ACTIVE`` (never
          ``DRAINING`` or ``DISABLED`` where outbox events were skipped/cancelled); rejects sealed,
          decommissioned, unbuilt, or diverged generations by proving full global digest parity and
          zero tombstone leakage off-lock and revalidating zero concurrent drift under ``L3.5 EXCL``.
        """
        if target_generation_id is not None and (
            not isinstance(target_generation_id, int)
            or isinstance(target_generation_id, bool)
            or target_generation_id < 1
        ):
            raise ValueError("target_generation_id must be None or a positive integer")

        pname = self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action="ROLLBACK_PROJECTION_TARGET",
            expected_projection_name=projection_name,
            expected_generation_id=target_generation_id,
            expected_op_id=None,
        )

        pre_verify_watermark: tuple[int, int, int, int, int] | None = None
        if target_generation_id is not None:
            # Fast read-only status preflight (revalidated under L3.5 EXCL -> L4 FOR UPDATE below).
            with self._pools.memory_connection() as conn:
                preflight = conn.execute(
                    """
                    SELECT status, active_generation_id
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    """,
                    (pname,),
                ).fetchone()
            if preflight is None:
                raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")
            if str(preflight["status"]) not in ("SHADOW", "ACTIVE"):
                raise MemoryProjectionLifecycleError(
                    f"Cannot roll back target {pname!r} to generation {target_generation_id} from "
                    f"status={preflight['status']}; target must be SHADOW or ACTIVE (run a fresh rebuild instead)",
                    code="INVALID_TARGET_STATUS_FOR_ROLLBACK",
                    retryable=False,
                )

            adapter = self._require_healthy_adapter(pname)
            try:
                empty_probe = adapter.verify_generation_empty(
                    projection_name=pname,
                    generation_id=target_generation_id,
                    timeout_seconds=self._adapter_timeout_seconds,
                )
            except Exception as exc:
                raise MemoryProjectionLifecycleError(
                    f"Cannot verify adapter seal state for rollback target ({pname!r}, gen={target_generation_id}): {type(exc).__name__}",
                    code="ADAPTER_UNHEALTHY",
                    retryable=True,
                ) from exc
            if bool(getattr(empty_probe, "generation_sealed", False)):
                raise MemoryProjectionLifecycleError(
                    f"Cannot roll back to permanently sealed generation ({pname!r}, gen={target_generation_id})",
                    code="CANNOT_ROLLBACK_TO_SEALED_GENERATION",
                    retryable=False,
                )

            pre_verify_watermark = self._verify_rollback_generation_parity_off_lock(
                adapter=adapter,
                projection_name=pname,
                generation_id=target_generation_id,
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
                    f"""
                    SELECT {_PROJECTION_TARGET_COLUMNS}
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {pname!r}")

                active_build = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, list(_IN_PROGRESS_BUILD_STATUSES)),
                ).fetchone()
                if active_build is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot roll back {pname!r} while a rebuild is in progress; cancel rebuild first",
                        code="ACTIVE_BUILD_IN_PROGRESS",
                        retryable=True,
                    )

                prior_serving = target_row.get("serving_generation_id")
                prior_status = str(target_row["status"])

                if target_generation_id is None:
                    if prior_status == "DISABLED":
                        raise MemoryProjectionLifecycleError(
                            f"Target {pname!r} is already DISABLED",
                            code="TARGET_ALREADY_DISABLED",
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

                    updated = conn.execute(
                        f"""
                        UPDATE orbi_memory.memory_projection_targets
                        SET status = 'DRAINING',
                            serving_generation_id = NULL,
                            updated_at = %s
                        WHERE projection_name = %s
                        RETURNING {_PROJECTION_TARGET_COLUMNS}
                        """,
                        (db_now_2, pname),
                    ).fetchone()
                    assert updated is not None

                    self._audit_service.record_event(
                        correlation_id=capability.correlation_id,
                        tenant_id=None,
                        event_type="memory.projection_lifecycle.rolled_back_to_pg_only",
                        actor=capability.operator_principal,
                        outcome=AuditOutcome.SUCCESS,
                        details={
                            "projection_name": pname,
                            "prior_status": prior_status,
                            "prior_serving_generation_id": prior_serving,
                            "capability_id": str(capability.capability_id),
                        },
                        conn=conn,
                        created_at=db_now_2,
                    )
                    return _row_to_target(updated)

                # Rolling back to a specific prior generation G:
                if prior_status not in ("SHADOW", "ACTIVE"):
                    raise MemoryProjectionLifecycleError(
                        f"Cannot roll back target {pname!r} to generation {target_generation_id} from "
                        f"status={prior_status}; target must be SHADOW or ACTIVE",
                        code="INVALID_TARGET_STATUS_FOR_ROLLBACK",
                        retryable=False,
                    )
                active_gen = int(target_row["active_generation_id"] or 0)
                if target_generation_id > active_gen:
                    raise MemoryProjectionLifecycleError(
                        f"Rollback generation {target_generation_id} exceeds active_generation_id={active_gen}",
                        code="GENERATION_ABOVE_ACTIVE",
                        retryable=False,
                    )
                if _is_generation_decommissioned_in_pg(
                    conn,
                    projection_name=pname,
                    generation_id=target_generation_id,
                    target_row=target_row,
                ):
                    raise MemoryProjectionLifecycleError(
                        f"Cannot roll back to decommissioned generation ({pname!r}, gen={target_generation_id})",
                        code="CANNOT_ROLLBACK_TO_DECOMMISSIONED_GENERATION",
                        retryable=False,
                    )
                open_decomm = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status = ANY(%s)
                    LIMIT 1
                    """,
                    (pname, target_generation_id, list(_INCOMPLETE_OP_STATUSES)),
                ).fetchone()
                if open_decomm is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot roll back to ({pname!r}, gen={target_generation_id}) while decommission op is active",
                        code="DECOMMISSION_IN_PROGRESS",
                        retryable=True,
                    )

                ready_build = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status = 'READY'
                    LIMIT 1
                    """,
                    (pname, target_generation_id),
                ).fetchone()
                if ready_build is None and (
                    prior_serving is None or int(prior_serving) != target_generation_id
                ):
                    raise MemoryProjectionLifecycleError(
                        f"Generation ({pname!r}, gen={target_generation_id}) has no READY build record; cannot roll back",
                        code="GENERATION_NOT_READY",
                        retryable=False,
                    )

                # Revalidate zero pending/processing/DLQ outbox rows for target_generation_id
                # AND zero concurrent PG mutations since off-lock parity proof!
                unsettled_outbox = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_sync_outbox
                    WHERE target_consumer = 'GRAPH_PROJECTION'
                      AND target_projection_name = %s
                      AND generation_id = %s
                      AND status IN ('PENDING', 'PROCESSING', 'DEAD_LETTERED')
                    LIMIT 1
                    """,
                    (pname, target_generation_id),
                ).fetchone()
                if unsettled_outbox is not None:
                    raise MemoryProjectionLifecycleError(
                        f"Cannot roll back to ({pname!r}, gen={target_generation_id}) while outbox rows remain unsettled",
                        code="ROLLBACK_GENERATION_DIVERGED",
                        retryable=True,
                    )
                current_watermark = self._capture_rollback_watermark(conn, projection_name=pname)
                if pre_verify_watermark is None or current_watermark != pre_verify_watermark:
                    raise MemoryProjectionLifecycleError(
                        f"Concurrent memory mutations occurred during rollback parity verification for ({pname!r}, gen={target_generation_id}); retry or rebuild",
                        code="ROLLBACK_GENERATION_DIVERGED",
                        retryable=True,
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
                    generation_id=target_generation_id,
                    target_row=target_row,
                    extra_timestamps=(db_now_2,),
                )
                # Conservative SHADOW status after rollback so drift/parity can be checked before promotion;
                # active_generation_id stays monotonic (NEVER decremented!).
                updated = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_targets
                    SET status = 'SHADOW',
                        serving_generation_id = %s,
                        updated_at = %s
                    WHERE projection_name = %s
                    RETURNING {_PROJECTION_TARGET_COLUMNS}
                    """,
                    (target_generation_id, audit_ts, pname),
                ).fetchone()
                assert updated is not None

                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=None,
                    event_type="memory.projection.cutover",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "projection_name": pname,
                        "generation_id": str(target_generation_id),
                        "rollback": True,
                        "prior_serving_generation_id": prior_serving,
                        "target_created_at": target_row["created_at"].isoformat(),
                        "capability_id": str(capability.capability_id),
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
                return _row_to_target(updated)
        except MemoryAuthorizationError:
            self._auth_guard.audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="ROLLBACK_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=target_generation_id,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise
