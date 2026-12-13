"""MOD-10 M6.7 Stage 5 (Increment 3): Bounded, read-only derived graph projection drift auditor.

Performs idempotent, bounded parity and tombstone-leakage checks for serving (``SHADOW`` / ``ACTIVE``)
derived graph projections without ever silently mutating authoritative PostgreSQL memory units or
auto-triggering unauthorized rebuilds:
1. Priority-0 tombstone-leakage scan over ``COMPLETED`` tombstones via
   ``adapter.verify_unit_sources_absent`` -> emits ``CRITICAL`` ``memory.projection.tombstone_drift``
   and enqueues an idempotent ``GRAPH_DELETE`` outbox repair row.
2. Bounded per-tenant structural digest parity scan comparing
   ``PostgresAuthoritativeGraphFactStore.compute_authoritative_projection_digest`` against
   ``adapter.compute_generation_digest`` -> classifies drift and updates ``last_verified_at`` and
   ``last_drift_count`` strictly on ``SHADOW`` / ``ACTIVE`` targets (never touching ``DISABLED``
   or ``decommission_proof``).
3. External adapter I/O always executes strictly outside PostgreSQL transactions and locks.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod10_memory.ports import (
    DerivedGraphProjectionSyncPort,
    ProjectionAbsenceReport,
)
from orbi.modules.mod10_memory.projection_decommission import (
    GlobalProjectionOperatorAuthGuard,
    _validate_projection_name,
)
from orbi.modules.mod10_memory.projection_diagnostics import (
    sanitize_projection_diagnostic_text,
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.store import (
    MemoryFoundationStore,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory.projection_drift")

DriftClassification = Literal[
    "CLEAN",
    "TOMBSTONE_LEAK",
    "DIGEST_MISMATCH",
    "ADAPTER_UNAVAILABLE",
    "ADAPTER_INVALID_RESPONSE",
]


@dataclass(frozen=True)
class ProjectionDriftAuditReport:
    """Zero-plaintext structured summary of one bounded drift audit pass."""

    projection_name: str
    generation_id: int
    classification: DriftClassification
    tombstones_checked: int = 0
    tombstone_leaks_detected: int = 0
    unverified_absence_batches: int = 0
    graph_delete_repairs_enqueued: int = 0
    tenants_checked: int = 0
    digest_mismatch_tenants: tuple[UUID, ...] = ()
    total_drift_count: int = 0
    rebuilds_triggered: int = 0
    authoritative_mutations: int = 0
    error_type: str | None = None


class ProjectionDriftAuditor:
    """Bounded, idempotent drift auditor for ``SHADOW`` and ``ACTIVE`` derived graph projections."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        audit_service: AuditService,
        adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        adapter_timeout_seconds: float = 5.0,
        tombstone_batch_size: int = 50,
        tenant_batch_size: int = 50,
    ) -> None:
        if adapter_timeout_seconds <= 0.0:
            raise ValueError("adapter_timeout_seconds must be > 0")
        if tombstone_batch_size < 1:
            raise ValueError("tombstone_batch_size must be >= 1")
        if tenant_batch_size < 1:
            raise ValueError("tenant_batch_size must be >= 1")
        self._pools = pools
        self._store = store
        self._audit_service = audit_service
        self._adapters: dict[str, DerivedGraphProjectionSyncPort] = (
            dict(adapters) if adapters else {}
        )
        self._adapter_timeout_seconds = float(adapter_timeout_seconds)
        self._tombstone_batch_size = int(tombstone_batch_size)
        self._tenant_batch_size = int(tenant_batch_size)
        self._cursor_lock = threading.Lock()
        self._tombstone_cursors: dict[tuple[str, UUID | None], UUID] = {}
        self._tenant_cursors: dict[str, UUID] = {}

    def audit_all_serving_targets(
        self,
        *,
        tenant_id: UUID | None = None,
        tombstone_batch_size: int | None = None,
        tenant_batch_size: int | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[ProjectionDriftAuditReport, ...]:
        """Run bounded drift audits across all currently serving (``SHADOW`` / ``ACTIVE``) targets."""
        corr_id = correlation_id or uuid4()
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT projection_name
                FROM orbi_memory.memory_projection_targets
                WHERE status IN ('SHADOW', 'ACTIVE')
                  AND serving_generation_id IS NOT NULL
                ORDER BY projection_name ASC
                """
            ).fetchall()
        reports: list[ProjectionDriftAuditReport] = []
        for row in rows:
            rep = self.audit_target(
                projection_name=str(row["projection_name"]),
                tenant_id=tenant_id,
                tombstone_batch_size=tombstone_batch_size,
                tenant_batch_size=tenant_batch_size,
                correlation_id=corr_id,
            )
            if rep is not None:
                reports.append(rep)
        return tuple(reports)

    def audit_target(
        self,
        *,
        projection_name: str,
        tenant_id: UUID | None = None,
        tombstone_batch_size: int | None = None,
        tenant_batch_size: int | None = None,
        actor: str = "system:projection_drift_auditor",
        correlation_id: UUID | None = None,
    ) -> ProjectionDriftAuditReport | None:
        """Audit one serving (``SHADOW`` / ``ACTIVE``) target generation; returns ``None`` if not serving."""
        pname = _validate_projection_name(projection_name)
        tomb_limit = int(
            tombstone_batch_size if tombstone_batch_size is not None else self._tombstone_batch_size
        )
        tenant_limit = int(
            tenant_batch_size if tenant_batch_size is not None else self._tenant_batch_size
        )
        if tomb_limit < 1 or tenant_limit < 1:
            raise ValueError("Batch sizes must be >= 1")
        corr_id = correlation_id or uuid4()

        with self._pools.memory_connection() as conn:
            target_row = conn.execute(
                """
                SELECT projection_name, status, active_generation_id, serving_generation_id, created_at
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                """,
                (pname,),
            ).fetchone()
        if (
            target_row is None
            or str(target_row["status"]) not in ("SHADOW", "ACTIVE")
            or target_row.get("serving_generation_id") is None
        ):
            return None
        gen_id = int(target_row["serving_generation_id"])

        adapter = self._adapters.get(pname)
        if adapter is None:
            return ProjectionDriftAuditReport(
                projection_name=pname,
                generation_id=gen_id,
                classification="ADAPTER_UNAVAILABLE",
                error_type="NO_ADAPTER_REGISTERED",
            )

        # 1. Load bounded COMPLETED tombstones & bounded tenant list with fair rotating keyset cursors (zero locks).
        tomb_cursor_key = (pname, tenant_id)
        with self._cursor_lock:
            after_tomb_id = self._tombstone_cursors.get(tomb_cursor_key)
            after_tenant_id = self._tenant_cursors.get(pname) if tenant_id is None else None

        with self._pools.memory_connection() as conn:
            def _fetch_tombstones(after_uid: UUID | None) -> list[dict[str, Any]]:
                clauses = ["deletion_state = 'COMPLETED'"]
                params: list[Any] = []
                if tenant_id is not None:
                    clauses.append("tenant_id = %s")
                    params.append(tenant_id)
                if after_uid is not None:
                    clauses.append("memory_unit_id > %s")
                    params.append(after_uid)
                params.append(tomb_limit + 1)
                return conn.execute(
                    f"""
                    SELECT tenant_id, memory_unit_id, source_version
                    FROM orbi_memory.memory_units
                    WHERE {" AND ".join(clauses)}
                    ORDER BY memory_unit_id ASC
                    LIMIT %s
                    """,
                    tuple(params),
                ).fetchall()

            raw_tomb_rows = _fetch_tombstones(after_tomb_id)
            if not raw_tomb_rows and after_tomb_id is not None:
                raw_tomb_rows = _fetch_tombstones(None)
            tomb_has_more = len(raw_tomb_rows) > tomb_limit
            tomb_rows = raw_tomb_rows[:tomb_limit]
            next_tomb_cursor: UUID | None = (
                tomb_rows[-1]["memory_unit_id"] if (tomb_has_more and tomb_rows) else None
            )

            next_tenant_cursor: UUID | None = None
            if tenant_id is not None:
                tenant_ids = [tenant_id]
            else:
                def _fetch_tenants(after_tid: UUID | None) -> list[dict[str, Any]]:
                    if after_tid is not None:
                        return conn.execute(
                            """
                            SELECT DISTINCT tenant_id
                            FROM orbi_memory.memory_units
                            WHERE tenant_id > %s
                            ORDER BY tenant_id ASC
                            LIMIT %s
                            """,
                            (after_tid, tenant_limit + 1),
                        ).fetchall()
                    return conn.execute(
                        """
                        SELECT DISTINCT tenant_id
                        FROM orbi_memory.memory_units
                        ORDER BY tenant_id ASC
                        LIMIT %s
                        """,
                        (tenant_limit + 1,),
                    ).fetchall()

                raw_t_rows = _fetch_tenants(after_tenant_id)
                if not raw_t_rows and after_tenant_id is not None:
                    raw_t_rows = _fetch_tenants(None)
                tenant_has_more = len(raw_t_rows) > tenant_limit
                t_rows = raw_t_rows[:tenant_limit]
                tenant_ids = [r["tenant_id"] for r in t_rows]
                next_tenant_cursor = (
                    tenant_ids[-1] if (tenant_has_more and tenant_ids) else None
                )

        with self._cursor_lock:
            if next_tomb_cursor is not None:
                self._tombstone_cursors[tomb_cursor_key] = next_tomb_cursor
            else:
                self._tombstone_cursors.pop(tomb_cursor_key, None)
            if tenant_id is None:
                if next_tenant_cursor is not None:
                    self._tenant_cursors[pname] = next_tenant_cursor
                else:
                    self._tenant_cursors.pop(pname, None)

        # 2. Priority-0 Tombstone Leakage Scan (ZERO DB locks held during adapter I/O!).
        tombs_by_tenant: dict[UUID, dict[UUID, int]] = {}
        for tr in tomb_rows:
            tombs_by_tenant.setdefault(tr["tenant_id"], {})[tr["memory_unit_id"]] = int(
                tr["source_version"]
            )

        tombstone_leaks: list[tuple[UUID, UUID, int, int, int]] = []
        unverified_absence_issues: list[tuple[UUID, int, str, bool]] = []
        for tid, v_map in tombs_by_tenant.items():
            unit_ids = list(v_map.keys())
            try:
                report = adapter.verify_unit_sources_absent(
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=tid,
                    memory_unit_ids=unit_ids,
                    required_tombstone_versions=v_map,
                    timeout_seconds=self._adapter_timeout_seconds,
                )
            except Exception as exc:
                return ProjectionDriftAuditReport(
                    projection_name=pname,
                    generation_id=gen_id,
                    classification="ADAPTER_UNAVAILABLE",
                    tombstones_checked=len(tomb_rows),
                    error_type=type(exc).__name__,
                )

            ok, err_reason = validate_projection_absence_report(
                report,
                expected_projection_name=pname,
                expected_generation_id=gen_id,
                expected_tenant_id=tid,
                expected_unit_ids=unit_ids,
                required_tombstone_versions=v_map,
                require_resurrection_fence=False,
            )
            if not ok:
                is_invalid_response = (err_reason or "").startswith("ADAPTER_INVALID_RESPONSE")
                # Only enqueue GRAPH_DELETE repairs for specific, validated leaked unit IDs
                # from a scope-matching report; never invent unit identities!
                matched_specific_leaks = False
                if (
                    not is_invalid_response
                    and isinstance(report, ProjectionAbsenceReport)
                    and report.projection_name == pname
                    and report.generation_id == gen_id
                    and report.tenant_id == tid
                    and report.remaining_unit_ids
                ):
                    for leaked_uid in report.remaining_unit_ids:
                        if isinstance(leaked_uid, UUID) and leaked_uid in v_map:
                            tombstone_leaks.append(
                                (
                                    tid,
                                    leaked_uid,
                                    v_map[leaked_uid],
                                    int(report.remaining_assertion_count),
                                    int(report.remaining_edge_source_count),
                                )
                            )
                            matched_specific_leaks = True
                if not matched_specific_leaks:
                    unverified_absence_issues.append(
                        (
                            tid,
                            len(unit_ids),
                            sanitize_projection_diagnostic_text(
                                err_reason or "ADAPTER_INVALID_RESPONSE: absence report failed validation"
                            ),
                            is_invalid_response,
                        )
                    )

        # Enqueue idempotent GRAPH_DELETE repairs & emit CRITICAL tombstone_drift audit for leaks/unverified batches.
        repairs_enqueued = 0
        if tombstone_leaks or unverified_absence_issues:
            repairs_enqueued = self._record_tombstone_leaks_and_enqueue_repairs(
                projection_name=pname,
                generation_id=gen_id,
                leaks=tombstone_leaks,
                unverified_issues=unverified_absence_issues,
                actor=actor,
                correlation_id=corr_id,
            )

        # 3. Structural Digest Parity Scan (ZERO DB locks held during adapter I/O!).
        mismatch_tenants: list[UUID] = []
        for tid in tenant_ids:
            pg_digest = self._store.graph_fact_store.compute_authoritative_projection_digest(
                tenant_id=tid
            )
            try:
                adapter_digest = adapter.compute_generation_digest(
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=tid,
                    timeout_seconds=self._adapter_timeout_seconds,
                )
            except Exception as exc:
                return ProjectionDriftAuditReport(
                    projection_name=pname,
                    generation_id=gen_id,
                    classification="ADAPTER_UNAVAILABLE",
                    tombstones_checked=len(tomb_rows),
                    tombstone_leaks_detected=len(tombstone_leaks),
                    unverified_absence_batches=len(unverified_absence_issues),
                    graph_delete_repairs_enqueued=repairs_enqueued,
                    tenants_checked=len(tenant_ids),
                    error_type=type(exc).__name__,
                )
            if (
                adapter_digest.digest_sha256 != pg_digest.digest_sha256
                or adapter_digest.unit_count != pg_digest.unit_count
                or adapter_digest.assertion_count != pg_digest.assertion_count
                or adapter_digest.edge_source_count != pg_digest.edge_source_count
            ):
                mismatch_tenants.append(tid)

        total_drift = (
            len(tombstone_leaks) + len(unverified_absence_issues) + len(mismatch_tenants)
        )
        has_invalid_absence = any(is_inv for _, _, _, is_inv in unverified_absence_issues)
        has_conflict_absence = any(not is_inv for _, _, _, is_inv in unverified_absence_issues)
        if tombstone_leaks or has_conflict_absence:
            classification: DriftClassification = "TOMBSTONE_LEAK"
        elif has_invalid_absence:
            classification = "ADAPTER_INVALID_RESPONSE"
        elif mismatch_tenants:
            classification = "DIGEST_MISMATCH"
        else:
            classification = "CLEAN"

        # 4. Persist bounded verification timestamp & drift count strictly on serving target + audit.
        with self._pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                ),
            )
            conn.execute(
                """
                UPDATE orbi_memory.memory_projection_targets
                SET last_verified_at = clock_timestamp(),
                    last_drift_count = %s,
                    updated_at = clock_timestamp()
                WHERE projection_name = %s
                  AND status IN ('SHADOW', 'ACTIVE')
                  AND serving_generation_id = %s
                """,
                (total_drift, pname, gen_id),
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                event_type="memory.drift.audit_completed",
                actor=actor,
                outcome=AuditOutcome.SUCCESS if total_drift == 0 else AuditOutcome.FAILURE,
                details={
                    "projection_name": pname,
                    "generation_id": gen_id,
                    "classification": classification,
                    "tombstones_checked": len(tomb_rows),
                    "tombstone_leaks_detected": len(tombstone_leaks),
                    "unverified_absence_batches": len(unverified_absence_issues),
                    "graph_delete_repairs_enqueued": repairs_enqueued,
                    "tenants_checked": len(tenant_ids),
                    "digest_mismatch_tenant_count": len(mismatch_tenants),
                    "total_drift_count": total_drift,
                },
                conn=conn,
            )

        log_event(
            _LOGGER,
            logging.INFO if total_drift == 0 else logging.WARNING,
            "memory.drift.audit_completed",
            f"Drift audit for ({pname!r}, gen={gen_id}): {classification} (drift={total_drift})",
            module="MOD-10",
            correlation_id=corr_id,
            metadata={
                "projection_name": pname,
                "generation_id": gen_id,
                "classification": classification,
                "total_drift_count": total_drift,
                "unverified_absence_batches": len(unverified_absence_issues),
                "graph_delete_repairs_enqueued": repairs_enqueued,
            },
        )
        return ProjectionDriftAuditReport(
            projection_name=pname,
            generation_id=gen_id,
            classification=classification,
            tombstones_checked=len(tomb_rows),
            tombstone_leaks_detected=len(tombstone_leaks),
            unverified_absence_batches=len(unverified_absence_issues),
            graph_delete_repairs_enqueued=repairs_enqueued,
            tenants_checked=len(tenant_ids),
            digest_mismatch_tenants=tuple(mismatch_tenants),
            total_drift_count=total_drift,
            error_type=("ADAPTER_INVALID_RESPONSE" if has_invalid_absence else None),
        )

    def _record_tombstone_leaks_and_enqueue_repairs(
        self,
        *,
        projection_name: str,
        generation_id: int,
        leaks: list[tuple[UUID, UUID, int, int, int]],
        unverified_issues: list[tuple[UUID, int, str, bool]] = (),  # type: ignore[assignment]
        actor: str,
        correlation_id: UUID,
    ) -> int:
        """Idempotently enqueue ``GRAPH_DELETE`` repairs & emit ``CRITICAL`` ``memory.projection.tombstone_drift``."""
        enqueued = 0
        with self._pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                ),
            )
            trow = conn.execute(
                """
                SELECT projection_name, created_at, updated_at, decommissioned_at, last_verified_at
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR SHARE
                """,
                (projection_name,),
            ).fetchone()
            audit_ts = GlobalProjectionOperatorAuthGuard.compute_strict_post_evidence_audit_ts(
                conn,
                projection_name=projection_name,
                generation_id=generation_id,
                target_row=trow,
            )
            for tid, uid, v_del, rem_assertions, rem_edges in leaks:
                existing = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND target_consumer = 'GRAPH_PROJECTION'
                      AND target_projection_name = %s
                      AND generation_id = %s
                      AND op_type = 'GRAPH_DELETE'
                      AND status IN ('PENDING', 'PROCESSING')
                    LIMIT 1
                    """,
                    (tid, uid, projection_name, generation_id),
                ).fetchone()
                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_sync_outbox (
                            event_id,
                            tenant_id,
                            memory_unit_id,
                            op_type,
                            target_consumer,
                            target_projection_name,
                            generation_id,
                            source_version,
                            payload,
                            status
                        )
                        VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, %s, %s, %s, 'PENDING')
                        """,
                        (
                            uuid4(),
                            tid,
                            uid,
                            projection_name,
                            generation_id,
                            max(1, int(v_del)),
                            Jsonb(
                                {
                                    "memory_unit_id": str(uid),
                                    "projection_name": projection_name,
                                    "generation_id": generation_id,
                                    "source_version": max(1, int(v_del)),
                                    "origin": "projection_drift_auditor",
                                }
                            ),
                        ),
                    )
                    enqueued += 1

                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tid,
                    event_type="memory.projection.tombstone_drift",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "projection_name": projection_name,
                        "generation_id": str(generation_id),
                        "memory_unit_id": str(uid),
                        "source_version": int(v_del),
                        "remaining_assertion_count": rem_assertions,
                        "remaining_edge_source_count": rem_edges,
                        "severity": "CRITICAL",
                    },
                    conn=conn,
                    created_at=audit_ts,
                )

            for tid, checked_cnt, reason_txt, is_invalid_resp in unverified_issues:
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tid,
                    event_type="memory.projection.tombstone_drift",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "projection_name": projection_name,
                        "generation_id": str(generation_id),
                        "unverified_batch": True,
                        "adapter_invalid_response": bool(is_invalid_resp),
                        "checked_unit_count": int(checked_cnt),
                        "reason": reason_txt,
                        "severity": "CRITICAL",
                    },
                    conn=conn,
                    created_at=audit_ts,
                )
        return enqueued
