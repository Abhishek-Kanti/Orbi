"""MOD-10 M6.7 Stage 3: Derived Graph Projection Sync Worker & Deletion Receipt Reconciler.

Implements:
- Three-phase ``GRAPH_PROJECTION`` outbox consumer (Claim TX -> Adapter I/O outside DB locks ->
  Canonical Phase 3 TX ``L2 -> L3.5 -> L4 -> L7``) with lease-token + worker-ID fencing.
- Scoped ``(target_projection_name, generation_id)`` P1->P2 sweeps and P3/P4 claims.
- Dual ``DRAINING`` / ``DISABLED`` policy: cancels queued ``GRAPH_UPSERT`` / ``GRAPH_RETIRE``
  while continuing ``GRAPH_DELETE`` until verified absence or valid decommission proof.
- Three-phase late-overlapping deletion receipt reconciliation (``reconcile_deletion_receipt_for_request``
  and periodic bounded ``reconcile_deletion_receipts``) guaranteeing at-most-once terminal
  ``VERIFIED_ABSENT`` receipt transitions under canonical ``L1 -> L2 -> L3.5 -> L4 -> L6`` locks.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod10_memory.errors import (
    GraphProjectionAdapterConflictError,
    GraphProjectionError,
    LeaseBudgetExceededError,
)
from orbi.modules.mod10_memory.models import (
    DeletionReceiptReconcileSummary,
    GraphProjectionReconcileSummary,
)
from orbi.modules.mod10_memory.ports import DerivedGraphProjectionSyncPort
from orbi.modules.mod10_memory.projection_diagnostics import (
    GraphProjectionErrorCategory,
    format_projection_error,
    sanitize_projection_diagnostic_text,
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.store import (
    _IN_PROGRESS_BUILD_STATUSES,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
    MemoryFoundationStore,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory.projection_worker")

_MIN_REMAINING_LEASE_BUDGET_SECONDS = 0.05
_TERMINAL_RECEIPT_STATUSES: frozenset[str] = frozenset(
    {"VERIFIED_ABSENT", "DECOMMISSIONED_VERIFIED"}
)


class GraphProjectionSyncWorker:
    """Outbox consumer and 3-phase deletion-receipt reconciler for ``GRAPH_PROJECTION`` targets."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        adapters: Mapping[str, DerivedGraphProjectionSyncPort],
        audit_service: AuditService,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        adapter_timeout_seconds: float = 5.0,
        monotonic_clock: Callable[[], float] | None = None,
        on_before_adapter_io: Callable[[Mapping[str, Any]], None] | None = None,
        on_after_adapter_io: Callable[[Mapping[str, Any]], None] | None = None,
        on_before_receipt_tx: Callable[[UUID, str, int], None] | None = None,
    ) -> None:
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if adapter_timeout_seconds <= 0:
            raise ValueError("adapter_timeout_seconds must be > 0")
        self._pools = pools
        self._store = store
        self._adapters: dict[str, DerivedGraphProjectionSyncPort] = dict(adapters)
        self._audit_service = audit_service
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._max_attempts = int(max_attempts)
        self._adapter_timeout_seconds = float(adapter_timeout_seconds)
        self._monotonic = monotonic_clock or time.monotonic
        self._on_before_adapter_io = on_before_adapter_io
        self._on_after_adapter_io = on_after_adapter_io
        self._on_before_receipt_tx = on_before_receipt_tx

    @property
    def registered_projection_names(self) -> tuple[str, ...]:
        """Return sorted projection names wired to this worker."""
        return tuple(sorted(self._adapters))

    def _compute_effective_timeout(self, lease_deadline: float, operation: str) -> float:
        remaining = lease_deadline - self._monotonic()
        if remaining <= _MIN_REMAINING_LEASE_BUDGET_SECONDS:
            raise LeaseBudgetExceededError(
                f"Remaining lease budget ({remaining:.3f}s) insufficient for {operation}"
            )
        return min(self._adapter_timeout_seconds, remaining)

    def _discover_active_scopes(
        self,
        *,
        projection_name: str | None = None,
        generation_id: int | None = None,
    ) -> list[tuple[str, int]]:
        """Discover ``(projection_name, generation_id)`` scopes that have wired adapters."""
        if projection_name is not None and generation_id is not None:
            if projection_name not in self._adapters:
                return []
            return [(projection_name, int(generation_id))]

        target_names = (
            [projection_name]
            if projection_name is not None and projection_name in self._adapters
            else sorted(self._adapters)
        )
        if not target_names:
            return []

        scopes: set[tuple[str, int]] = set()
        with self._pools.memory_connection() as conn:
            trows = conn.execute(
                """
                SELECT projection_name, active_generation_id, serving_generation_id
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = ANY(%s)
                ORDER BY projection_name ASC
                """,
                (target_names,),
            ).fetchall()
            for r in trows:
                pname = str(r["projection_name"])
                ag = int(r["active_generation_id"] or 0)
                if ag >= 1:
                    scopes.add((pname, ag))
                sg = r.get("serving_generation_id")
                if sg is not None and int(sg) >= 1:
                    scopes.add((pname, int(sg)))

            orows = conn.execute(
                """
                SELECT DISTINCT target_projection_name, generation_id
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = ANY(%s)
                  AND generation_id IS NOT NULL
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (target_names,),
            ).fetchall()
            for r in orows:
                scopes.add((str(r["target_projection_name"]), int(r["generation_id"])))

        if generation_id is not None:
            scopes = {(p, g) for (p, g) in scopes if g == int(generation_id)}
        return sorted(scopes)

    def reconcile_once(
        self,
        *,
        worker_id: str = "mod10-graph-projection-worker",
        batch_size: int = 20,
        lease_ttl_seconds: float | None = None,
        max_attempts: int | None = None,
        ignore_backoff: bool = False,
        tenant_id: UUID | None = None,
        projection_name: str | None = None,
        generation_id: int | None = None,
        reconcile_receipts: bool = True,
        receipt_batch_size: int = 25,
        correlation_id: UUID | None = None,
    ) -> GraphProjectionReconcileSummary:
        """Run P1->P2 sweeps, P3/P4 scoped batch claims, event execution, and receipt reconciliation."""
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        eff_ttl = float(lease_ttl_seconds if lease_ttl_seconds is not None else self._lease_ttl_seconds)
        eff_max_attempts = int(max_attempts if max_attempts is not None else self._max_attempts)
        if eff_ttl <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        if eff_max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        corr_id = correlation_id or uuid4()

        scopes = self._discover_active_scopes(
            projection_name=projection_name,
            generation_id=generation_id,
        )

        claimed_total = 0
        processed_total = 0
        stale_rejected_total = 0
        cancelled_total = 0
        retried_total = 0
        dead_lettered_total = 0
        stale_lease_total = 0
        swept_cancelled_total = 0
        swept_dead_lettered_total = 0
        receipts_verified_total = 0
        receipts_blocked_dlq_total = 0
        receipts_pending_total = 0

        for scope_proj, scope_gen in scopes:
            swept_c, swept_d = self._store._sweep_cancelled_and_exhausted_outbox_rows(
                target_consumer="GRAPH_PROJECTION",
                legacy_op_type="GRAPH_UPSERT",
                max_attempts=eff_max_attempts,
                batch_size=batch_size,
                actor=f"system:{worker_id}",
                correlation_id=corr_id,
                tenant_id=tenant_id,
                target_projection_name=scope_proj,
                generation_id=scope_gen,
            )
            swept_cancelled_total += swept_c
            swept_dead_lettered_total += swept_d

            claimed_rows = self._store._claim_outbox_batch_tx(
                target_consumer="GRAPH_PROJECTION",
                legacy_op_type="GRAPH_UPSERT",
                worker_id=worker_id,
                batch_size=batch_size,
                lease_ttl_seconds=eff_ttl,
                max_attempts=eff_max_attempts,
                ignore_backoff=ignore_backoff,
                tenant_id=tenant_id,
                target_projection_name=scope_proj,
                generation_id=scope_gen,
            )
            claimed_total += len(claimed_rows)
            for claimed in claimed_rows:
                outcome = self._execute_claimed_event(
                    claimed=claimed,
                    worker_id=worker_id,
                    actor=f"system:{worker_id}",
                    lease_ttl_seconds=eff_ttl,
                    max_attempts=eff_max_attempts,
                    correlation_id=corr_id,
                )
                if outcome == "processed":
                    processed_total += 1
                elif outcome == "stale_rejected":
                    processed_total += 1
                    stale_rejected_total += 1
                elif outcome == "cancelled":
                    cancelled_total += 1
                elif outcome == "retried":
                    retried_total += 1
                elif outcome == "dead_lettered":
                    dead_lettered_total += 1
                elif outcome == "stale_lease":
                    stale_lease_total += 1

        if reconcile_receipts:
            rec_summary = self.reconcile_deletion_receipts(
                batch_size=receipt_batch_size,
                tenant_id=tenant_id,
                projection_name=projection_name,
                generation_id=generation_id,
                actor=f"system:{worker_id}",
                correlation_id=corr_id,
            )
            receipts_verified_total += rec_summary.verified_absent
            receipts_blocked_dlq_total += rec_summary.blocked_dead_lettered
            receipts_pending_total += rec_summary.pending_events

        return GraphProjectionReconcileSummary(
            claimed=claimed_total,
            processed=processed_total,
            stale_rejected=stale_rejected_total,
            cancelled_draining_or_deleted=cancelled_total,
            retried=retried_total,
            dead_lettered=dead_lettered_total,
            stale_lease=stale_lease_total,
            swept_cancelled=swept_cancelled_total,
            swept_dead_lettered=swept_dead_lettered_total,
            receipts_verified_absent=receipts_verified_total,
            receipts_blocked_dead_lettered=receipts_blocked_dlq_total,
            receipts_pending=receipts_pending_total,
        )

    def process_single_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        worker_id: str = "mod10-graph-projection-worker",
        lease_ttl_seconds: float | None = None,
        max_attempts: int | None = None,
        correlation_id: UUID | None = None,
    ) -> str:
        """Claim and execute one specific ``GRAPH_PROJECTION`` event by ID."""
        eff_ttl = float(lease_ttl_seconds if lease_ttl_seconds is not None else self._lease_ttl_seconds)
        eff_max_attempts = int(max_attempts if max_attempts is not None else self._max_attempts)
        corr_id = correlation_id or uuid4()

        claimed = self._store._claim_single_outbox_event_tx(
            tenant_id=tenant_id,
            event_id=event_id,
            target_consumer="GRAPH_PROJECTION",
            legacy_op_type="GRAPH_UPSERT",
            worker_id=worker_id,
            lease_ttl_seconds=eff_ttl,
            max_attempts=eff_max_attempts,
        )
        if claimed is None:
            return "not_claimed"
        return self._execute_claimed_event(
            claimed=claimed,
            worker_id=worker_id,
            actor=f"system:{worker_id}",
            lease_ttl_seconds=eff_ttl,
            max_attempts=eff_max_attempts,
            correlation_id=corr_id,
        )

    def _execute_claimed_event(
        self,
        *,
        claimed: Mapping[str, Any],
        worker_id: str,
        actor: str,
        lease_ttl_seconds: float,
        max_attempts: int,
        correlation_id: UUID,
    ) -> str:
        """Execute a claimed ``GRAPH_PROJECTION`` event with zero DB locks held during adapter I/O."""
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        lease_token: UUID = claimed["lease_token"]
        op_type = str(claimed["op_type"])
        projection_name = claimed.get("target_projection_name")
        raw_generation_id = claimed.get("generation_id")
        event_source_version = int(claimed["source_version"])
        lease_deadline = self._monotonic() + float(lease_ttl_seconds)

        # Fail closed immediately on malformed NULL generation_id (dead-letter without calling adapter).
        if not isinstance(projection_name, str) or not projection_name.strip():
            return self._finalize_failure_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                actor=actor,
                projection_name=None,
                generation_id=None,
                op_type=op_type,
                source_version=event_source_version,
                max_attempts=max_attempts,
                exc=GraphProjectionAdapterConflictError(
                    "Missing target_projection_name on GRAPH_PROJECTION event",
                    category=GraphProjectionErrorCategory.MALFORMED_EVENT_METADATA.value,
                ),
                force_dead_letter=True,
                correlation_id=correlation_id,
            )

        pname = projection_name.strip()
        if raw_generation_id is None or int(raw_generation_id) < 1:
            outcome = self._finalize_failure_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                actor=actor,
                projection_name=pname,
                generation_id=None,
                op_type=op_type,
                source_version=event_source_version,
                max_attempts=max_attempts,
                exc=GraphProjectionAdapterConflictError(
                    "NULL or invalid generation_id on GRAPH_PROJECTION event",
                    category=GraphProjectionErrorCategory.MISSING_GENERATION_ID.value,
                ),
                force_dead_letter=True,
                correlation_id=correlation_id,
            )
            return outcome

        gen_id = int(raw_generation_id)

        # Phase 2A: Short read-only DB pre-I/O verification TX (commits BEFORE external adapter I/O!).
        with self._pools.memory_connection() as conn:
            outbox_check = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                outbox_check is None
                or outbox_check["status"] != "PROCESSING"
                or outbox_check["lease_token"] != lease_token
                or outbox_check["claimed_by_worker_id"] != worker_id
            ):
                return "stale_lease"
            if bool(outbox_check["cancel_requested"]):
                return self._finalize_cancel_tx(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    event_id=event_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    projection_name=pname,
                )

            target_row = conn.execute(
                """
                SELECT status, active_generation_id, serving_generation_id
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                """,
                (pname,),
            ).fetchone()
            target_status = str(target_row["status"]) if target_row is not None else "DISABLED"

            # Dual DRAINING/DISABLED worker policy:
            # Cancel queued GRAPH_UPSERT / GRAPH_RETIRE; CONTINUE processing GRAPH_DELETE!
            if op_type in ("GRAPH_UPSERT", "GRAPH_RETIRE") and target_status in (
                "DRAINING",
                "DISABLED",
            ):
                return self._finalize_cancel_tx(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    event_id=event_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    projection_name=pname,
                )

            snapshot = self._store.graph_fact_store.load_unit_projection_snapshot(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                conn=conn,
            )

        # Pre-I/O authoritative state checks (outside DB TX):
        # Never project deleted/missing units on GRAPH_UPSERT / GRAPH_RETIRE.
        if op_type in ("GRAPH_UPSERT", "GRAPH_RETIRE"):
            if snapshot is None or snapshot.deletion_state != "ACTIVE":
                return self._finalize_cancel_tx(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    event_id=event_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    projection_name=pname,
                )

        # Phase 2B: External adapter I/O — ZERO database transactions or locks held!
        adapter = self._adapters.get(pname)
        if adapter is None:
            return self._finalize_failure_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                actor=actor,
                projection_name=pname,
                generation_id=gen_id,
                op_type=op_type,
                source_version=event_source_version,
                max_attempts=max_attempts,
                exc=GraphProjectionAdapterConflictError(
                    f"No projection adapter registered for {pname!r}",
                    category=GraphProjectionErrorCategory.ADAPTER_UNAVAILABLE.value,
                ),
                force_dead_letter=False,
                correlation_id=correlation_id,
            )

        if self._on_before_adapter_io is not None:
            self._on_before_adapter_io(claimed)

        try:
            eff_timeout = self._compute_effective_timeout(lease_deadline, op_type)
            if op_type == "GRAPH_UPSERT":
                assert snapshot is not None
                if snapshot.is_retired:
                    apply_res = adapter.retire_unit_projection(
                        projection_name=pname,
                        generation_id=gen_id,
                        tenant_id=tenant_id,
                        memory_unit_id=memory_unit_id,
                        source_version=max(event_source_version, snapshot.source_version),
                        timeout_seconds=eff_timeout,
                    )
                else:
                    apply_res = adapter.upsert_unit_projection(
                        projection_name=pname,
                        generation_id=gen_id,
                        snapshot=snapshot,
                        timeout_seconds=eff_timeout,
                    )
            elif op_type == "GRAPH_RETIRE":
                assert snapshot is not None
                apply_res = adapter.retire_unit_projection(
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    source_version=max(event_source_version, snapshot.source_version),
                    timeout_seconds=eff_timeout,
                )
            elif op_type == "GRAPH_DELETE":
                effective_v_del = (
                    max(event_source_version, snapshot.source_version)
                    if snapshot is not None
                    else event_source_version
                )
                apply_res = adapter.delete_unit_sources(
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    source_version=effective_v_del,
                    timeout_seconds=eff_timeout,
                )
            else:
                raise GraphProjectionAdapterConflictError(
                    f"Unsupported GRAPH_PROJECTION op_type: {op_type!r}",
                    category=GraphProjectionErrorCategory.MALFORMED_EVENT_METADATA.value,
                )
        except Exception as exc:
            outcome = self._finalize_failure_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                actor=actor,
                projection_name=pname,
                generation_id=gen_id,
                op_type=op_type,
                source_version=event_source_version,
                max_attempts=max_attempts,
                exc=exc,
                force_dead_letter=(
                    isinstance(exc, GraphProjectionAdapterConflictError)
                    and exc.category == GraphProjectionErrorCategory.MALFORMED_EVENT_METADATA.value
                ),
                correlation_id=correlation_id,
            )
            # Post-commit receipt reconciliation on DEAD_LETTERED GRAPH_DELETE (separate TX!).
            if op_type == "GRAPH_DELETE" and outcome == "dead_lettered":
                self._trigger_receipt_reconciliation_for_unit(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    projection_name=pname,
                    generation_id=gen_id,
                    actor=actor,
                    correlation_id=correlation_id,
                )
            return outcome

        if self._on_after_adapter_io is not None:
            self._on_after_adapter_io(claimed)

        # Stage 4: permanently sealed generation rejects GRAPH_UPSERT / GRAPH_RETIRE -> CANCELLED.
        if bool(getattr(apply_res, "generation_sealed_rejected", False)) and op_type in (
            "GRAPH_UPSERT",
            "GRAPH_RETIRE",
        ):
            return self._finalize_cancel_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                projection_name=pname,
            )

        # Phase 3: Canonical Lock-Ordered Completion TX (L2 -> L3.5 -> L4 -> L7).
        # Commits BEFORE triggering receipt reconciliation (never locks L6 while holding L7!).
        outcome = self._finalize_success_tx(
            tenant_id=tenant_id,
            memory_unit_id=memory_unit_id,
            event_id=event_id,
            lease_token=lease_token,
            worker_id=worker_id,
            projection_name=pname,
            op_type=op_type,
            stale_rejected=bool(apply_res.stale_rejected),
        )

        if op_type == "GRAPH_DELETE" and outcome in ("processed", "stale_rejected"):
            self._trigger_receipt_reconciliation_for_unit(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                projection_name=pname,
                generation_id=gen_id,
                actor=actor,
                correlation_id=correlation_id,
            )
        return outcome

    def _finalize_cancel_tx(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        event_id: UUID,
        lease_token: UUID,
        worker_id: str,
        projection_name: str,
    ) -> str:
        """Canonical Phase 3 TX (L2 -> L3.5 -> L4 -> L7) transitioning a leased row to CANCELLED."""
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR SHARE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            conn.execute(
                """
                SELECT projection_name
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR SHARE
                """,
                (projection_name,),
            ).fetchone()
            locked = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                locked is None
                or locked["status"] != "PROCESSING"
                or locked["lease_token"] != lease_token
                or locked["claimed_by_worker_id"] != worker_id
            ):
                return "stale_lease"
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'CANCELLED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    processed_at = COALESCE(processed_at, now()),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )
        return "cancelled"

    def _finalize_success_tx(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        event_id: UUID,
        lease_token: UUID,
        worker_id: str,
        projection_name: str,
        op_type: str,
        stale_rejected: bool,
    ) -> str:
        """Canonical Phase 3 TX (L2 -> L3.5 -> L4 -> L7) marking a leased row PROCESSED or CANCELLED."""
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR SHARE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            conn.execute(
                """
                SELECT projection_name
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR SHARE
                """,
                (projection_name,),
            ).fetchone()
            locked = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                locked is None
                or locked["status"] != "PROCESSING"
                or locked["lease_token"] != lease_token
                or locked["claimed_by_worker_id"] != worker_id
            ):
                return "stale_lease"

            if bool(locked["cancel_requested"]) and op_type != "GRAPH_DELETE":
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(processed_at, now()),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "cancelled"

            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = NULL,
                    processed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )
        return "stale_rejected" if stale_rejected else "processed"

    def _finalize_failure_tx(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        event_id: UUID,
        lease_token: UUID,
        worker_id: str,
        actor: str,
        projection_name: str | None,
        generation_id: int | None,
        op_type: str,
        source_version: int,
        max_attempts: int,
        exc: BaseException,
        force_dead_letter: bool,
        correlation_id: UUID,
    ) -> str:
        """Canonical Phase 3 Failure TX (L2 -> L3.5 -> L4 -> L7) with structured sanitized diagnostics."""
        err_category, err_text = format_projection_error(exc)
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR SHARE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            if projection_name:
                conn.execute(
                    """
                    SELECT projection_name
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR SHARE
                    """,
                    (projection_name,),
                ).fetchone()
            locked = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, attempt_count, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                locked is None
                or locked["status"] != "PROCESSING"
                or locked["lease_token"] != lease_token
                or locked["claimed_by_worker_id"] != worker_id
            ):
                return "stale_lease"

            if bool(locked["cancel_requested"]) and op_type != "GRAPH_DELETE":
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(processed_at, now()),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "cancelled"

            current_attempt = int(locked["attempt_count"])
            exhausted = bool(force_dead_letter) or current_attempt >= int(max_attempts)
            new_status = "DEAD_LETTERED" if exhausted else "PENDING"
            backoff_seconds = min(60.0, float(2 ** min(current_attempt, 6)))

            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = %s,
                    next_attempt_at = now() + (%s::double precision * interval '1 second'),
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (new_status, backoff_seconds, err_text, tenant_id, event_id),
            )
            if exhausted:
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.dlq.graph_projection_dead_lettered",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "event_id": str(event_id),
                        "memory_unit_id": str(memory_unit_id),
                        "op_type": op_type,
                        "projection_name": projection_name,
                        "generation_id": generation_id,
                        "source_version": source_version,
                        "attempt_count": current_attempt,
                        "error_category": err_category.value,
                        "error_summary": err_text[:200],
                    },
                    conn=conn,
                )

        log_event(
            _LOGGER,
            logging.ERROR if exhausted else logging.WARNING,
            "memory.graph_projection.event_failed",
            f"Graph projection sync failed ({new_status})",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "event_id": str(event_id),
                "projection_name": projection_name,
                "generation_id": generation_id,
                "op_type": op_type,
                "attempt_count": current_attempt,
                "status": new_status,
                "error_category": err_category.value,
            },
        )
        return "dead_lettered" if exhausted else "retried"

    def _trigger_receipt_reconciliation_for_unit(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        projection_name: str,
        generation_id: int,
        actor: str,
        correlation_id: UUID,
    ) -> None:
        """Discover all non-COMPLETED deletion requests referencing ``memory_unit_id`` and reconcile receipts."""
        with self._pools.memory_connection() as conn:
            req_rows = conn.execute(
                """
                SELECT deletion_request_id
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s
                  AND status != 'COMPLETED'
                  AND %s = ANY(target_memory_unit_ids)
                ORDER BY deletion_request_id ASC
                """,
                (tenant_id, memory_unit_id),
            ).fetchall()
        for rrow in req_rows:
            self.reconcile_deletion_receipt_for_request(
                tenant_id=tenant_id,
                deletion_request_id=rrow["deletion_request_id"],
                projection_name=projection_name,
                generation_id=generation_id,
                actor=actor,
                correlation_id=correlation_id,
            )

    def reconcile_deletion_receipt_for_request(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        projection_name: str,
        generation_id: int,
        actor: str = "system:graph_projection_reconciler",
        correlation_id: UUID | None = None,
    ) -> str:
        """Three-phase deletion-receipt reconciler with at-most-once terminal ``VERIFIED_ABSENT`` transition.

        Handles late-overlapping deletion requests created AFTER shared ``GRAPH_DELETE`` events
        were already ``PROCESSED``. Never holds database locks during adapter I/O, never regresses
        terminal receipt states (``VERIFIED_ABSENT`` / ``DECOMMISSIONED_VERIFIED``), and blocks
        fail-closed while any lineage ``GRAPH_DELETE`` (or NULL-generation) event is ``PENDING``,
        ``PROCESSING``, or ``DEAD_LETTERED``.
        """
        if generation_id < 1:
            raise ValueError("generation_id must be >= 1")
        pname = projection_name.strip()
        if not pname:
            raise ValueError("projection_name must be non-empty")
        corr_id = correlation_id or uuid4()

        # Phase 1: Short read-only discovery TX (commits BEFORE adapter I/O!).
        with self._pools.memory_connection() as conn:
            req_row = conn.execute(
                """
                SELECT deletion_request_id, status, target_memory_unit_ids
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                return "not_found"
            if str(req_row["status"]) == "COMPLETED":
                return "already_completed"

            target_ids = tuple(sorted(dict.fromkeys(req_row["target_memory_unit_ids"] or ()), key=str))
            if not target_ids:
                return "empty_lineage"

            unit_rows = conn.execute(
                """
                SELECT memory_unit_id, deletion_state, deleted_at, source_version
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, list(target_ids)),
            ).fetchall()
            if len(unit_rows) != len(target_ids) or any(
                str(u["deletion_state"]) == "ACTIVE" or u["deleted_at"] is None
                for u in unit_rows
            ):
                return "pending_events"
            v_del_by_unit: dict[UUID, int] = {
                u["memory_unit_id"]: int(u["source_version"]) for u in unit_rows
            }

            receipt_row = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                """,
                (deletion_request_id, tenant_id, pname, generation_id),
            ).fetchone()
            if receipt_row is not None and str(receipt_row["status"]) in _TERMINAL_RECEIPT_STATUSES:
                return "already_terminal"

            # Check for any PENDING / PROCESSING / DEAD_LETTERED GRAPH_PROJECTION events for this lineage & gen.
            blocking_rows = conn.execute(
                """
                SELECT op_type, status, generation_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND (generation_id = %s OR generation_id IS NULL)
                  AND status IN ('PENDING', 'PROCESSING', 'DEAD_LETTERED')
                """,
                (tenant_id, list(target_ids), pname, generation_id),
            ).fetchall()

        has_dlq_delete = any(
            str(r["status"]) == "DEAD_LETTERED" and str(r["op_type"]) == "GRAPH_DELETE"
            for r in blocking_rows
        )
        has_null_gen_row = any(r["generation_id"] is None for r in blocking_rows)
        has_in_flight = any(str(r["status"]) in ("PENDING", "PROCESSING") for r in blocking_rows)

        if has_dlq_delete or has_null_gen_row:
            reason_msg = (
                "[MISSING_GENERATION_ID] Blocked by NULL-generation GRAPH_PROJECTION outbox event"
                if has_null_gen_row
                else "[ADAPTER_UNAVAILABLE] Blocked by DEAD_LETTERED GRAPH_DELETE outbox event"
            )
            return self._mark_receipt_failed_reconciliation_tx(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                projection_name=pname,
                generation_id=generation_id,
                target_ids=target_ids,
                error_summary=reason_msg,
            )

        if has_in_flight:
            return "pending_events"

        # Phase 2: Full-lineage adapter verification — ZERO DB locks held!
        adapter = self._adapters.get(pname)
        if adapter is None:
            return "no_adapter"

        try:
            absence = adapter.verify_unit_sources_absent(
                projection_name=pname,
                generation_id=generation_id,
                tenant_id=tenant_id,
                memory_unit_ids=target_ids,
                required_tombstone_versions=v_del_by_unit,
                timeout_seconds=self._adapter_timeout_seconds,
            )
        except Exception as exc:
            _, err_text = format_projection_error(exc)
            self._record_receipt_non_terminal_error_tx(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                projection_name=pname,
                generation_id=generation_id,
                target_ids=target_ids,
                error_summary=err_text,
            )
            return "adapter_error"

        report_ok, report_err = validate_projection_absence_report(
            absence,
            expected_projection_name=pname,
            expected_generation_id=generation_id,
            expected_tenant_id=tenant_id,
            expected_unit_ids=target_ids,
            required_tombstone_versions=v_del_by_unit,
        )
        if not report_ok:
            summary_msg = sanitize_projection_diagnostic_text(
                f"[{report_err or 'ADAPTER_CONFLICT'}]"
                if report_err and ":" not in report_err
                else f"[{report_err.split(':', 1)[0].strip()}] {report_err.split(':', 1)[1].strip()}"
                if report_err
                else "[ADAPTER_CONFLICT] Derived projection absence verification failed"
            )
            self._record_receipt_non_terminal_error_tx(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                projection_name=pname,
                generation_id=generation_id,
                target_ids=target_ids,
                error_summary=summary_msg,
            )
            if report_err and report_err.startswith("ADAPTER_INVALID_RESPONSE"):
                return "adapter_error"
            return "still_present"

        if self._on_before_receipt_tx is not None:
            self._on_before_receipt_tx(deletion_request_id, pname, generation_id)

        # Phase 3: Canonical lock-ordered revalidation & VERIFIED_ABSENT transition TX:
        # L1 (deletion_request FOR UPDATE) -> L2 (units ASC FOR SHARE) -> L3.5 (SHARED)
        # -> L4 (targets ASC FOR SHARE) -> L6 (receipt FOR UPDATE).
        with self._pools.memory_connection() as conn:
            locked_req = conn.execute(
                """
                SELECT deletion_request_id, status, target_memory_unit_ids
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if locked_req is None:
                return "not_found"
            if str(locked_req["status"]) == "COMPLETED":
                return "already_completed"

            locked_target_ids = tuple(
                sorted(dict.fromkeys(locked_req["target_memory_unit_ids"] or ()), key=str)
            )
            if set(locked_target_ids) != set(absence.checked_memory_unit_ids):
                return "lineage_changed"

            locked_units = conn.execute(
                """
                SELECT memory_unit_id, deletion_state, deleted_at, source_version
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                ORDER BY memory_unit_id ASC
                FOR SHARE
                """,
                (tenant_id, list(locked_target_ids)),
            ).fetchall()
            if len(locked_units) != len(locked_target_ids) or any(
                str(u["deletion_state"]) == "ACTIVE" or u["deleted_at"] is None
                for u in locked_units
            ):
                return "pending_events"
            locked_v_del_by_unit = {
                u["memory_unit_id"]: int(u["source_version"]) for u in locked_units
            }
            if locked_v_del_by_unit != v_del_by_unit:
                return "lineage_changed"

            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            locked_targets = conn.execute(
                """
                SELECT projection_name, status
                FROM orbi_memory.memory_projection_targets
                ORDER BY projection_name ASC
                FOR SHARE
                """
            ).fetchall()
            target_status_map = {str(t["projection_name"]): str(t["status"]) for t in locked_targets}

            # Ensure receipt row exists under L1 FOR UPDATE, then lock it at L6 FOR UPDATE.
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_deletion_target_states (
                    deletion_request_id,
                    tenant_id,
                    projection_name,
                    generation_id,
                    target_status_at_capture,
                    status
                )
                VALUES (%s, %s, %s, %s, %s, 'PENDING')
                ON CONFLICT (deletion_request_id, projection_name, generation_id) DO NOTHING
                """,
                (
                    deletion_request_id,
                    tenant_id,
                    pname,
                    generation_id,
                    target_status_map.get(pname, "DISABLED"),
                ),
            )
            locked_receipt = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                FOR UPDATE
                """,
                (deletion_request_id, tenant_id, pname, generation_id),
            ).fetchone()
            if locked_receipt is None:
                return "not_found"
            if str(locked_receipt["status"]) in _TERMINAL_RECEIPT_STATUSES:
                return "already_terminal"

            # Revalidate under canonical locks: no active build that could re-project an older snapshot.
            active_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND generation_id = %s
                  AND status = ANY(%s)
                  AND (tenant_id IS NULL OR tenant_id = %s)
                LIMIT 1
                """,
                (pname, generation_id, list(_IN_PROGRESS_BUILD_STATUSES), tenant_id),
            ).fetchone()
            if active_build is not None:
                return "pending_events"

            # Revalidate under canonical locks: no PENDING, PROCESSING, DEAD_LETTERED, or NULL-gen events.
            recheck_blocking = conn.execute(
                """
                SELECT op_type, status, generation_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND (generation_id = %s OR generation_id IS NULL)
                  AND status IN ('PENDING', 'PROCESSING', 'DEAD_LETTERED')
                """,
                (tenant_id, list(locked_target_ids), pname, generation_id),
            ).fetchall()
            if any(
                r["generation_id"] is None
                or (str(r["status"]) == "DEAD_LETTERED" and str(r["op_type"]) == "GRAPH_DELETE")
                for r in recheck_blocking
            ):
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_deletion_target_states
                    SET status = 'FAILED_REQUIRES_RECONCILIATION',
                        attempt_count = attempt_count + 1,
                        last_error = %s,
                        updated_at = now()
                    WHERE deletion_request_id = %s
                      AND tenant_id = %s
                      AND projection_name = %s
                      AND generation_id = %s
                      AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                    """,
                    (
                        "[ADAPTER_UNAVAILABLE] Blocked by DEAD_LETTERED or NULL-gen GRAPH_DELETE event",
                        deletion_request_id,
                        tenant_id,
                        pname,
                        generation_id,
                    ),
                )
                return "blocked_dead_lettered"
            if any(str(r["status"]) in ("PENDING", "PROCESSING") for r in recheck_blocking):
                return "pending_events"

            # At-most-once terminal receipt transition -> VERIFIED_ABSENT!
            updated = conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_target_states
                SET status = 'VERIFIED_ABSENT',
                    verified_absent_at = now(),
                    attempt_count = attempt_count + 1,
                    last_error = NULL,
                    updated_at = now()
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                  AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                RETURNING 1
                """,
                (deletion_request_id, tenant_id, pname, generation_id),
            ).fetchone()
            if updated is None:
                return "already_terminal"

            # Non-lifecycle audit event (NOT memory.projection.% so Source-4 inventory stays clean).
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                event_type="memory.deletion.projection_verified_absent",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "projection_name": pname,
                    "generation_id": generation_id,
                    "verified_unit_count": len(locked_target_ids),
                },
                conn=conn,
            )
        return "verified_absent"

    def _mark_receipt_failed_reconciliation_tx(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        projection_name: str,
        generation_id: int,
        target_ids: tuple[UUID, ...],
        error_summary: str,
    ) -> str:
        """Canonical L1 -> L2 -> L6 TX transitioning non-terminal receipt to FAILED_REQUIRES_RECONCILIATION."""
        sanitized = sanitize_projection_diagnostic_text(error_summary)
        with self._pools.memory_connection() as conn:
            req = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req is None or str(req["status"]) == "COMPLETED":
                return "already_completed"
            if target_ids:
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    ORDER BY memory_unit_id ASC
                    FOR SHARE
                    """,
                    (tenant_id, list(target_ids)),
                ).fetchall()
            locked_rec = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                FOR UPDATE
                """,
                (deletion_request_id, tenant_id, projection_name, generation_id),
            ).fetchone()
            if locked_rec is None:
                return "blocked_dead_lettered"
            if str(locked_rec["status"]) in _TERMINAL_RECEIPT_STATUSES:
                return "already_terminal"
            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_target_states
                SET status = 'FAILED_REQUIRES_RECONCILIATION',
                    attempt_count = attempt_count + 1,
                    last_error = %s,
                    updated_at = now()
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                  AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                """,
                (sanitized, deletion_request_id, tenant_id, projection_name, generation_id),
            )
        return "blocked_dead_lettered"

    def _record_receipt_non_terminal_error_tx(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        projection_name: str,
        generation_id: int,
        target_ids: tuple[UUID, ...],
        error_summary: str,
    ) -> None:
        """Canonical L1 -> L2 -> L6 TX recording sanitized diagnostic error without regressing terminal state."""
        sanitized = sanitize_projection_diagnostic_text(error_summary)
        with self._pools.memory_connection() as conn:
            req = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req is None or str(req["status"]) == "COMPLETED":
                return
            if target_ids:
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    ORDER BY memory_unit_id ASC
                    FOR SHARE
                    """,
                    (tenant_id, list(target_ids)),
                ).fetchall()
            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_target_states
                SET attempt_count = attempt_count + 1,
                    last_error = %s,
                    updated_at = now()
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                  AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                """,
                (sanitized, deletion_request_id, tenant_id, projection_name, generation_id),
            )

    def reconcile_deletion_receipts(
        self,
        *,
        batch_size: int = 25,
        tenant_id: UUID | None = None,
        projection_name: str | None = None,
        generation_id: int | None = None,
        actor: str = "system:graph_projection_reconciler",
        correlation_id: UUID | None = None,
    ) -> DeletionReceiptReconcileSummary:
        """Periodic bounded sweep reconciling non-terminal deletion receipts (including late overlaps)."""
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        corr_id = correlation_id or uuid4()

        clauses: list[str] = [
            "s.status IN ('PENDING', 'FAILED_REQUIRES_RECONCILIATION')",
            "r.status IN ('PENDING_PROPAGATION', 'FAILED_REQUIRES_RECONCILIATION')",
        ]
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("s.tenant_id = %s")
            params.append(tenant_id)
        if projection_name is not None:
            clauses.append("s.projection_name = %s")
            params.append(projection_name)
        if generation_id is not None:
            clauses.append("s.generation_id = %s")
            params.append(int(generation_id))
        params.append(int(batch_size))

        with self._pools.memory_connection() as conn:
            candidates = conn.execute(
                f"""
                SELECT s.deletion_request_id,
                       s.tenant_id,
                       s.projection_name,
                       s.generation_id
                FROM orbi_memory.memory_deletion_target_states s
                JOIN orbi_memory.memory_deletion_requests r
                  ON r.deletion_request_id = s.deletion_request_id
                 AND r.tenant_id = s.tenant_id
                WHERE {" AND ".join(clauses)}
                ORDER BY s.updated_at ASC, s.deletion_request_id ASC, s.projection_name ASC, s.generation_id ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()

        verified_absent = 0
        still_present = 0
        pending_events = 0
        blocked_dead_lettered = 0
        already_terminal = 0
        adapter_errors = 0
        skipped_no_adapter = 0

        for cand in candidates:
            outcome = self.reconcile_deletion_receipt_for_request(
                tenant_id=cand["tenant_id"],
                deletion_request_id=cand["deletion_request_id"],
                projection_name=str(cand["projection_name"]),
                generation_id=int(cand["generation_id"]),
                actor=actor,
                correlation_id=corr_id,
            )
            if outcome == "verified_absent":
                verified_absent += 1
            elif outcome == "still_present":
                still_present += 1
            elif outcome in ("pending_events", "lineage_changed"):
                pending_events += 1
            elif outcome == "blocked_dead_lettered":
                blocked_dead_lettered += 1
            elif outcome in ("already_terminal", "already_completed"):
                already_terminal += 1
            elif outcome == "adapter_error":
                adapter_errors += 1
            elif outcome == "no_adapter":
                skipped_no_adapter += 1

        return DeletionReceiptReconcileSummary(
            scanned=len(candidates),
            verified_absent=verified_absent,
            still_present=still_present,
            pending_events=pending_events,
            blocked_dead_lettered=blocked_dead_lettered,
            already_terminal=already_terminal,
            adapter_errors=adapter_errors,
            skipped_no_adapter=skipped_no_adapter,
        )

    def reconcile_deletion_request_receipts(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str = "system:graph_projection_reconciler",
        correlation_id: UUID | None = None,
    ) -> DeletionReceiptReconcileSummary:
        """Reconcile all non-terminal receipts for a specific deletion request (e.g., on PENDING_PROPAGATION entry)."""
        corr_id = correlation_id or uuid4()
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT projection_name, generation_id
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND status IN ('PENDING', 'FAILED_REQUIRES_RECONCILIATION')
                ORDER BY projection_name ASC, generation_id ASC
                """,
                (deletion_request_id, tenant_id),
            ).fetchall()

        verified_absent = 0
        still_present = 0
        pending_events = 0
        blocked_dead_lettered = 0
        already_terminal = 0
        adapter_errors = 0
        skipped_no_adapter = 0
        for row in rows:
            outcome = self.reconcile_deletion_receipt_for_request(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                projection_name=str(row["projection_name"]),
                generation_id=int(row["generation_id"]),
                actor=actor,
                correlation_id=corr_id,
            )
            if outcome == "verified_absent":
                verified_absent += 1
            elif outcome == "still_present":
                still_present += 1
            elif outcome in ("pending_events", "lineage_changed"):
                pending_events += 1
            elif outcome == "blocked_dead_lettered":
                blocked_dead_lettered += 1
            elif outcome in ("already_terminal", "already_completed"):
                already_terminal += 1
            elif outcome == "adapter_error":
                adapter_errors += 1
            elif outcome == "no_adapter":
                skipped_no_adapter += 1

        return DeletionReceiptReconcileSummary(
            scanned=len(rows),
            verified_absent=verified_absent,
            still_present=still_present,
            pending_events=pending_events,
            blocked_dead_lettered=blocked_dead_lettered,
            already_terminal=already_terminal,
            adapter_errors=adapter_errors,
            skipped_no_adapter=skipped_no_adapter,
        )
