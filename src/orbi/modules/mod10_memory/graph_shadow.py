"""MOD-10 M6.7 Stage 5 (Increment 3): Opt-in, read-only, timeout-bounded shadow graph query adapter.

Implements ``KnowledgeGraphQueryPort`` wrapping the authoritative primary
``PostgresKnowledgeGraphQueryAdapter`` alongside an optional derived shadow target view:
- **Disabled by default** (``enabled=False``, ``sample_rate=0.0``, ``timeout_ms=250.0``).
- **Primary PostgreSQL always produces the sole user-facing response** — shadow results are NEVER
  returned to callers, and shadow timeouts/errors NEVER degrade primary retrieval availability.
- Applies identical Phase B authorization (``graph_authz`` + ``BranchAuthzFilter``) when an
  ``authz_gate`` and ``auth_ctx`` comparison is invoked, logging strictly zero-plaintext
  latency and structural parity telemetry.
- Detects any shadow raw candidate referencing a ``COMPLETED`` tombstoned ``memory_unit_id``,
  emitting ``CRITICAL`` ``memory.projection.shadow_tombstone_leak_detected`` and enqueueing
  an idempotent ``GRAPH_DELETE`` outbox repair row.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.graph_authz import (
    authorize_and_reconstruct_graph,
    authorize_seed_candidates,
)
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod10_memory.ports import (
    GraphSeedCandidate,
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    RawGraphSubgraph,
)
from orbi.modules.mod10_memory.projection_decommission import GlobalProjectionOperatorAuthGuard
from orbi.modules.mod10_memory.store import (
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory.graph_shadow")

ShadowTargetResolver = Callable[[], tuple[str, int, KnowledgeGraphQueryPort] | None]


@dataclass(frozen=True)
class ShadowComparisonSnapshot:
    """Zero-plaintext parity & latency metrics for the most recent shadow query execution."""

    operation: str
    projection_name: str
    generation_id: int
    primary_latency_ms: float
    shadow_latency_ms: float | None
    primary_count: int
    shadow_count: int | None
    exact_id_parity: bool | None
    tombstone_leaks_detected: int = 0
    timed_out: bool = False
    shed: bool = False
    error_type: str | None = None


class ShadowGraphQueryAdapter:
    """Read-only, fail-open shadow query wrapper preserving PostgreSQL as the sole live source."""

    def __init__(
        self,
        *,
        primary: KnowledgeGraphQueryPort,
        shadow_resolver: ShadowTargetResolver | None = None,
        pools: DatabasePools | None = None,
        audit_service: AuditService | None = None,
        enabled: bool = False,
        sample_rate: float = 0.0,
        timeout_ms: float = 250.0,
        max_concurrency: int = 2,
        rng: Callable[[], float] | None = None,
    ) -> None:
        if sample_rate < 0.0 or sample_rate > 1.0:
            raise ValueError("sample_rate must be in [0.0, 1.0]")
        if timeout_ms <= 0.0:
            raise ValueError("timeout_ms must be > 0")
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self._primary = primary
        self._shadow_resolver = shadow_resolver
        self._pools = pools
        self._audit_service = audit_service
        self._enabled = bool(enabled)
        self._sample_rate = float(sample_rate)
        self._timeout_seconds = float(timeout_ms) / 1000.0
        self._max_concurrency = int(max_concurrency)
        self._rng = rng or random.random
        self._executor = ThreadPoolExecutor(
            max_workers=self._max_concurrency,
            thread_name_prefix="orbi-graph-shadow",
        )
        self._concurrency_sem = threading.Semaphore(self._max_concurrency)
        self._stats_lock = threading.Lock()
        self._total_shadow_runs = 0
        self._total_parity_matches = 0
        self._total_parity_mismatches = 0
        self._total_timeouts = 0
        self._total_shed = 0
        self._total_errors = 0
        self._total_tombstone_leaks = 0
        self._last_comparison: ShadowComparisonSnapshot | None = None

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def stats(self) -> dict[str, int]:
        with self._stats_lock:
            return {
                "total_shadow_runs": self._total_shadow_runs,
                "total_parity_matches": self._total_parity_matches,
                "total_parity_mismatches": self._total_parity_mismatches,
                "total_timeouts": self._total_timeouts,
                "total_shed": self._total_shed,
                "total_errors": self._total_errors,
                "total_tombstone_leaks": self._total_tombstone_leaks,
            }

    @property
    def last_comparison(self) -> ShadowComparisonSnapshot | None:
        with self._stats_lock:
            return self._last_comparison

    def close(self) -> None:
        self._executor.shutdown(wait=False, cancel_futures=True)

    def _submit_bounded(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Future[Any] | None:
        """Non-blocking admission control: immediately shed when all shadow workers are saturated."""
        if not self._concurrency_sem.acquire(blocking=False):
            return None

        def _guarded_run() -> Any:
            try:
                return fn(*args, **kwargs)
            finally:
                self._concurrency_sem.release()

        try:
            return self._executor.submit(_guarded_run)
        except Exception:
            self._concurrency_sem.release()
            raise

    def _should_sample(self) -> bool:
        if not self._enabled or self._shadow_resolver is None or self._sample_rate <= 0.0:
            return False
        if self._sample_rate >= 1.0:
            return True
        return self._rng() < self._sample_rate

    def _resolve_shadow_target(self) -> tuple[str, int, KnowledgeGraphQueryPort] | None:
        if self._shadow_resolver is None:
            return None
        try:
            return self._shadow_resolver()
        except Exception:
            return None

    def _check_shadow_tombstone_leaks(
        self,
        *,
        tenant_id: UUID,
        projection_name: str,
        generation_id: int,
        candidate_unit_ids: set[UUID],
    ) -> int:
        """Detect any shadow-returned source referencing a COMPLETED tombstoned unit and enqueue GRAPH_DELETE."""
        if not candidate_unit_ids or self._pools is None:
            return 0
        with self._pools.memory_connection() as conn:
            leaked_rows = conn.execute(
                """
                SELECT memory_unit_id, source_version
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND deletion_state = 'COMPLETED'
                ORDER BY memory_unit_id ASC
                """,
                (tenant_id, list(candidate_unit_ids)),
            ).fetchall()
        if not leaked_rows:
            return 0

        corr_id = uuid4()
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
            for lrow in leaked_rows:
                uid = lrow["memory_unit_id"]
                v_del = max(1, int(lrow["source_version"]))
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
                    (tenant_id, uid, projection_name, generation_id),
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
                            tenant_id,
                            uid,
                            projection_name,
                            generation_id,
                            v_del,
                            Jsonb(
                                {
                                    "memory_unit_id": str(uid),
                                    "projection_name": projection_name,
                                    "generation_id": generation_id,
                                    "source_version": v_del,
                                    "origin": "shadow_graph_query_adapter",
                                }
                            ),
                        ),
                    )
                if self._audit_service is not None:
                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=tenant_id,
                        event_type="memory.projection.shadow_tombstone_leak_detected",
                        actor="system:shadow_graph_query_adapter",
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "projection_name": projection_name,
                            "generation_id": str(generation_id),
                            "memory_unit_id": str(uid),
                            "source_version": v_del,
                            "severity": "CRITICAL",
                        },
                        conn=conn,
                        created_at=audit_ts,
                    )
        return len(leaked_rows)

    def _record_snapshot(self, snap: ShadowComparisonSnapshot) -> None:
        with self._stats_lock:
            self._total_shadow_runs += 1
            if snap.shed:
                self._total_shed += 1
            elif snap.timed_out:
                self._total_timeouts += 1
            elif snap.error_type is not None:
                self._total_errors += 1
            elif snap.exact_id_parity is True:
                self._total_parity_matches += 1
            elif snap.exact_id_parity is False:
                self._total_parity_mismatches += 1
            self._total_tombstone_leaks += snap.tombstone_leaks_detected
            self._last_comparison = snap

        log_event(
            _LOGGER,
            logging.WARNING
            if (snap.timed_out or snap.shed or snap.error_type or snap.tombstone_leaks_detected)
            else logging.DEBUG,
            "memory.graph.shadow_comparison",
            f"Shadow {snap.operation} ({snap.projection_name}, gen={snap.generation_id}): parity={snap.exact_id_parity}",
            module="MOD-10",
            metadata={
                "operation": snap.operation,
                "projection_name": snap.projection_name,
                "generation_id": snap.generation_id,
                "primary_latency_ms": round(snap.primary_latency_ms, 2),
                "shadow_latency_ms": (
                    round(snap.shadow_latency_ms, 2) if snap.shadow_latency_ms is not None else None
                ),
                "primary_count": snap.primary_count,
                "shadow_count": snap.shadow_count,
                "exact_id_parity": snap.exact_id_parity,
                "tombstone_leaks_detected": snap.tombstone_leaks_detected,
                "timed_out": snap.timed_out,
                "shed": snap.shed,
                "error_type": snap.error_type,
            },
        )

    # ------------------------------------------------------------------
    # KnowledgeGraphQueryPort Implementation (Primary Always Served!)
    # ------------------------------------------------------------------

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        t0 = time.monotonic()
        primary_res = self._primary.find_seed_entities(
            tenant_id=tenant_id,
            terms=terms,
            explicit_entity_ids=explicit_entity_ids,
            limit=limit,
        )
        primary_ms = (time.monotonic() - t0) * 1000.0

        if not self._should_sample():
            return primary_res

        resolved = self._resolve_shadow_target()
        if resolved is None:
            return primary_res
        pname, gen_id, shadow_port = resolved

        s0 = time.monotonic()
        try:
            fut = self._submit_bounded(
                shadow_port.find_seed_entities,
                tenant_id=tenant_id,
                terms=tuple(terms),
                explicit_entity_ids=tuple(explicit_entity_ids),
                limit=limit,
            )
            if fut is None:
                self._record_snapshot(
                    ShadowComparisonSnapshot(
                        operation="find_seed_entities",
                        projection_name=pname,
                        generation_id=gen_id,
                        primary_latency_ms=primary_ms,
                        shadow_latency_ms=None,
                        primary_count=len(primary_res),
                        shadow_count=None,
                        exact_id_parity=None,
                        shed=True,
                        error_type="ShadowCapacityExhausted",
                    )
                )
                return primary_res
            shadow_res = fut.result(timeout=self._timeout_seconds)
            shadow_ms = (time.monotonic() - s0) * 1000.0
            shadow_unit_ids = {
                uid for cand in shadow_res for uid in cand.source_memory_unit_ids
            }
            leaks = self._check_shadow_tombstone_leaks(
                tenant_id=tenant_id,
                projection_name=pname,
                generation_id=gen_id,
                candidate_unit_ids=shadow_unit_ids,
            )
            primary_eids = {c.entity_id for c in primary_res}
            shadow_eids = {c.entity_id for c in shadow_res}
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="find_seed_entities",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=shadow_ms,
                    primary_count=len(primary_eids),
                    shadow_count=len(shadow_eids),
                    exact_id_parity=(primary_eids == shadow_eids),
                    tombstone_leaks_detected=leaks,
                )
            )
        except FuturesTimeoutError:
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="find_seed_entities",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=None,
                    primary_count=len(primary_res),
                    shadow_count=None,
                    exact_id_parity=None,
                    timed_out=True,
                    error_type="TimeoutError",
                )
            )
        except Exception as exc:
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="find_seed_entities",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=None,
                    primary_count=len(primary_res),
                    shadow_count=None,
                    exact_id_parity=None,
                    error_type=type(exc).__name__,
                )
            )
        return primary_res

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        t0 = time.monotonic()
        primary_res = self._primary.traverse_subgraph(tenant_id=tenant_id, query=query)
        primary_ms = (time.monotonic() - t0) * 1000.0

        if not self._should_sample():
            return primary_res

        resolved = self._resolve_shadow_target()
        if resolved is None:
            return primary_res
        pname, gen_id, shadow_port = resolved

        s0 = time.monotonic()
        try:
            fut = self._submit_bounded(
                shadow_port.traverse_subgraph,
                tenant_id=tenant_id,
                query=query,
            )
            if fut is None:
                self._record_snapshot(
                    ShadowComparisonSnapshot(
                        operation="traverse_subgraph",
                        projection_name=pname,
                        generation_id=gen_id,
                        primary_latency_ms=primary_ms,
                        shadow_latency_ms=None,
                        primary_count=len(primary_res.entities),
                        shadow_count=None,
                        exact_id_parity=None,
                        shed=True,
                        error_type="ShadowCapacityExhausted",
                    )
                )
                return primary_res
            shadow_res = fut.result(timeout=self._timeout_seconds)
            shadow_ms = (time.monotonic() - s0) * 1000.0
            shadow_unit_ids: set[UUID] = set()
            for ent in shadow_res.entities:
                for a in ent.assertions:
                    shadow_unit_ids.add(a.memory_unit_id)
            for edge in shadow_res.edges:
                for src in edge.sources:
                    shadow_unit_ids.add(src.memory_unit_id)

            leaks = self._check_shadow_tombstone_leaks(
                tenant_id=tenant_id,
                projection_name=pname,
                generation_id=gen_id,
                candidate_unit_ids=shadow_unit_ids,
            )
            primary_eids = {e.entity_id for e in primary_res.entities}
            shadow_eids = {e.entity_id for e in shadow_res.entities}
            primary_edges = {(e.from_entity_id, e.predicate, e.to_entity_id) for e in primary_res.edges}
            shadow_edges = {(e.from_entity_id, e.predicate, e.to_entity_id) for e in shadow_res.edges}
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="traverse_subgraph",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=shadow_ms,
                    primary_count=len(primary_eids),
                    shadow_count=len(shadow_eids),
                    exact_id_parity=(primary_eids == shadow_eids and primary_edges == shadow_edges),
                    tombstone_leaks_detected=leaks,
                )
            )
        except FuturesTimeoutError:
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="traverse_subgraph",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=None,
                    primary_count=len(primary_res.entities),
                    shadow_count=None,
                    exact_id_parity=None,
                    timed_out=True,
                    error_type="TimeoutError",
                )
            )
        except Exception as exc:
            self._record_snapshot(
                ShadowComparisonSnapshot(
                    operation="traverse_subgraph",
                    projection_name=pname,
                    generation_id=gen_id,
                    primary_latency_ms=primary_ms,
                    shadow_latency_ms=None,
                    primary_count=len(primary_res.entities),
                    shadow_count=None,
                    exact_id_parity=None,
                    error_type=type(exc).__name__,
                )
            )
        return primary_res

    def compare_authorized_parity(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        authz_gate: BranchAuthzFilter,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        max_hops: int = 2,
        active_belief_only: bool = True,
    ) -> dict[str, Any]:
        """Explicit read-only diagnostic comparing primary vs shadow AFTER identical Phase B authz."""
        p_raw_seeds = self._primary.find_seed_entities(
            tenant_id=auth_ctx.tenant_id,
            terms=terms,
            explicit_entity_ids=explicit_entity_ids,
        )
        p_seeds, p_fc, _ = authorize_seed_candidates(
            auth_ctx=auth_ctx,
            candidates=p_raw_seeds,
            authz_gate=authz_gate,
            active_belief_only=active_belief_only,
        )
        p_sub = (
            self._primary.traverse_subgraph(
                tenant_id=auth_ctx.tenant_id,
                query=GraphTraversalQuery(seed_entity_ids=p_seeds, max_hops=max_hops),
            )
            if p_seeds and not p_fc
            else RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=())
        )
        p_trav = authorize_and_reconstruct_graph(
            auth_ctx=auth_ctx,
            subgraph=p_sub,
            authz_gate=authz_gate,
            max_hops=max_hops,
            active_belief_only=active_belief_only,
        )

        resolved = self._resolve_shadow_target()
        if resolved is None:
            return {
                "shadow_available": False,
                "primary_seed_count": len(p_seeds),
                "primary_entity_count": len(p_trav.entities),
            }
        pname, gen_id, shadow_port = resolved
        s_raw_seeds = shadow_port.find_seed_entities(
            tenant_id=auth_ctx.tenant_id,
            terms=terms,
            explicit_entity_ids=explicit_entity_ids,
        )
        s_seeds, s_fc, _ = authorize_seed_candidates(
            auth_ctx=auth_ctx,
            candidates=s_raw_seeds,
            authz_gate=authz_gate,
            active_belief_only=active_belief_only,
        )
        s_sub = (
            shadow_port.traverse_subgraph(
                tenant_id=auth_ctx.tenant_id,
                query=GraphTraversalQuery(seed_entity_ids=s_seeds, max_hops=max_hops),
            )
            if s_seeds and not s_fc
            else RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=())
        )
        s_trav = authorize_and_reconstruct_graph(
            auth_ctx=auth_ctx,
            subgraph=s_sub,
            authz_gate=authz_gate,
            max_hops=max_hops,
            active_belief_only=active_belief_only,
        )
        p_eids = {e.entity_id for e in p_trav.entities}
        s_eids = {e.entity_id for e in s_trav.entities}
        p_edges = {(e.from_entity_id, e.predicate, e.to_entity_id) for e in p_trav.edges}
        s_edges = {(e.from_entity_id, e.predicate, e.to_entity_id) for e in s_trav.edges}
        return {
            "shadow_available": True,
            "projection_name": pname,
            "generation_id": gen_id,
            "authorized_seed_parity": set(p_seeds) == set(s_seeds),
            "authorized_entity_parity": p_eids == s_eids,
            "authorized_edge_parity": p_edges == s_edges,
            "primary_entity_count": len(p_eids),
            "shadow_entity_count": len(s_eids),
            "primary_edge_count": len(p_edges),
            "shadow_edge_count": len(s_edges),
        }
