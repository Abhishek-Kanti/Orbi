"""Independent pure-Python bounded reference oracle for W-C3 path exploration queries.

Loads canonical active, unretired graph facts directly from ``snapshots.jsonl`` on disk
with ZERO SQL and ZERO shared traversal code from ``pg_current_adapter.py`` or
``pg_tuned_adapter.py``.

Used to independently verify complete canonical W-C3 path results (paths, edge metadata,
complete multi-source edge provenance, visited entity profiles & assertions, and ``truncated``
semantics), especially for S100K and S500K queries that exceed the 5,000 ms statement timeout
on untuned ``pg_current``.
"""

from __future__ import annotations

import json
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.contracts import (
    EntityPathQuery,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityPathResult,
    RawEntityProfileRecord,
)


def _parse_iso_opt(raw: str | None) -> datetime | None:
    if not raw:
        return None
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


@dataclass(frozen=True)
class _OracleEdge:
    edge_id: UUID
    tenant_id: UUID
    from_entity_id: str
    predicate: str
    to_entity_id: str


@dataclass
class _TenantGraph:
    # entity_id -> (entity_type, canonical_key)
    entities: dict[str, tuple[str, str]]
    # entity_id -> list of RawEntityAssertion
    assertions: dict[str, list[RawEntityAssertion]]
    # edge_id -> _OracleEdge
    edges: dict[UUID, _OracleEdge]
    # edge_id -> list of RawEdgeSource
    edge_sources: dict[UUID, list[RawEdgeSource]]
    # from_entity_id -> list of _OracleEdge (directed outbound)
    outbound: dict[str, list[_OracleEdge]]
    # to_entity_id -> list of _OracleEdge (directed inbound, for exact reachability pruning)
    inbound: dict[str, list[_OracleEdge]]


@dataclass(frozen=True)
class OracleQueryTiming:
    """Per-query oracle verification record."""

    query_id: str
    tenant_id: str
    source_entity_id: str
    target_entity_id: str
    max_hops: int
    max_paths: int
    oracle_elapsed_ms: float
    oracle_path_count: int
    oracle_truncated: bool
    status: str  # "VERIFIED" | "MISMATCH" | "UNVERIFIED"
    detail: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "detail": self.detail,
            "max_hops": self.max_hops,
            "max_paths": self.max_paths,
            "oracle_elapsed_ms": round(self.oracle_elapsed_ms, 4),
            "oracle_path_count": self.oracle_path_count,
            "oracle_truncated": self.oracle_truncated,
            "query_id": self.query_id,
            "source_entity_id": self.source_entity_id,
            "status": self.status,
            "target_entity_id": self.target_entity_id,
            "tenant_id": self.tenant_id,
        }


class CanonicalDatasetPathOracle:
    """Independent in-memory directed simple-path oracle loaded strictly from canonical JSONL."""

    def __init__(self, dataset_dir: Path, *, tenant_filter: set[UUID] | None = None) -> None:
        self._dataset_dir = Path(dataset_dir).resolve()
        self._tenants: dict[UUID, _TenantGraph] = {}
        t0 = time.perf_counter()
        self._load(tenant_filter=tenant_filter)
        self.load_seconds: float = time.perf_counter() - t0

    def _get_or_create_tenant(self, tid: UUID) -> _TenantGraph:
        tg = self._tenants.get(tid)
        if tg is None:
            tg = _TenantGraph(
                entities={},
                assertions={},
                edges={},
                edge_sources={},
                outbound={},
                inbound={},
            )
            self._tenants[tid] = tg
        return tg

    def _load(self, *, tenant_filter: set[UUID] | None) -> None:
        snapshots_path = self._dataset_dir / "snapshots.jsonl"
        with snapshots_path.open("r", encoding="utf-8") as fp:
            for line in fp:
                if not line.strip():
                    continue
                snap = json.loads(line)
                if snap["deletion_state"] != "ACTIVE" or snap.get("is_retired", False):
                    continue
                tid = UUID(snap["tenant_id"])
                if tenant_filter is not None and tid not in tenant_filter:
                    continue
                tg = self._get_or_create_tenant(tid)
                uid = UUID(snap["memory_unit_id"])

                for ent in snap["entities"]:
                    eid = str(ent["entity_id"])
                    etype = str(ent["entity_type"])
                    ckey = str(ent["canonical_key"])
                    tg.entities.setdefault(eid, (etype, ckey))
                    tg.assertions.setdefault(eid, []).append(
                        RawEntityAssertion(
                            entity_id=eid,
                            memory_unit_id=uid,
                            label=str(ent.get("label") or ""),
                            attributes=dict(ent.get("attributes") or {}),
                            asserted_entity_type=ent.get("asserted_entity_type") or etype,
                            asserted_canonical_key=ent.get("asserted_canonical_key") or ckey,
                        )
                    )

                for ed in snap["edges"]:
                    edge_id = UUID(ed["edge_id"])
                    if edge_id not in tg.edges:
                        oe = _OracleEdge(
                            edge_id=edge_id,
                            tenant_id=tid,
                            from_entity_id=str(ed["from_entity_id"]),
                            predicate=str(ed["predicate"]),
                            to_entity_id=str(ed["to_entity_id"]),
                        )
                        tg.edges[edge_id] = oe
                        tg.outbound.setdefault(oe.from_entity_id, []).append(oe)
                        tg.inbound.setdefault(oe.to_entity_id, []).append(oe)
                    tg.edge_sources.setdefault(edge_id, []).append(
                        RawEdgeSource(
                            edge_id=edge_id,
                            memory_unit_id=uid,
                            attributes=dict(ed.get("attributes") or {}),
                            valid_from=_parse_iso_opt(ed.get("valid_from")),
                            valid_to=_parse_iso_opt(ed.get("valid_to")),
                        )
                    )

        # Deterministic edge_id ASC adjacency ordering per node
        for tg in self._tenants.values():
            for adj in tg.outbound.values():
                adj.sort(key=lambda e: str(e.edge_id))
            for adj in tg.inbound.values():
                adj.sort(key=lambda e: str(e.edge_id))

    def find_paths_between_entities(
        self,
        *,
        tenant_id: UUID,
        query: EntityPathQuery,
        max_explored_states: int = 5_000_000,
    ) -> tuple[RawEntityPathResult | None, float, str | None]:
        """Compute exact bounded directed simple paths ordered by ``(depth ASC, edge_ids ASC)``.

        Uses exact reverse-BFS distance pruning (``depth + 1 + dist_to_dst[v] <= max_hops``)
        followed by depth-by-depth iterative deepening DFS (``target_depth = 1..max_hops``) in
        strict lexicographical ``edge_id ASC`` order so the first ``max_paths + 1`` simple paths
        emitted are mathematically guaranteed to be the exact global minimum under
        ``ORDER BY depth ASC, edge_ids ASC LIMIT max_paths + 1`` without materializing all paths.

        Returns ``(result, elapsed_ms, unverified_reason)``. If ``max_explored_states`` is
        exceeded before collecting ``max_paths + 1`` paths, returns ``(None, elapsed_ms, reason)``
        so callers explicitly mark the query ``UNVERIFIED``.
        """
        t0 = time.perf_counter_ns()
        src = query.source_entity_id.strip()
        dst = query.target_entity_id.strip()
        if src == dst:
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            return (
                RawEntityPathResult(
                    source_entity_id=src,
                    target_entity_id=dst,
                    paths=(),
                    entities=(),
                    truncated=False,
                ),
                elapsed_ms,
                None,
            )

        tg = self._tenants.get(tenant_id)
        if tg is None:
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            return (
                RawEntityPathResult(
                    source_entity_id=src,
                    target_entity_id=dst,
                    paths=(),
                    entities=(),
                    truncated=False,
                ),
                elapsed_ms,
                None,
            )

        allowed_preds = set(query.allowed_predicates) if query.allowed_predicates else None

        # Step 1: Exact reverse BFS from dst up to max_hops (directed inbound edges)
        dist_to_dst: dict[str, int] = {dst: 0}
        q: deque[tuple[str, int]] = deque([(dst, 0)])
        while q:
            node, d = q.popleft()
            if d >= query.max_hops:
                continue
            for edge in tg.inbound.get(node, ()):
                if allowed_preds is not None and edge.predicate not in allowed_preds:
                    continue
                prev = edge.from_entity_id
                if prev not in dist_to_dst:
                    dist_to_dst[prev] = d + 1
                    q.append((prev, d + 1))

        if src not in dist_to_dst or dist_to_dst[src] > query.max_hops:
            # Provably zero directed paths of length <= max_hops
            res = self._hydrate(tg, tenant_id, src, dst, [], truncated=False)
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            return res, elapsed_ms, None

        # Step 2: Iterative-deepening DFS in strict edge_id ASC order at each exact depth.
        # Because outbound lists are sorted by str(edge_id) ASC and we visit target_depth =
        # 1, 2, ..., max_hops in order, paths are discovered in exact (depth ASC, edge_ids ASC)
        # order! Stopping at max_paths + 1 is mathematically exact.
        found_paths: list[tuple[list[_OracleEdge], list[str]]] = []
        target_cap = query.max_paths + 1
        explored = 0
        budget_exceeded = False

        for target_depth in range(dist_to_dst[src], query.max_hops + 1):
            if len(found_paths) >= target_cap or budget_exceeded:
                break

            visited: set[str] = {src}
            cur_edges: list[_OracleEdge] = []
            cur_nodes: list[str] = [src]

            def _dfs(curr: str, depth: int) -> None:
                nonlocal explored, budget_exceeded
                if len(found_paths) >= target_cap or budget_exceeded:
                    return
                rem = target_depth - depth
                for edge in tg.outbound.get(curr, ()):
                    if allowed_preds is not None and edge.predicate not in allowed_preds:
                        continue
                    nxt = edge.to_entity_id
                    if nxt in visited:
                        continue
                    explored += 1
                    if explored > max_explored_states:
                        budget_exceeded = True
                        return
                    if rem == 1:
                        if nxt == dst:
                            found_paths.append(([*cur_edges, edge], [*cur_nodes, nxt]))
                            if len(found_paths) >= target_cap:
                                return
                        continue
                    # Exact admissibility check: nxt must reach dst in <= rem - 1 hops,
                    # and must not be dst early (a simple path stops upon reaching dst).
                    if nxt == dst:
                        continue
                    d_rem = dist_to_dst.get(nxt)
                    if d_rem is None or d_rem > rem - 1:
                        continue
                    visited.add(nxt)
                    cur_edges.append(edge)
                    cur_nodes.append(nxt)
                    _dfs(nxt, depth + 1)
                    cur_nodes.pop()
                    cur_edges.pop()
                    visited.remove(nxt)
                    if len(found_paths) >= target_cap or budget_exceeded:
                        return

            _dfs(src, 0)

        elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
        if budget_exceeded:
            return (
                None,
                elapsed_ms,
                f"Oracle state budget ({max_explored_states}) exceeded before completing exact enumeration",
            )

        truncated = len(found_paths) > query.max_paths
        kept = found_paths[: query.max_paths]
        res = self._hydrate(tg, tenant_id, src, dst, kept, truncated=truncated)
        return res, elapsed_ms, None

    def _hydrate(
        self,
        tg: _TenantGraph,
        tenant_id: UUID,
        src: str,
        dst: str,
        kept_paths: list[tuple[list[_OracleEdge], list[str]]],
        *,
        truncated: bool,
    ) -> RawEntityPathResult:
        visited_nodes: set[str] = {src, dst}
        raw_edge_cache: dict[UUID, RawEdgeRecord] = {}
        paths_out: list[tuple[RawEdgeRecord, ...]] = []

        for edges, nodes in kept_paths:
            visited_nodes.update(nodes)
            p_recs: list[RawEdgeRecord] = []
            for e in edges:
                rec = raw_edge_cache.get(e.edge_id)
                if rec is None:
                    rec = RawEdgeRecord(
                        edge_id=e.edge_id,
                        tenant_id=tenant_id,
                        from_entity_id=e.from_entity_id,
                        predicate=e.predicate,
                        to_entity_id=e.to_entity_id,
                        sources=tuple(tg.edge_sources.get(e.edge_id, ())),
                    )
                    raw_edge_cache[e.edge_id] = rec
                p_recs.append(rec)
            paths_out.append(tuple(p_recs))

        entity_profiles: list[RawEntityProfileRecord] = []
        for eid in sorted(visited_nodes):
            meta = tg.entities.get(eid)
            if meta is None:
                continue
            etype, ckey = meta
            asserts = tuple(tg.assertions.get(eid, ()))
            entity_profiles.append(
                RawEntityProfileRecord(
                    tenant_id=tenant_id,
                    entity_id=eid,
                    entity_type=etype,
                    canonical_key=ckey,
                    assertions=asserts,
                    total_assertion_count=len(asserts),
                    assertions_complete=True,
                )
            )

        return RawEntityPathResult(
            source_entity_id=src,
            target_entity_id=dst,
            paths=tuple(paths_out),
            entities=tuple(entity_profiles),
            truncated=truncated,
        )
