"""Benchmark-only ``pg_current`` adapter wrapping unmodified production PostgreSQL classes.

Faithfully reproduces today's production PostgreSQL graph query behavior:
- Delegates all standard ``KnowledgeGraphQueryPort`` calls directly to unmodified
  ``orbi.modules.mod10_memory.graph_pg.PostgresKnowledgeGraphQueryAdapter``.
- Delegates authoritative graph writes/pruning/digests to unmodified
  ``orbi.modules.mod10_memory.graph_pg.PostgresAuthoritativeGraphFactStore``.
- Exposes benchmark-only extended queries (``BenchmarkExtendedQueryPort``) via baseline
  untuned SQL so ``pg_current`` serves as the PostgreSQL semantic oracle for extended
  workloads too, without touching any production code.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.contracts import (
    BenchmarkExtendedQueryPort,
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    GraphSeedCandidate,
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    ProjectedUnitSnapshot,
    ProjectionAbsenceReport,
    ProjectionApplyResult,
    ProjectionDigest,
    PropertyFilteredEntityQuery,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawEntityPathResult,
    RawGraphSubgraph,
    TraversalDirection,
)
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.graph_pg import (
    PostgresAuthoritativeGraphFactStore,
    PostgresKnowledgeGraphQueryAdapter,
    _extract_assertion_meta_and_clean_attrs,
)
from orbi.modules.mod10_memory.models import (
    DeletionState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
)

DEFAULT_BENCH_POOL_MIN: int = 4
DEFAULT_BENCH_POOL_MAX: int = 32


def build_benchmark_pools(
    database_url: str,
    *,
    min_size: int = DEFAULT_BENCH_POOL_MIN,
    max_size: int = DEFAULT_BENCH_POOL_MAX,
) -> DatabasePools:
    """Construct ``DatabasePools`` pointed at an isolated benchmark PostgreSQL instance."""
    settings = OrbiSettings(
        database_url=database_url,
        db_pool_min_size=min(2, min_size),
        db_pool_max_size=max(4, min_size),
        memory_pool_min_size=min_size,
        memory_pool_max_size=max_size,
        checkpoint_pool_min_size=1,
        checkpoint_pool_max_size=2,
    )
    return DatabasePools(settings)


def _fetch_subgraph_details(
    conn: Any,
    *,
    tenant_id: UUID,
    seeds: tuple[str, ...],
    visited_entities: set[str],
    candidate_edge_rows: dict[UUID, Mapping[str, Any]],
    truncated: bool,
    valid_at: datetime | None = None,
) -> RawGraphSubgraph:
    """Hydrate complete unfiltered edge sources, entity profiles, and assertions from PostgreSQL."""
    edge_sources_by_id: dict[UUID, list[RawEdgeSource]] = {}
    if candidate_edge_rows:
        if valid_at is None:
            edge_source_rows = conn.execute(
                """
                SELECT edge_id, memory_unit_id, attributes, valid_from, valid_to
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s
                  AND edge_id = ANY(%s)
                ORDER BY created_at ASC, memory_unit_id ASC
                """,
                (tenant_id, list(candidate_edge_rows.keys())),
            ).fetchall()
        else:
            edge_source_rows = conn.execute(
                """
                SELECT edge_id, memory_unit_id, attributes, valid_from, valid_to
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s
                  AND edge_id = ANY(%s)
                  AND (valid_from IS NULL OR valid_from <= %s)
                  AND (valid_to IS NULL OR %s < valid_to)
                ORDER BY created_at ASC, memory_unit_id ASC
                """,
                (tenant_id, list(candidate_edge_rows.keys()), valid_at, valid_at),
            ).fetchall()
        for sr in edge_source_rows:
            edge_sources_by_id.setdefault(sr["edge_id"], []).append(
                RawEdgeSource(
                    edge_id=sr["edge_id"],
                    memory_unit_id=sr["memory_unit_id"],
                    attributes=dict(sr["attributes"] or {}),
                    valid_from=sr["valid_from"],
                    valid_to=sr["valid_to"],
                )
            )

    entity_rows = (
        conn.execute(
            """
            SELECT tenant_id, entity_id, entity_type, canonical_key
            FROM orbi_memory.memory_entities
            WHERE tenant_id = %s
              AND entity_id = ANY(%s)
            ORDER BY entity_id ASC
            """,
            (tenant_id, sorted(visited_entities)),
        ).fetchall()
        if visited_entities
        else []
    )

    assertion_rows = (
        conn.execute(
            """
            SELECT entity_id, memory_unit_id, label, attributes
            FROM orbi_memory.memory_entity_assertions
            WHERE tenant_id = %s
              AND entity_id = ANY(%s)
            ORDER BY created_at ASC, memory_unit_id ASC
            """,
            (tenant_id, sorted(visited_entities)),
        ).fetchall()
        if visited_entities
        else []
    )

    assertions_by_entity: dict[str, list[RawEntityAssertion]] = {}
    for ar in assertion_rows:
        clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
            ar["attributes"]
        )
        assertions_by_entity.setdefault(str(ar["entity_id"]), []).append(
            RawEntityAssertion(
                entity_id=str(ar["entity_id"]),
                memory_unit_id=ar["memory_unit_id"],
                label=str(ar["label"] or ""),
                attributes=clean_attrs,
                asserted_entity_type=asserted_type,
                asserted_canonical_key=asserted_key,
            )
        )

    raw_entities = tuple(
        RawEntityProfileRecord(
            tenant_id=er["tenant_id"],
            entity_id=str(er["entity_id"]),
            entity_type=str(er["entity_type"]),
            canonical_key=str(er["canonical_key"]),
            assertions=tuple(assertions_by_entity.get(str(er["entity_id"]), ())),
            total_assertion_count=len(assertions_by_entity.get(str(er["entity_id"]), ())),
            assertions_complete=True,
        )
        for er in entity_rows
    )

    raw_edges = tuple(
        RawEdgeRecord(
            edge_id=eid,
            tenant_id=er["tenant_id"],
            from_entity_id=str(er["from_entity_id"]),
            predicate=str(er["predicate"]),
            to_entity_id=str(er["to_entity_id"]),
            sources=tuple(edge_sources_by_id.get(eid, ())),
        )
        for eid, er in candidate_edge_rows.items()
        if valid_at is None or edge_sources_by_id.get(eid)
    )

    return RawGraphSubgraph(
        seed_entity_ids=seeds,
        entities=raw_entities,
        edges=raw_edges,
        truncated=truncated,
    )


class _PostgresBaselineExtendedQueryView:
    """Benchmark-only untuned baseline implementation of ``BenchmarkExtendedQueryPort``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def find_entities_by_properties(
        self,
        *,
        tenant_id: UUID,
        query: PropertyFilteredEntityQuery,
    ) -> tuple[GraphSeedCandidate, ...]:
        clauses = ["a.tenant_id = %s"]
        params: list[Any] = [tenant_id]
        if query.entity_type is not None:
            clauses.append("e.entity_type = %s")
            params.append(query.entity_type)
        if query.attribute_filters:
            clauses.append("a.attributes @> %s::jsonb")
            params.append(json.dumps(dict(query.attribute_filters), sort_keys=True))

        sql = f"""
            SELECT a.entity_id, a.memory_unit_id
            FROM orbi_memory.memory_entity_assertions a
            JOIN orbi_memory.memory_entities e
              ON e.tenant_id = a.tenant_id AND e.entity_id = a.entity_id
            WHERE {" AND ".join(clauses)}
            ORDER BY a.entity_id ASC, a.memory_unit_id ASC
            LIMIT %s
        """
        params.append(max(query.limit * 4, 100))

        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, params).fetchall()

        mids_by_eid: dict[str, list[UUID]] = {}
        for r in rows:
            mids_by_eid.setdefault(str(r["entity_id"]), []).append(r["memory_unit_id"])
        candidates = [
            GraphSeedCandidate(
                entity_id=eid,
                source_memory_unit_ids=tuple(dict.fromkeys(mids)),
                match_basis="assertion_label",
                requires_all_sources_authorized=False,
            )
            for eid, mids in list(mids_by_eid.items())[: query.limit]
        ]
        return tuple(candidates)

    def traverse_subgraph_extended(
        self,
        *,
        tenant_id: UUID,
        query: ExtendedGraphTraversalQuery,
    ) -> RawGraphSubgraph:
        seeds = tuple(dict.fromkeys(s.strip() for s in query.seed_entity_ids if s and s.strip()))
        if not seeds:
            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        truncated = False
        with self._pools.memory_connection() as conn:
            frontier: set[str] = set(seeds)
            visited_entities: set[str] = set(seeds)
            candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}

            for _hop in range(query.max_hops):
                if not frontier or len(candidate_edge_rows) >= query.max_edges:
                    if frontier and len(candidate_edge_rows) >= query.max_edges:
                        truncated = True
                    break

                frontier_list = sorted(frontier)
                where_parts = ["e.tenant_id = %s"]
                params: list[Any] = [tenant_id]

                if query.direction == TraversalDirection.OUTBOUND:
                    where_parts.append("e.from_entity_id = ANY(%s)")
                    params.append(frontier_list)
                elif query.direction == TraversalDirection.INBOUND:
                    where_parts.append("e.to_entity_id = ANY(%s)")
                    params.append(frontier_list)
                else:
                    where_parts.append("(e.from_entity_id = ANY(%s) OR e.to_entity_id = ANY(%s))")
                    params.extend([frontier_list, frontier_list])

                if query.allowed_predicates:
                    where_parts.append("e.predicate = ANY(%s)")
                    params.append(list(query.allowed_predicates))

                if query.valid_at is not None:
                    where_parts.append(
                        """
                        EXISTS (
                            SELECT 1 FROM orbi_memory.memory_edge_sources s
                            WHERE s.tenant_id = e.tenant_id
                              AND s.edge_id = e.edge_id
                              AND (s.valid_from IS NULL OR s.valid_from <= %s)
                              AND (s.valid_to IS NULL OR %s < s.valid_to)
                        )
                        """
                    )
                    params.extend([query.valid_at, query.valid_at])

                rows = conn.execute(
                    f"""
                    SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id
                    FROM orbi_memory.memory_edges e
                    WHERE {" AND ".join(where_parts)}
                    ORDER BY e.edge_id ASC
                    """,
                    params,
                ).fetchall()

                degree_used: dict[str, int] = {}
                next_frontier: set[str] = set()
                for row in rows:
                    edge_id = row["edge_id"]
                    if edge_id in candidate_edge_rows:
                        continue
                    if len(candidate_edge_rows) >= query.max_edges:
                        truncated = True
                        break
                    from_id = str(row["from_entity_id"])
                    to_id = str(row["to_entity_id"])
                    if query.direction == TraversalDirection.OUTBOUND:
                        frontier_eps = [from_id] if from_id in frontier else []
                        target_eps = (to_id,)
                    elif query.direction == TraversalDirection.INBOUND:
                        frontier_eps = [to_id] if to_id in frontier else []
                        target_eps = (from_id,)
                    else:
                        frontier_eps = [ep for ep in (from_id, to_id) if ep in frontier]
                        target_eps = (from_id, to_id)

                    if frontier_eps and all(
                        degree_used.get(ep, 0) >= query.max_degree_per_node for ep in frontier_eps
                    ):
                        truncated = True
                        continue
                    for ep in frontier_eps:
                        degree_used[ep] = degree_used.get(ep, 0) + 1
                    candidate_edge_rows[edge_id] = row
                    for ep in target_eps:
                        if ep not in visited_entities:
                            visited_entities.add(ep)
                            next_frontier.add(ep)
                frontier = next_frontier

            return _fetch_subgraph_details(
                conn,
                tenant_id=tenant_id,
                seeds=seeds,
                visited_entities=visited_entities,
                candidate_edge_rows=candidate_edge_rows,
                truncated=truncated,
                valid_at=query.valid_at,
            )

    def find_paths_between_entities(
        self,
        *,
        tenant_id: UUID,
        query: EntityPathQuery,
    ) -> RawEntityPathResult:
        src = query.source_entity_id.strip()
        dst = query.target_entity_id.strip()
        if src == dst:
            return RawEntityPathResult(
                source_entity_id=src, target_entity_id=dst, paths=(), entities=(), truncated=False
            )

        pred_clause = "AND e.predicate = ANY(%s)" if query.allowed_predicates else ""
        params: list[Any] = [tenant_id, src]
        if query.allowed_predicates:
            params.append(list(query.allowed_predicates))
        params.append(query.max_hops)
        if query.allowed_predicates:
            params.append(list(query.allowed_predicates))
        params.extend([dst, query.max_paths + 1])

        sql = f"""
            WITH RECURSIVE paths(curr_node, edge_ids, node_path, depth) AS (
                SELECT
                    e.to_entity_id,
                    ARRAY[e.edge_id],
                    ARRAY[e.from_entity_id, e.to_entity_id],
                    1
                FROM orbi_memory.memory_edges e
                WHERE e.tenant_id = %s
                  AND e.from_entity_id = %s
                  AND e.to_entity_id <> %s
                  {pred_clause}
                UNION ALL
                SELECT
                    e.to_entity_id,
                    p.edge_ids || e.edge_id,
                    p.node_path || e.to_entity_id,
                    p.depth + 1
                FROM paths p
                JOIN orbi_memory.memory_edges e
                  ON e.tenant_id = %s
                 AND e.from_entity_id = p.curr_node
                WHERE p.depth < %s
                  AND p.curr_node <> %s
                  AND NOT (e.to_entity_id = ANY(p.node_path))
                  {pred_clause}
            )
            SELECT edge_ids, node_path
            FROM paths
            WHERE curr_node = %s
            ORDER BY depth ASC, edge_ids ASC
            LIMIT %s
        """
        # Insert tenant_id for the recursive join
        rec_params: list[Any] = [tenant_id, src, src]
        if query.allowed_predicates:
            rec_params.append(list(query.allowed_predicates))
        rec_params.extend([tenant_id, query.max_hops, dst])
        if query.allowed_predicates:
            rec_params.append(list(query.allowed_predicates))
        rec_params.extend([dst, query.max_paths + 1])

        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, rec_params).fetchall()
            truncated = len(rows) > query.max_paths
            kept_rows = rows[: query.max_paths]

            all_edge_ids: list[UUID] = []
            visited_nodes: set[str] = {src, dst}
            for r in kept_rows:
                all_edge_ids.extend(r["edge_ids"])
                visited_nodes.update(r["node_path"])
            unique_edge_ids = list(dict.fromkeys(all_edge_ids))

            edge_map: dict[UUID, Mapping[str, Any]] = {}
            if unique_edge_ids:
                erows = conn.execute(
                    """
                    SELECT edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                    FROM orbi_memory.memory_edges
                    WHERE tenant_id = %s AND edge_id = ANY(%s)
                    """,
                    (tenant_id, unique_edge_ids),
                ).fetchall()
                for er in erows:
                    edge_map[er["edge_id"]] = er

            sub = _fetch_subgraph_details(
                conn,
                tenant_id=tenant_id,
                seeds=(src,),
                visited_entities=visited_nodes,
                candidate_edge_rows=edge_map,
                truncated=truncated,
            )

        raw_edge_by_id = {e.edge_id: e for e in sub.edges}
        paths_out: list[tuple[RawEdgeRecord, ...]] = []
        for r in kept_rows:
            path_edges = tuple(
                raw_edge_by_id[eid] for eid in r["edge_ids"] if eid in raw_edge_by_id
            )
            if len(path_edges) == len(r["edge_ids"]):
                paths_out.append(path_edges)

        return RawEntityPathResult(
            source_entity_id=src,
            target_entity_id=dst,
            paths=tuple(paths_out),
            entities=sub.entities,
            truncated=truncated,
        )


class PostgresCurrentBenchmarkAdapter:
    """Thin benchmark wrapper around unmodified production ``PostgresKnowledgeGraphQueryAdapter``.

    Preserves exact production query behavior, pool sizing, and authoritative fact storage.
    """

    backend_id: str = "pg_current"

    def __init__(
        self,
        database_url: str,
        *,
        pool_min_size: int = DEFAULT_BENCH_POOL_MIN,
        pool_max_size: int = DEFAULT_BENCH_POOL_MAX,
        backend_id: str | None = None,
    ) -> None:
        if backend_id is not None:
            self.backend_id = backend_id
        self._database_url = database_url
        self._pools = build_benchmark_pools(
            database_url, min_size=pool_min_size, max_size=pool_max_size
        )
        self._query_adapter: KnowledgeGraphQueryPort = PostgresKnowledgeGraphQueryAdapter(
            self._pools
        )
        self._fact_store = PostgresAuthoritativeGraphFactStore(self._pools)
        self._extended_view: BenchmarkExtendedQueryPort = _PostgresBaselineExtendedQueryView(
            self._pools
        )

    @property
    def database_url(self) -> str:
        return self._database_url

    @property
    def pools(self) -> DatabasePools:
        return self._pools

    @property
    def query_port(self) -> KnowledgeGraphQueryPort:
        return self._query_adapter

    @property
    def fact_store(self) -> PostgresAuthoritativeGraphFactStore:
        return self._fact_store

    def open(self) -> None:
        self._pools.open()

    def close(self) -> None:
        self._pools.close()

    def __enter__(self) -> PostgresCurrentBenchmarkAdapter:
        self.open()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def healthcheck(self, *, timeout_seconds: float | None = None) -> bool:
        _ = timeout_seconds
        return self._pools.healthcheck()

    def query_view(
        self,
        *,
        projection_name: str = "authoritative_pg",
        generation_id: int = 1,
    ) -> KnowledgeGraphQueryPort:
        _ = (projection_name, generation_id)
        return self._query_adapter

    def extended_query_view(
        self,
        *,
        projection_name: str = "authoritative_pg",
        generation_id: int = 1,
    ) -> BenchmarkExtendedQueryPort:
        _ = (projection_name, generation_id)
        return self._extended_view

    # ------------------------------------------------------------------
    # Authoritative PostgreSQL mutation helpers for Workload D (W-D1..W-D5)
    # ------------------------------------------------------------------

    def upsert_authoritative_unit(
        self,
        *,
        snapshot: ProjectedUnitSnapshot,
        owner_user_id: UUID,
        visibility_scope: str = "shared_tenant",
    ) -> ProjectionApplyResult:
        """Atomically insert or version-fenced-replace an authoritative MemoryUnit + graph facts."""
        sharing_basis = None if visibility_scope == "private_user" else f"benchmark_{visibility_scope}"
        now_utc = datetime.now(timezone.utc)
        content_hash = hashlib.sha256(
            f"m68-wd:{snapshot.tenant_id}:{snapshot.memory_unit_id}:{snapshot.source_version}".encode("utf-8")
        ).hexdigest()

        graph_entities = tuple(
            GraphEntityAssertionInput(
                entity_id=e.entity_id,
                entity_type=e.entity_type,
                canonical_key=e.canonical_key,
                label=e.label,
                attributes=dict(e.attributes),
            )
            for e in snapshot.entities
        )
        graph_edges = tuple(
            GraphEdgeInput(
                from_entity_id=ed.from_entity_id,
                predicate=ed.predicate,
                to_entity_id=ed.to_entity_id,
                attributes=dict(ed.attributes),
                valid_from=ed.valid_from,
                valid_to=ed.valid_to,
            )
            for ed in snapshot.edges
        )

        with self._pools.memory_connection() as conn:
            existing = conn.execute(
                """
                SELECT source_version, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (snapshot.tenant_id, snapshot.memory_unit_id),
            ).fetchone()

            if existing is not None:
                cur_ver = int(existing["source_version"])
                if existing["deletion_state"] != DeletionState.ACTIVE.value:
                    conn.rollback()
                    return ProjectionApplyResult(
                        applied=False,
                        applied_version=cur_ver,
                        stale_rejected=True,
                        tombstoned_rejected=True,
                    )
                if snapshot.source_version <= cur_ver:
                    conn.rollback()
                    return ProjectionApplyResult(
                        applied=False,
                        applied_version=cur_ver,
                        stale_rejected=True,
                        tombstoned_rejected=False,
                    )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET source_version = %s,
                        recorded_to = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (
                        snapshot.source_version,
                        now_utc if snapshot.is_retired else None,
                        snapshot.tenant_id,
                        snapshot.memory_unit_id,
                    ),
                )
                self._fact_store.prune_unit_facts(
                    conn,
                    tenant_id=snapshot.tenant_id,
                    memory_unit_ids=(snapshot.memory_unit_id,),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_units (
                        memory_unit_id,
                        tenant_id,
                        created_by_user_id,
                        owner_principal,
                        visibility_scope,
                        sharing_basis,
                        is_sensitive,
                        content,
                        summary,
                        content_hash,
                        source_provenance,
                        trust_tier,
                        confidence,
                        resolution_origin,
                        valid_from,
                        recorded_from,
                        recorded_to,
                        deletion_state,
                        source_version,
                        sync_state,
                        embedding_sync_state
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, FALSE, NULL, NULL, %s, NULL,
                        'user_explicit', 1.0, 'CREATE', %s, %s, %s, 'ACTIVE', %s, 'SYNCED', 'INDEXED'
                    )
                    """,
                    (
                        snapshot.memory_unit_id,
                        snapshot.tenant_id,
                        owner_user_id,
                        f"user:{owner_user_id}",
                        visibility_scope,
                        sharing_basis,
                        content_hash,
                        snapshot.valid_from or now_utc,
                        snapshot.recorded_from or now_utc,
                        now_utc if snapshot.is_retired else None,
                        snapshot.source_version,
                    ),
                )

            if not snapshot.is_retired:
                self._fact_store.write_unit_facts(
                    conn,
                    tenant_id=snapshot.tenant_id,
                    memory_unit_id=snapshot.memory_unit_id,
                    graph_entities=graph_entities,
                    graph_edges=graph_edges,
                )
            conn.commit()

        return ProjectionApplyResult(
            applied=True,
            applied_version=snapshot.source_version,
            assertion_count=0 if snapshot.is_retired else len(graph_entities),
            edge_source_count=0 if snapshot.is_retired else len(graph_edges),
        )

    def retire_authoritative_unit(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        source_version: int,
    ) -> ProjectionApplyResult:
        """Atomically retire an active authoritative unit and prune its active graph facts."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT source_version, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            if row is None:
                conn.rollback()
                return ProjectionApplyResult(applied=False, applied_version=0, stale_rejected=True)
            cur_ver = int(row["source_version"])
            if row["deletion_state"] != DeletionState.ACTIVE.value:
                conn.rollback()
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=cur_ver,
                    stale_rejected=True,
                    tombstoned_rejected=True,
                )
            if source_version <= cur_ver:
                conn.rollback()
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=cur_ver,
                    stale_rejected=True,
                )
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET recorded_to = now(),
                    source_version = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (source_version, tenant_id, memory_unit_id),
            )
            self._fact_store.prune_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=(memory_unit_id,),
            )
            conn.commit()
        return ProjectionApplyResult(applied=True, applied_version=source_version)

    def delete_authoritative_unit(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        source_version: int,
    ) -> ProjectionApplyResult:
        """Atomically tombstone an authoritative unit and prune all attributed graph facts."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT source_version
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            new_ver = max(int(row["source_version"]) if row else 0, source_version)
            if row is not None:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = 'COMPLETED',
                        deleted_at = COALESCE(deleted_at, now()),
                        deletion_completed_at = COALESCE(deletion_completed_at, now()),
                        recorded_to = NULL,
                        content = NULL,
                        summary = NULL,
                        source_provenance = NULL,
                        source_version = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (new_ver, tenant_id, memory_unit_id),
                )
            self._fact_store.prune_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=(memory_unit_id,),
            )
            conn.commit()
        return ProjectionApplyResult(applied=True, applied_version=new_ver)

    def verify_authoritative_units_absent(
        self,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
        required_tombstone_versions: Mapping[UUID, int] | None = None,
    ) -> ProjectionAbsenceReport:
        """Verify zero graph facts remain and durable tombstones satisfy ``required_tombstone_versions``."""
        unique_ids = tuple(dict.fromkeys(memory_unit_ids))
        with self._pools.memory_connection() as conn:
            rem_assertions, rem_edge_sources = self._fact_store.verify_unit_facts_absent(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=unique_ids,
            )
            tomb_rows = conn.execute(
                """
                SELECT memory_unit_id, source_version, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, list(unique_ids)),
            ).fetchall()

        tomb_map: dict[UUID, int] = {}
        for tr in tomb_rows:
            if tr["deletion_state"] == DeletionState.COMPLETED.value:
                tomb_map[tr["memory_unit_id"]] = int(tr["source_version"])

        verified_tombs: list[tuple[UUID, int]] = []
        missing_tombs: list[UUID] = []
        req_map = required_tombstone_versions or {}
        for uid in sorted(unique_ids, key=str):
            obs = tomb_map.get(uid)
            if obs is not None:
                verified_tombs.append((uid, obs))
            req = req_map.get(uid)
            if req is None or req < 1 or obs is None or obs < req:
                missing_tombs.append(uid)

        absent = rem_assertions == 0 and rem_edge_sources == 0
        fenced = absent and len(missing_tombs) == 0
        return ProjectionAbsenceReport(
            projection_name=self.backend_id,
            generation_id=1,
            tenant_id=tenant_id,
            checked_memory_unit_ids=unique_ids,
            absent=absent,
            remaining_unit_ids=() if absent else unique_ids,
            remaining_assertion_count=rem_assertions,
            remaining_edge_source_count=rem_edge_sources,
            generation_sealed=False,
            verified_tombstone_versions=tuple(verified_tombs),
            missing_tombstone_unit_ids=tuple(missing_tombs),
            fenced_against_resurrection=fenced,
        )

    def compute_digest(self, *, tenant_id: UUID | None = None) -> ProjectionDigest:
        return self._fact_store.compute_authoritative_projection_digest(tenant_id=tenant_id)

    # ------------------------------------------------------------------
    # PostgreSQL Introspection & EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
    # ------------------------------------------------------------------

    def introspect_settings(self) -> dict[str, str]:
        """Collect effective PostgreSQL version and tuning settings for reproducibility manifests."""
        keys = (
            "server_version",
            "shared_buffers",
            "effective_cache_size",
            "work_mem",
            "maintenance_work_mem",
            "random_page_cost",
            "effective_io_concurrency",
            "max_connections",
            "statement_timeout",
            "default_statistics_target",
        )
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT name, current_setting(name) AS display_value
                FROM pg_settings
                WHERE name = ANY(%s)
                ORDER BY name
                """,
                (list(keys),),
            ).fetchall()
        return {str(r["name"]): str(r["display_value"]) for r in rows}

    def introspect_storage_and_indexes(self) -> dict[str, Any]:
        """Measure table bytes, index bytes, total bytes, and index definitions on orbi_memory.*."""
        tables = (
            "orbi_memory.memory_units",
            "orbi_memory.memory_entities",
            "orbi_memory.memory_entity_assertions",
            "orbi_memory.memory_edges",
            "orbi_memory.memory_edge_sources",
        )
        with self._pools.memory_connection() as conn:
            conn.execute("SET LOCAL statement_timeout = 0")
            table_sizes: dict[str, dict[str, int]] = {}
            total_table_bytes = 0
            total_index_bytes = 0
            for tbl in tables:
                row = conn.execute(
                    """
                    SELECT
                        pg_table_size(%s::regclass) AS table_bytes,
                        pg_indexes_size(%s::regclass) AS index_bytes,
                        pg_total_relation_size(%s::regclass) AS total_bytes
                    """,
                    (tbl, tbl, tbl),
                ).fetchone()
                tb = int(row["table_bytes"])
                ib = int(row["index_bytes"])
                tot = int(row["total_bytes"])
                table_sizes[tbl] = {"table_bytes": tb, "index_bytes": ib, "total_bytes": tot}
                total_table_bytes += tb
                total_index_bytes += ib

            idx_rows = conn.execute(
                """
                SELECT schemaname, tablename, indexname, indexdef
                FROM pg_indexes
                WHERE schemaname = 'orbi_memory'
                ORDER BY tablename ASC, indexname ASC
                """
            ).fetchall()
            db_size = int(
                conn.execute("SELECT pg_database_size(current_database()) AS sz").fetchone()["sz"]
            )
            edge_cnt = int(
                conn.execute("SELECT count(*) AS c FROM orbi_memory.memory_edges").fetchone()["c"]
            )

        return {
            "database_size_bytes": db_size,
            "graph_tables_bytes": total_table_bytes,
            "graph_indexes_bytes": total_index_bytes,
            "graph_total_bytes": total_table_bytes + total_index_bytes,
            "bytes_per_edge": round((total_table_bytes + total_index_bytes) / max(edge_cnt, 1), 2),
            "tables": table_sizes,
            "indexes": [
                {
                    "table": str(r["tablename"]),
                    "name": str(r["indexname"]),
                    "definition": str(r["indexdef"]),
                }
                for r in idx_rows
            ],
        }

    def introspect_pool_and_activity(self) -> dict[str, Any]:
        """Collect client pool metrics and PostgreSQL ``pg_stat_activity`` connection counts."""
        pool_stats = dict(self._pools.memory_pool.get_stats())
        with self._pools.memory_connection() as conn:
            act_rows = conn.execute(
                """
                SELECT COALESCE(state, 'unknown') AS state, count(*) AS cnt
                FROM pg_stat_activity
                WHERE datname = current_database()
                GROUP BY state
                """
            ).fetchall()
        return {
            "pool_stats": pool_stats,
            "pg_stat_activity": {str(r["state"]): int(r["cnt"]) for r in act_rows},
        }

    def explain_analyze_json(self, sql: str, params: Sequence[Any]) -> dict[str, Any]:
        """Execute ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` and return the parsed plan summary."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", params).fetchone()
            conn.rollback()
        raw_plan = row["QUERY PLAN"]
        plan_doc = raw_plan[0] if isinstance(raw_plan, list) else raw_plan
        return _summarize_explain_plan(plan_doc)


def _summarize_explain_plan(plan_doc: Mapping[str, Any]) -> dict[str, Any]:
    """Extract key diagnostic indicators from a PostgreSQL JSON EXPLAIN ANALYZE plan."""
    root = plan_doc.get("Plan", {})
    indexes_used: list[str] = []
    node_types: list[str] = []
    seq_scans: list[dict[str, Any]] = []
    total_rows_removed = 0
    total_shared_hit = 0
    total_shared_read = 0

    def _walk(node: Mapping[str, Any]) -> None:
        nonlocal total_rows_removed, total_shared_hit, total_shared_read
        ntype = str(node.get("Node Type", ""))
        node_types.append(ntype)
        if "Index Name" in node:
            indexes_used.append(f"{ntype}:{node['Index Name']}")
        if ntype == "Seq Scan":
            seq_scans.append(
                {
                    "relation": node.get("Relation Name"),
                    "actual_rows": node.get("Actual Rows"),
                    "plan_rows": node.get("Plan Rows"),
                    "rows_removed_by_filter": node.get("Rows Removed by Filter", 0),
                }
            )
        total_rows_removed += int(node.get("Rows Removed by Filter", 0) or 0)
        total_rows_removed += int(node.get("Rows Removed by Index Recheck", 0) or 0)
        for child in node.get("Plans", []) or []:
            _walk(child)

    _walk(root)
    total_shared_hit = int(root.get("Shared Hit Blocks", 0) or 0)
    total_shared_read = int(root.get("Shared Read Blocks", 0) or 0)

    return {
        "execution_time_ms": round(float(plan_doc.get("Execution Time", 0.0)), 4),
        "planning_time_ms": round(float(plan_doc.get("Planning Time", 0.0)), 4),
        "root_node_type": root.get("Node Type"),
        "root_plan_rows": root.get("Plan Rows"),
        "root_actual_rows": root.get("Actual Rows"),
        "shared_hit_blocks": total_shared_hit,
        "shared_read_blocks": total_shared_read,
        "rows_removed_by_filter": total_rows_removed,
        "indexes_used": sorted(set(indexes_used)),
        "seq_scans": seq_scans,
        "node_types": node_types,
        "raw_plan": plan_doc,
    }
