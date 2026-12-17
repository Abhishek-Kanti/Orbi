"""Benchmark-only ``pg_tuned`` adapter with pg_trgm, covering B-tree, and SQL LATERAL/WITH RECURSIVE traversal.

Preserves 100% semantic equivalence with production ``PostgresKnowledgeGraphQueryAdapter``
on every standard ``KnowledgeGraphQueryPort`` query:
- Identical tenant isolation, Option 1A structural provenance, match-specific seed provenance,
  deterministic ``edge_id ASC`` tie-breaking, ``max_hops``, ``max_degree_per_node``, ``max_edges``,
  cycle termination, and ``truncated`` semantics.
- Eliminates full-hub heap scans and Python-side truncation via SQL-side ``WITH RECURSIVE`` +
  ``LATERAL`` Index-Only Scans with ``LIMIT`` per frontier node.
- Eliminates leading-wildcard sequential scans via ``pg_trgm`` + ``btree_gin`` GIN indexes.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.adapters.pg_current_adapter import (
    DEFAULT_BENCH_POOL_MAX,
    DEFAULT_BENCH_POOL_MIN,
    PostgresCurrentBenchmarkAdapter,
    _fetch_subgraph_details,
)
from benchmarks.graph_backends.contracts import (
    BenchmarkExtendedQueryPort,
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    GraphSeedCandidate,
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    PropertyFilteredEntityQuery,
    RawEdgeRecord,
    RawEntityPathResult,
    RawGraphSubgraph,
    TraversalDirection,
)
from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.graph_pg import (
    _escape_like,
    _extract_assertion_meta_and_clean_attrs,
    _term_matches_structural_value,
)


def build_tuned_seed_entities_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build indexable ``pg_trgm`` + ``btree_gin`` SQL for ``memory_entities`` seed discovery."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    for term in clean_terms:
        norm_key = term.lower().replace(" ", "_")
        pat = f"%{_escape_like(term)}%"
        pat_key = f"%{_escape_like(norm_key)}%"
        predicates.append(
            "(entity_id ILIKE %s ESCAPE '\\' OR canonical_key ILIKE %s ESCAPE '\\')"
        )
        params.extend([pat, pat_key])
    params.append(max(limit * 2, 50))
    sql = f"""
        SELECT entity_id, canonical_key
        FROM orbi_memory.memory_entities
        WHERE tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY entity_id ASC
        LIMIT %s
    """
    return sql, params


def build_tuned_seed_meta_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build indexable ``pg_trgm`` + ``btree_gin`` SQL for ``_orbi_meta.canonical_key`` matching."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    expr = "COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')"
    for term in clean_terms:
        norm_key = term.lower().replace(" ", "_")
        pat = f"%{_escape_like(term)}%"
        pat_key = f"%{_escape_like(norm_key)}%"
        if pat_key.lower() == pat.lower():
            predicates.append(f"({expr} ILIKE %s ESCAPE '\\')")
            params.append(pat)
        else:
            predicates.append(f"({expr} ILIKE %s ESCAPE '\\' OR {expr} ILIKE %s ESCAPE '\\')")
            params.extend([pat_key, pat])
    params.append(max(limit * 2, 50))
    sql = f"""
        SELECT DISTINCT entity_id
        FROM orbi_memory.memory_entity_assertions
        WHERE tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY entity_id ASC
        LIMIT %s
    """
    return sql, params


def build_tuned_seed_label_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build indexable ``pg_trgm`` + ``btree_gin`` SQL for ``memory_entity_assertions.label``."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    for term in clean_terms:
        pat = f"%{_escape_like(term)}%"
        predicates.append("a.label ILIKE %s ESCAPE '\\'")
        params.append(pat)
    params.append(max(limit * 4, 100))
    sql = f"""
        SELECT a.entity_id, a.memory_unit_id
        FROM orbi_memory.memory_entity_assertions a
        WHERE a.tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY a.entity_id ASC, a.memory_unit_id ASC
        LIMIT %s
    """
    return sql, params


def build_recursive_lateral_traversal_sql(
    *,
    tenant_id: UUID,
    seeds: Sequence[str],
    max_hops: int,
    max_degree_per_node: int,
    max_edges: int,
) -> tuple[str, list[Any]]:
    """Single-query SQL ``WITH RECURSIVE`` + ``LATERAL`` Index-Only Scan traversal (1..2 hops).

    Each frontier node expands at most ``per_node_cap`` incident edges via covering Index-Only
    Scans on ``idx_bench_edges_from_eid_cover`` and ``idx_bench_edges_to_eid_cover`` in exact
    ``edge_id ASC`` order, with cycle termination via ``path_nodes`` and SQL-side degree capping.
    """
    hop1_cap = max_degree_per_node + 1
    hop1_expand_limit = min(max_degree_per_node, max_edges)
    # Extra buffer in hop 2 (17 canonical predicates + 1) prevents parallel-edge aliasing
    # if a hop-1 neighbor has multiple parallel edges back to the hop-1 seed.
    hop2_cap = max_degree_per_node + 18

    sql = """
        WITH RECURSIVE bfs(
            hop,
            src_node,
            edge_id,
            tenant_id,
            from_entity_id,
            predicate,
            to_entity_id,
            next_node,
            path_nodes,
            is_overflow
        ) AS (
            SELECT
                1 AS hop,
                s.seed_id AS src_node,
                lat.edge_id,
                lat.tenant_id,
                lat.from_entity_id,
                lat.predicate,
                lat.to_entity_id,
                lat.other_node AS next_node,
                ARRAY[s.seed_id, lat.other_node] AS path_nodes,
                (lat.rn > %s) AS is_overflow
            FROM unnest(%s::text[]) AS s(seed_id)
            CROSS JOIN LATERAL (
                SELECT
                    u.edge_id,
                    u.tenant_id,
                    u.from_entity_id,
                    u.predicate,
                    u.to_entity_id,
                    u.other_node,
                    row_number() OVER (ORDER BY u.edge_id ASC) AS rn
                FROM (
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.to_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.from_entity_id = s.seed_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                    UNION ALL
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.from_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.to_entity_id = s.seed_id
                          AND e.from_entity_id <> s.seed_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                ) u
                ORDER BY u.edge_id ASC
                LIMIT %s
            ) lat
            UNION ALL
            SELECT
                b.hop + 1,
                b.next_node,
                lat.edge_id,
                lat.tenant_id,
                lat.from_entity_id,
                lat.predicate,
                lat.to_entity_id,
                lat.other_node,
                b.path_nodes || lat.other_node,
                (lat.rn > %s) AS is_overflow
            FROM bfs b
            CROSS JOIN LATERAL (
                SELECT
                    u.edge_id,
                    u.tenant_id,
                    u.from_entity_id,
                    u.predicate,
                    u.to_entity_id,
                    u.other_node,
                    row_number() OVER (ORDER BY u.edge_id ASC) AS rn
                FROM (
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.to_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.from_entity_id = b.next_node
                          AND e.edge_id <> b.edge_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                    UNION ALL
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.from_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.to_entity_id = b.next_node
                          AND e.from_entity_id <> b.next_node
                          AND e.edge_id <> b.edge_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                ) u
                ORDER BY u.edge_id ASC
                LIMIT %s
            ) lat
            WHERE b.hop < %s
              AND NOT b.is_overflow
              AND NOT (b.next_node = b.src_node)
        )
        SELECT DISTINCT ON (hop, edge_id)
            hop,
            edge_id,
            tenant_id,
            from_entity_id,
            predicate,
            to_entity_id
        FROM bfs
        ORDER BY hop ASC, edge_id ASC
    """
    params: list[Any] = [
        hop1_expand_limit,
        list(seeds),
        tenant_id,
        hop1_cap,
        tenant_id,
        hop1_cap,
        hop1_cap,
        max_degree_per_node,
        tenant_id,
        hop2_cap,
        tenant_id,
        hop2_cap,
        hop2_cap,
        max_hops,
    ]
    return sql, params


def build_lateral_hop_sql(
    *,
    tenant_id: UUID,
    frontier: Sequence[str],
    seen_edge_ids: Sequence[UUID],
    max_degree_per_node: int,
) -> tuple[str, list[Any]]:
    """Build SQL ``LATERAL`` Index-Only Scan for one BFS frontier hop with SQL-side degree cap."""
    per_node_cap = max_degree_per_node + 1
    if seen_edge_ids:
        seen_clause = "AND NOT (e.edge_id = ANY(%s::uuid[]))"
        params: list[Any] = [
            list(frontier),
            tenant_id,
            list(seen_edge_ids),
            per_node_cap,
            tenant_id,
            list(seen_edge_ids),
            per_node_cap,
            per_node_cap,
        ]
    else:
        seen_clause = ""
        params = [
            list(frontier),
            tenant_id,
            per_node_cap,
            tenant_id,
            per_node_cap,
            per_node_cap,
        ]

    sql = f"""
        WITH frontier(node_id) AS (
            SELECT DISTINCT unnest(%s::text[])
        )
        SELECT DISTINCT
            lat.edge_id,
            lat.tenant_id,
            lat.from_entity_id,
            lat.predicate,
            lat.to_entity_id
        FROM frontier f
        CROSS JOIN LATERAL (
            SELECT
                u.edge_id,
                u.tenant_id,
                u.from_entity_id,
                u.predicate,
                u.to_entity_id
            FROM (
                (
                    SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id
                    FROM orbi_memory.memory_edges e
                    WHERE e.tenant_id = %s
                      AND e.from_entity_id = f.node_id
                      {seen_clause}
                    ORDER BY e.edge_id ASC
                    LIMIT %s
                )
                UNION ALL
                (
                    SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id
                    FROM orbi_memory.memory_edges e
                    WHERE e.tenant_id = %s
                      AND e.to_entity_id = f.node_id
                      AND e.from_entity_id <> f.node_id
                      {seen_clause}
                    ORDER BY e.edge_id ASC
                    LIMIT %s
                )
            ) u
            ORDER BY u.edge_id ASC
            LIMIT %s
        ) lat
        ORDER BY lat.edge_id ASC
    """
    return sql, params


class PostgresTunedKnowledgeGraphQueryAdapter:
    """Benchmark-only optimized ``KnowledgeGraphQueryPort`` semantically equivalent to ``pg_current``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        """Discover seed candidates using ``pg_trgm`` + ``btree_gin`` GIN indexes with exact Option 1A semantics."""
        if limit < 1:
            raise ValueError("limit must be >= 1")

        candidates: list[GraphSeedCandidate] = []
        seen_explicit: set[str] = set()
        for sid in explicit_entity_ids:
            cleaned = sid.strip()
            if cleaned and cleaned not in seen_explicit:
                seen_explicit.add(cleaned)
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=cleaned,
                        source_memory_unit_ids=(),
                        match_basis="explicit_subject_id",
                        requires_all_sources_authorized=False,
                    )
                )

        clean_terms: list[str] = []
        seen_terms: set[str] = set()
        for raw in terms:
            t = raw.strip()
            tl = t.lower()
            if len(t) >= 2 and tl not in seen_terms:
                seen_terms.add(tl)
                clean_terms.append(t)
        clean_terms = clean_terms[:16]

        if not clean_terms:
            return tuple(candidates[:limit])

        ent_sql, ent_params = build_tuned_seed_entities_sql(tenant_id, clean_terms, limit)
        meta_sql, meta_params = build_tuned_seed_meta_sql(tenant_id, clean_terms, limit)
        lbl_sql, lbl_params = build_tuned_seed_label_sql(tenant_id, clean_terms, limit)

        with self._pools.memory_connection() as conn:
            ent_rows = conn.execute(ent_sql, ent_params).fetchall()
            meta_rows = conn.execute(meta_sql, meta_params).fetchall()

            structural_entity_map: dict[str, str] = {
                str(r["entity_id"]): str(r["canonical_key"]) for r in ent_rows
            }
            for mr in meta_rows:
                structural_entity_map.setdefault(str(mr["entity_id"]), "")

            if structural_entity_map:
                all_struct_assertions = conn.execute(
                    """
                    SELECT entity_id, memory_unit_id, attributes
                    FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s
                      AND entity_id = ANY(%s)
                    ORDER BY entity_id ASC, created_at ASC, memory_unit_id ASC
                    """,
                    (tenant_id, sorted(structural_entity_map.keys())),
                ).fetchall()

                assertions_by_eid: dict[str, list[tuple[UUID, str | None]]] = {}
                for ar in all_struct_assertions:
                    _, _, asserted_key = _extract_assertion_meta_and_clean_attrs(ar["attributes"])
                    assertions_by_eid.setdefault(str(ar["entity_id"]), []).append(
                        (ar["memory_unit_id"], asserted_key)
                    )

                for eid in sorted(structural_entity_map.keys()):
                    all_rows = assertions_by_eid.get(eid, [])
                    if not all_rows:
                        continue

                    table_ckey = structural_entity_map[eid]
                    eid_matched = any(_term_matches_structural_value(t, eid) for t in clean_terms)
                    table_ckey_matched = bool(table_ckey) and any(
                        _term_matches_structural_value(t, table_ckey) for t in clean_terms
                    )

                    meta_matching_mids: list[UUID] = []
                    has_legacy_assertion = False
                    for mid, asserted_key in all_rows:
                        if asserted_key is None:
                            has_legacy_assertion = True
                            continue
                        key_matches = any(
                            _term_matches_structural_value(t, asserted_key) for t in clean_terms
                        )
                        if eid_matched or key_matches:
                            meta_matching_mids.append(mid)

                    if meta_matching_mids:
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=tuple(dict.fromkeys(meta_matching_mids)),
                                match_basis="structural_key",
                                requires_all_sources_authorized=False,
                            )
                        )
                    elif has_legacy_assertion and (eid_matched or table_ckey_matched):
                        all_mids = tuple(dict.fromkeys(mid for mid, _ in all_rows))
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=all_mids,
                                match_basis="structural_key",
                                requires_all_sources_authorized=True,
                            )
                        )

            lbl_rows = conn.execute(lbl_sql, lbl_params).fetchall()
            lbl_mids_by_eid: dict[str, list[UUID]] = {}
            for r in lbl_rows:
                lbl_mids_by_eid.setdefault(str(r["entity_id"]), []).append(r["memory_unit_id"])
            for eid, mids in lbl_mids_by_eid.items():
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=eid,
                        source_memory_unit_ids=tuple(dict.fromkeys(mids)),
                        match_basis="assertion_label",
                        requires_all_sources_authorized=False,
                    )
                )

        return tuple(candidates)

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        """Expand bounded ``1..max_hops`` raw subgraph via SQL ``WITH RECURSIVE`` + ``LATERAL`` Index-Only Scans."""
        seeds = tuple(dict.fromkeys(s.strip() for s in query.seed_entity_ids if s and s.strip()))
        if not seeds:
            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        with self._pools.memory_connection() as conn:
            # Single-query WITH RECURSIVE + LATERAL for 1..2 hop single-seed queries where
            # hop-1 edge count cannot exceed max_edges before hop 2 starts; hop-by-hop LATERAL
            # Index-Only Scan for deeper (3..5 hop) or multi-seed traversals so max_edges cutoff
            # immediately halts deeper hops without exponential recursive expansion.
            if query.max_hops <= 2 and len(seeds) == 1:
                sql, params = build_recursive_lateral_traversal_sql(
                    tenant_id=tenant_id,
                    seeds=seeds,
                    max_hops=query.max_hops,
                    max_degree_per_node=query.max_degree_per_node,
                    max_edges=query.max_edges,
                )
                all_rows = conn.execute(sql, params).fetchall()
                rows_by_hop: dict[int, list[Mapping[str, Any]]] = {}
                for row in all_rows:
                    rows_by_hop.setdefault(int(row["hop"]), []).append(row)

                frontier: set[str] = set(seeds)
                visited_entities: set[str] = set(seeds)
                candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}
                truncated = False

                for hop_num in range(1, query.max_hops + 1):
                    if not frontier or len(candidate_edge_rows) >= query.max_edges:
                        if frontier and len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                        break
                    # Adversarial safety guard: if a hop-1 neighbor shares >= 18 parallel edges
                    # with the seed, re-query hop 2 via build_lateral_hop_sql with explicit
                    # seen_edge_ids exclusion so hop2_cap can never be saturated by seen edges.
                    if hop_num == 2:
                        hop1_parallel_counts: dict[str, int] = {}
                        for er in candidate_edge_rows.values():
                            f_ep = str(er["from_entity_id"])
                            t_ep = str(er["to_entity_id"])
                            other = t_ep if f_ep == seeds[0] else f_ep
                            hop1_parallel_counts[other] = hop1_parallel_counts.get(other, 0) + 1
                        if any(cnt >= 18 for cnt in hop1_parallel_counts.values()):
                            h2_sql, h2_params = build_lateral_hop_sql(
                                tenant_id=tenant_id,
                                frontier=sorted(frontier),
                                seen_edge_ids=list(candidate_edge_rows.keys()),
                                max_degree_per_node=query.max_degree_per_node,
                            )
                            hop_rows: Sequence[Mapping[str, Any]] = conn.execute(
                                h2_sql, h2_params
                            ).fetchall()
                        else:
                            hop_rows = rows_by_hop.get(hop_num, ())
                    else:
                        hop_rows = rows_by_hop.get(hop_num, ())
                    degree_used: dict[str, int] = {}
                    next_frontier: set[str] = set()
                    for row in hop_rows:
                        edge_id = row["edge_id"]
                        if edge_id in candidate_edge_rows:
                            continue
                        from_id = str(row["from_entity_id"])
                        to_id = str(row["to_entity_id"])
                        frontier_eps = [ep for ep in (from_id, to_id) if ep in frontier]
                        if not frontier_eps:
                            continue
                        if len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                            break
                        if all(
                            degree_used.get(ep, 0) >= query.max_degree_per_node
                            for ep in frontier_eps
                        ):
                            truncated = True
                            continue
                        for ep in frontier_eps:
                            degree_used[ep] = degree_used.get(ep, 0) + 1
                        candidate_edge_rows[edge_id] = row
                        for endpoint in (from_id, to_id):
                            if endpoint not in visited_entities:
                                visited_entities.add(endpoint)
                                next_frontier.add(endpoint)
                    frontier = next_frontier
            else:
                frontier = set(seeds)
                visited_entities = set(seeds)
                candidate_edge_rows = {}
                truncated = False

                for _hop in range(query.max_hops):
                    if not frontier or len(candidate_edge_rows) >= query.max_edges:
                        if frontier and len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                        break

                    sql, params = build_lateral_hop_sql(
                        tenant_id=tenant_id,
                        frontier=sorted(frontier),
                        seen_edge_ids=list(candidate_edge_rows.keys()),
                        max_degree_per_node=query.max_degree_per_node,
                    )
                    rows = conn.execute(sql, params).fetchall()

                    degree_used = {}
                    next_frontier = set()
                    for row in rows:
                        edge_id = row["edge_id"]
                        if edge_id in candidate_edge_rows:
                            continue
                        if len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                            break
                        from_id = str(row["from_entity_id"])
                        to_id = str(row["to_entity_id"])
                        frontier_eps = [ep for ep in (from_id, to_id) if ep in frontier]
                        if frontier_eps and all(
                            degree_used.get(ep, 0) >= query.max_degree_per_node
                            for ep in frontier_eps
                        ):
                            truncated = True
                            continue
                        for ep in frontier_eps:
                            degree_used[ep] = degree_used.get(ep, 0) + 1
                        candidate_edge_rows[edge_id] = row
                        for endpoint in (from_id, to_id):
                            if endpoint not in visited_entities:
                                visited_entities.add(endpoint)
                                next_frontier.add(endpoint)
                    frontier = next_frontier

            return _fetch_subgraph_details(
                conn,
                tenant_id=tenant_id,
                seeds=seeds,
                visited_entities=visited_entities,
                candidate_edge_rows=candidate_edge_rows,
                truncated=truncated,
            )


class _PostgresTunedExtendedQueryView:
    """Benchmark-only tuned implementation of ``BenchmarkExtendedQueryPort``."""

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
        return tuple(
            GraphSeedCandidate(
                entity_id=eid,
                source_memory_unit_ids=tuple(dict.fromkeys(mids)),
                match_basis="assertion_label",
                requires_all_sources_authorized=False,
            )
            for eid, mids in list(mids_by_eid.items())[: query.limit]
        )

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
        per_node_cap = query.max_degree_per_node + 1
        with self._pools.memory_connection() as conn:
            frontier: set[str] = set(seeds)
            visited_entities: set[str] = set(seeds)
            candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}

            for _hop in range(query.max_hops):
                if not frontier or len(candidate_edge_rows) >= query.max_edges:
                    if frontier and len(candidate_edge_rows) >= query.max_edges:
                        truncated = True
                    break

                seen_ids = list(candidate_edge_rows.keys())
                branches: list[str] = []
                params: list[Any] = [sorted(frontier)]

                def _build_branch(col: str, *, exclude_self_loop: bool = False) -> str:
                    parts = ["e.tenant_id = %s", f"e.{col} = f.node_id"]
                    params.append(tenant_id)
                    if exclude_self_loop:
                        parts.append("e.from_entity_id <> f.node_id")
                    if query.allowed_predicates:
                        parts.append("e.predicate = ANY(%s)")
                        params.append(list(query.allowed_predicates))
                    if seen_ids:
                        parts.append("NOT (e.edge_id = ANY(%s::uuid[]))")
                        params.append(seen_ids)
                    if query.valid_at is not None:
                        parts.append(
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
                    params.append(per_node_cap)
                    return (
                        "(SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id "
                        f"FROM orbi_memory.memory_edges e WHERE {' AND '.join(parts)} "
                        "ORDER BY e.edge_id ASC LIMIT %s)"
                    )

                if query.direction in (TraversalDirection.OUTBOUND, TraversalDirection.BOTH):
                    branches.append(_build_branch("from_entity_id"))
                if query.direction in (TraversalDirection.INBOUND, TraversalDirection.BOTH):
                    branches.append(
                        _build_branch(
                            "to_entity_id",
                            exclude_self_loop=(query.direction == TraversalDirection.BOTH),
                        )
                    )
                params.append(per_node_cap)

                sql = f"""
                    WITH frontier(node_id) AS (
                        SELECT DISTINCT unnest(%s::text[])
                    )
                    SELECT DISTINCT
                        lat.edge_id,
                        lat.tenant_id,
                        lat.from_entity_id,
                        lat.predicate,
                        lat.to_entity_id
                    FROM frontier f
                    CROSS JOIN LATERAL (
                        SELECT u.edge_id, u.tenant_id, u.from_entity_id, u.predicate, u.to_entity_id
                        FROM ({" UNION ALL ".join(branches)}) u
                        ORDER BY u.edge_id ASC
                        LIMIT %s
                    ) lat
                    ORDER BY lat.edge_id ASC
                """
                rows = conn.execute(sql, params).fetchall()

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
        fwd_max = (query.max_hops + 1) // 2
        bwd_max = query.max_hops - fwd_max

        if bwd_max == 0:
            sql = f"""
                SELECT
                    ARRAY[e.edge_id] AS edge_ids,
                    ARRAY[e.from_entity_id, e.to_entity_id] AS node_path
                FROM orbi_memory.memory_edges e
                WHERE e.tenant_id = %s
                  AND e.from_entity_id = %s
                  AND e.to_entity_id = %s
                  {pred_clause}
                ORDER BY e.edge_id ASC
                LIMIT %s
            """
            params: list[Any] = [tenant_id, src, dst]
            if query.allowed_predicates:
                params.append(list(query.allowed_predicates))
            params.append(query.max_paths + 1)
        else:
            # Bidirectional meet-in-the-middle search: O(d^(h/2)) instead of O(d^h)
            # while preserving exact simple-path semantics and deterministic ordering.
            sql = f"""
                WITH RECURSIVE
                fwd(curr_node, edge_ids, node_path, depth) AS (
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
                        f.edge_ids || e.edge_id,
                        f.node_path || e.to_entity_id,
                        f.depth + 1
                    FROM fwd f
                    JOIN orbi_memory.memory_edges e
                      ON e.tenant_id = %s
                     AND e.from_entity_id = f.curr_node
                    WHERE f.depth < %s
                      AND f.curr_node <> %s
                      AND NOT (e.to_entity_id = ANY(f.node_path))
                      {pred_clause}
                ),
                bwd(curr_node, edge_ids, node_path, inner_nodes, depth) AS (
                    SELECT
                        e.from_entity_id,
                        ARRAY[e.edge_id],
                        ARRAY[e.from_entity_id, e.to_entity_id],
                        ARRAY[e.to_entity_id],
                        1
                    FROM orbi_memory.memory_edges e
                    WHERE e.tenant_id = %s
                      AND e.to_entity_id = %s
                      AND e.from_entity_id <> %s
                      {pred_clause}
                    UNION ALL
                    SELECT
                        e.from_entity_id,
                        ARRAY[e.edge_id] || b.edge_ids,
                        ARRAY[e.from_entity_id] || b.node_path,
                        ARRAY[b.curr_node] || b.inner_nodes,
                        b.depth + 1
                    FROM bwd b
                    JOIN orbi_memory.memory_edges e
                      ON e.tenant_id = %s
                     AND e.to_entity_id = b.curr_node
                    WHERE b.depth < %s
                      AND b.curr_node <> %s
                      AND NOT (e.from_entity_id = ANY(b.node_path))
                      {pred_clause}
                ),
                all_paths AS (
                    SELECT edge_ids, node_path, depth
                    FROM fwd
                    WHERE curr_node = %s
                    UNION ALL
                    SELECT
                        f.edge_ids || b.edge_ids AS edge_ids,
                        f.node_path || b.inner_nodes AS node_path,
                        f.depth + b.depth AS depth
                    FROM fwd f
                    JOIN bwd b
                      ON b.curr_node = f.curr_node
                    WHERE f.depth = %s
                      AND f.curr_node <> %s
                      AND NOT (f.node_path && b.inner_nodes)
                )
                SELECT edge_ids, node_path
                FROM all_paths
                ORDER BY depth ASC, edge_ids ASC
                LIMIT %s
            """
            params = [tenant_id, src, src]
            if query.allowed_predicates:
                params.append(list(query.allowed_predicates))
            params.extend([tenant_id, fwd_max, dst])
            if query.allowed_predicates:
                params.append(list(query.allowed_predicates))
            params.extend([tenant_id, dst, dst])
            if query.allowed_predicates:
                params.append(list(query.allowed_predicates))
            params.extend([tenant_id, bwd_max, src])
            if query.allowed_predicates:
                params.append(list(query.allowed_predicates))
            params.extend([dst, fwd_max, dst, query.max_paths + 1])

        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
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


class PostgresTunedBenchmarkAdapter(PostgresCurrentBenchmarkAdapter):
    """Benchmark-only ``pg_tuned`` adapter with pg_trgm, covering B-tree, and SQL LATERAL/RECURSIVE queries."""

    backend_id: str = "pg_tuned"

    def __init__(
        self,
        database_url: str,
        *,
        pool_min_size: int = DEFAULT_BENCH_POOL_MIN,
        pool_max_size: int = DEFAULT_BENCH_POOL_MAX,
        backend_id: str | None = None,
    ) -> None:
        super().__init__(
            database_url,
            pool_min_size=pool_min_size,
            pool_max_size=pool_max_size,
            backend_id=backend_id or "pg_tuned",
        )
        self._query_adapter: KnowledgeGraphQueryPort = PostgresTunedKnowledgeGraphQueryAdapter(
            self._pools
        )
        self._extended_view: BenchmarkExtendedQueryPort = _PostgresTunedExtendedQueryView(
            self._pools
        )
