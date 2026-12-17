"""M6.8 Increment 2 workload definitions (A–E), semantic parity verifier, and EXPLAIN plan collector.

Reuses the exact deterministic fixtures from ``workload_queries.json`` across both
``pg_current`` and ``pg_tuned``. Strictly separates:
- Mode A (Phase A isolated): raw ``KnowledgeGraphQueryPort`` / benchmark-extension calls.
- Mode B (End-to-End Phase A+B): Phase A + mandatory production ``authorize_seed_candidates``
  and ``authorize_and_reconstruct_graph`` through ``BranchAuthzFilter`` (PG Gate A + OpenFGA).
"""

from __future__ import annotations

import itertools
import json
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4, uuid5

from benchmarks.graph_backends.adapters.pg_current_adapter import (
    PostgresCurrentBenchmarkAdapter,
)
from benchmarks.graph_backends.adapters.pg_tuned_adapter import (
    PostgresTunedBenchmarkAdapter,
    build_lateral_hop_sql,
    build_recursive_lateral_traversal_sql,
    build_tuned_seed_entities_sql,
    build_tuned_seed_label_sql,
    build_tuned_seed_meta_sql,
)
from benchmarks.graph_backends.contracts import (
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    GraphSeedCandidate,
    GraphTraversalQuery,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    PropertyFilteredEntityQuery,
    RawEntityPathResult,
    RawGraphSubgraph,
    TraversalDirection,
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.graph_authz import (
    authorize_and_reconstruct_graph,
    authorize_seed_candidates,
)
from orbi.modules.mod10_memory.graph_pg import _escape_like
from orbi.modules.mod10_memory.models import (
    DeletionState,
    GraphTraversalResult,
    MemoryAuthContext,
)

_BENCH_MUTATION_NS = UUID("8b1608de-2026-5000-8000-000000000001")


def _parse_iso(raw: str) -> datetime:
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def load_workload_fixtures(dataset_dir: Path | str) -> dict[str, Any]:
    wq_path = Path(dataset_dir).resolve() / "workload_queries.json"
    return json.loads(wq_path.read_text(encoding="utf-8"))


def load_tenant_owner_map(dataset_dir: Path | str) -> dict[UUID, UUID]:
    """Return ``tenant_id -> owner_user_id`` mapping from ``tenants_users.jsonl``."""
    out: dict[UUID, UUID] = {}
    with (Path(dataset_dir).resolve() / "tenants_users.jsonl").open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            rec = json.loads(line)
            tid = UUID(rec["tenant_id"])
            owner = next(u for u in rec["users"] if u["role"] == "OWNER")
            out[tid] = UUID(owner["user_id"])
    return out


# ---------------------------------------------------------------------------
# Canonical Result Normalizers & Exact Semantic Parity Verification (§5 & §10)
# ---------------------------------------------------------------------------


def canonicalize_seed_candidates(
    candidates: Sequence[GraphSeedCandidate],
) -> list[dict[str, Any]]:
    items = [
        {
            "entity_id": c.entity_id,
            "match_basis": c.match_basis,
            "requires_all_sources_authorized": bool(c.requires_all_sources_authorized),
            "source_memory_unit_ids": sorted(str(u) for u in c.source_memory_unit_ids),
        }
        for c in candidates
    ]
    items.sort(key=lambda x: (x["match_basis"], x["entity_id"], tuple(x["source_memory_unit_ids"])))
    return items


def canonicalize_subgraph(sub: RawGraphSubgraph) -> dict[str, Any]:
    entities = []
    for e in sorted(sub.entities, key=lambda x: x.entity_id):
        assertions = [
            {
                "asserted_canonical_key": a.asserted_canonical_key,
                "asserted_entity_type": a.asserted_entity_type,
                "attributes": dict(a.attributes),
                "entity_id": a.entity_id,
                "label": a.label,
                "memory_unit_id": str(a.memory_unit_id),
            }
            for a in sorted(e.assertions, key=lambda x: str(x.memory_unit_id))
        ]
        entities.append(
            {
                "assertions": assertions,
                "assertions_complete": bool(e.assertions_complete),
                "canonical_key": e.canonical_key,
                "entity_id": e.entity_id,
                "entity_type": e.entity_type,
                "tenant_id": str(e.tenant_id),
                "total_assertion_count": int(e.total_assertion_count),
            }
        )

    edges = []
    for ed in sorted(sub.edges, key=lambda x: str(x.edge_id)):
        sources = [
            {
                "attributes": dict(s.attributes),
                "edge_id": str(s.edge_id),
                "memory_unit_id": str(s.memory_unit_id),
                "valid_from": s.valid_from.isoformat() if s.valid_from else None,
                "valid_to": s.valid_to.isoformat() if s.valid_to else None,
            }
            for s in sorted(ed.sources, key=lambda x: str(x.memory_unit_id))
        ]
        edges.append(
            {
                "edge_id": str(ed.edge_id),
                "from_entity_id": ed.from_entity_id,
                "predicate": ed.predicate,
                "sources": sources,
                "tenant_id": str(ed.tenant_id),
                "to_entity_id": ed.to_entity_id,
            }
        )

    return {
        "edges": edges,
        "entities": entities,
        "seed_entity_ids": list(sub.seed_entity_ids),
        "truncated": bool(sub.truncated),
    }


def canonicalize_path_result(res: RawEntityPathResult) -> dict[str, Any]:
    paths = [
        [str(e.edge_id) for e in path]
        for path in res.paths
    ]
    paths.sort(key=lambda p: (len(p), tuple(p)))
    return {
        "entity_ids": sorted(e.entity_id for e in res.entities),
        "paths": paths,
        "source_entity_id": res.source_entity_id,
        "target_entity_id": res.target_entity_id,
        "truncated": bool(res.truncated),
    }


def canonicalize_authorized_result(res: GraphTraversalResult) -> dict[str, Any]:
    return {
        "edge_ids": sorted(str(e.edge_id) for e in res.edges),
        "entity_ids": sorted(e.entity_id for e in res.entities),
        "entity_meta": sorted(
            (e.entity_id, e.entity_type, e.canonical_key, sorted(str(u) for u in e.source_memory_unit_ids))
            for e in res.entities
        ),
        "failed_closed": bool(res.failed_closed),
        "paths": sorted(
            (tuple(p.entity_ids), tuple(str(e.edge_id) for e in p.edges))
            for p in res.paths
        ),
        "reason": res.reason,
    }


def execute_authorized_graph_retrieval(
    *,
    query_port: Any,
    authz_filter: BranchAuthzFilter,
    auth_ctx: MemoryAuthContext,
    terms: Sequence[str],
    explicit_entity_ids: Sequence[str] = (),
    max_hops: int = 2,
    max_degree_per_node: int = 64,
    max_edges: int = 256,
    max_paths: int = 64,
) -> GraphTraversalResult:
    """Execute full Phase A + Phase B authorized multi-hop retrieval (ADR-013)."""
    raw_seeds = query_port.find_seed_entities(
        tenant_id=auth_ctx.tenant_id,
        terms=terms,
        explicit_entity_ids=explicit_entity_ids,
        limit=25,
    )
    auth_seeds, failed_closed, reason = authorize_seed_candidates(
        auth_ctx=auth_ctx,
        candidates=raw_seeds,
        authz_gate=authz_filter,
        active_belief_only=True,
        limit=25,
    )
    if failed_closed or not auth_seeds:
        return GraphTraversalResult(
            entities=(),
            edges=(),
            paths=(),
            failed_closed=failed_closed,
            reason=reason,
        )
    raw_sub = query_port.traverse_subgraph(
        tenant_id=auth_ctx.tenant_id,
        query=GraphTraversalQuery(
            seed_entity_ids=auth_seeds,
            max_hops=max_hops,
            max_degree_per_node=max_degree_per_node,
            max_edges=max_edges,
            max_paths=max_paths,
        ),
    )
    return authorize_and_reconstruct_graph(
        auth_ctx=auth_ctx,
        subgraph=raw_sub,
        authz_gate=authz_filter,
        active_belief_only=True,
        max_hops=max_hops,
        max_paths=max_paths,
    )


@dataclass(frozen=True)
class ParityCheckSummary:
    """Exact semantic parity result for one workload category."""

    workload_id: str
    scope: str  # "production_port" | "benchmark_extended"
    checked: int
    passed: int
    failed: int
    mismatches: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return self.failed == 0 and self.checked > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "checked": self.checked,
            "failed": self.failed,
            "mismatches": list(self.mismatches[:5]),
            "ok": self.ok,
            "passed": self.passed,
            "scope": self.scope,
            "workload_id": self.workload_id,
        }


def verify_pg_semantic_parity(
    *,
    pg_current: PostgresCurrentBenchmarkAdapter,
    pg_tuned: PostgresTunedBenchmarkAdapter,
    dataset_dir: Path | str,
    authz_filter_current: BranchAuthzFilter | None = None,
    authz_filter_tuned: BranchAuthzFilter | None = None,
    max_samples_per_workload: int = 10,
) -> dict[str, Any]:
    """Compare ``pg_tuned`` vs ``pg_current`` across standard and extended queries.

    Any mismatch in standard production-port queries marks overall parity ``FAIL``.
    """
    wq = load_workload_fixtures(dataset_dir)["workloads"]
    q_cur = pg_current.query_port
    q_tun = pg_tuned.query_port
    ext_cur = pg_current.extended_query_view()
    ext_tun = pg_tuned.extended_query_view()

    summaries: list[ParityCheckSummary] = []

    def _check_group(
        wid: str,
        scope: str,
        items: Sequence[Any],
        fn: Callable[[Any], tuple[Any, Any, str]],
    ) -> None:
        subset = list(items)[:max_samples_per_workload]
        passed = 0
        mismatches: list[str] = []
        for item in subset:
            c_val, t_val, label = fn(item)
            if c_val == t_val:
                passed += 1
            else:
                mismatches.append(f"{label}: pg_current != pg_tuned")
        summaries.append(
            ParityCheckSummary(
                workload_id=wid,
                scope=scope,
                checked=len(subset),
                passed=passed,
                failed=len(mismatches),
                mismatches=tuple(mismatches),
            )
        )

    cat_a = wq["A_seed_entity_lookup"]
    _check_group(
        "W-A1",
        "production_port",
        cat_a["exact_entity_lookup"],
        lambda q: (
            canonicalize_seed_candidates(
                q_cur.find_seed_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    terms=(),
                    explicit_entity_ids=q["explicit_entity_ids"],
                    limit=int(q["limit"]),
                )
            ),
            canonicalize_seed_candidates(
                q_tun.find_seed_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    terms=(),
                    explicit_entity_ids=q["explicit_entity_ids"],
                    limit=int(q["limit"]),
                )
            ),
            q["query_id"],
        ),
    )
    _check_group(
        "W-A2",
        "production_port",
        cat_a["substring_label_lookup"],
        lambda q: (
            canonicalize_seed_candidates(
                q_cur.find_seed_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    terms=q["terms"],
                    limit=int(q["limit"]),
                )
            ),
            canonicalize_seed_candidates(
                q_tun.find_seed_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    terms=q["terms"],
                    limit=int(q["limit"]),
                )
            ),
            q["query_id"],
        ),
    )
    _check_group(
        "W-A3",
        "benchmark_extended",
        cat_a["property_filtered_lookup"],
        lambda q: (
            canonicalize_seed_candidates(
                ext_cur.find_entities_by_properties(
                    tenant_id=UUID(q["tenant_id"]),
                    query=PropertyFilteredEntityQuery(
                        entity_type=q.get("entity_type"),
                        attribute_filters=q.get("attribute_filters", {}),
                        limit=int(q["limit"]),
                    ),
                )
            ),
            canonicalize_seed_candidates(
                ext_tun.find_entities_by_properties(
                    tenant_id=UUID(q["tenant_id"]),
                    query=PropertyFilteredEntityQuery(
                        entity_type=q.get("entity_type"),
                        attribute_filters=q.get("attribute_filters", {}),
                        limit=int(q["limit"]),
                    ),
                )
            ),
            q["query_id"],
        ),
    )

    cat_b = wq["B_graph_traversal"]
    for wid, key in (
        ("W-B0", "one_hop_traversal"),
        ("W-B1", "two_hop_traversal"),
        ("W-B2", "three_hop_traversal"),
        ("W-B3", "four_hop_traversal"),
        ("W-B6", "high_degree_hub_traversal"),
    ):
        _check_group(
            wid,
            "production_port",
            cat_b[key],
            lambda q: (
                canonicalize_subgraph(
                    q_cur.traverse_subgraph(
                        tenant_id=UUID(q["tenant_id"]),
                        query=GraphTraversalQuery(
                            seed_entity_ids=tuple(q["seed_entity_ids"]),
                            max_hops=int(q["max_hops"]),
                            max_degree_per_node=int(q["max_degree_per_node"]),
                            max_edges=int(q["max_edges"]),
                            max_paths=int(q["max_paths"]),
                        ),
                    )
                ),
                canonicalize_subgraph(
                    q_tun.traverse_subgraph(
                        tenant_id=UUID(q["tenant_id"]),
                        query=GraphTraversalQuery(
                            seed_entity_ids=tuple(q["seed_entity_ids"]),
                            max_hops=int(q["max_hops"]),
                            max_degree_per_node=int(q["max_degree_per_node"]),
                            max_edges=int(q["max_edges"]),
                            max_paths=int(q["max_paths"]),
                        ),
                    )
                ),
                q["query_id"],
            ),
        )

    _check_group(
        "W-B4",
        "benchmark_extended",
        cat_b["directional_traversal"],
        lambda q: (
            canonicalize_subgraph(
                ext_cur.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        max_paths=int(q["max_paths"]),
                        direction=TraversalDirection(q["direction"]),
                    ),
                )
            ),
            canonicalize_subgraph(
                ext_tun.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        max_paths=int(q["max_paths"]),
                        direction=TraversalDirection(q["direction"]),
                    ),
                )
            ),
            q["query_id"],
        ),
    )
    _check_group(
        "W-B5",
        "benchmark_extended",
        cat_b["predicate_filtered_traversal"],
        lambda q: (
            canonicalize_subgraph(
                ext_cur.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        max_paths=int(q["max_paths"]),
                        direction=TraversalDirection(q["direction"]),
                        allowed_predicates=tuple(q["allowed_predicates"]),
                    ),
                )
            ),
            canonicalize_subgraph(
                ext_tun.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        max_paths=int(q["max_paths"]),
                        direction=TraversalDirection(q["direction"]),
                        allowed_predicates=tuple(q["allowed_predicates"]),
                    ),
                )
            ),
            q["query_id"],
        ),
    )

    cat_c = wq["C_realistic_authorized_retrieval"]
    _check_group(
        "W-C3",
        "benchmark_extended",
        cat_c["path_exploration_retrieval"],
        lambda q: (
            canonicalize_path_result(
                ext_cur.find_paths_between_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    query=EntityPathQuery(
                        source_entity_id=q["source_entity_id"],
                        target_entity_id=q["target_entity_id"],
                        max_hops=int(q["max_hops"]),
                        max_paths=int(q["max_paths"]),
                        allowed_predicates=tuple(q.get("allowed_predicates", ())),
                    ),
                )
            ),
            canonicalize_path_result(
                ext_tun.find_paths_between_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    query=EntityPathQuery(
                        source_entity_id=q["source_entity_id"],
                        target_entity_id=q["target_entity_id"],
                        max_hops=int(q["max_hops"]),
                        max_paths=int(q["max_paths"]),
                        allowed_predicates=tuple(q.get("allowed_predicates", ())),
                    ),
                )
            ),
            q["query_id"],
        ),
    )
    _check_group(
        "W-C4",
        "benchmark_extended",
        cat_c["temporal_filtered_retrieval"],
        lambda q: (
            canonicalize_subgraph(
                ext_cur.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        allowed_predicates=tuple(q.get("allowed_predicates", ())),
                        valid_at=_parse_iso(q["valid_at"]),
                    ),
                )
            ),
            canonicalize_subgraph(
                ext_tun.traverse_subgraph_extended(
                    tenant_id=UUID(q["tenant_id"]),
                    query=ExtendedGraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        allowed_predicates=tuple(q.get("allowed_predicates", ())),
                        valid_at=_parse_iso(q["valid_at"]),
                    ),
                )
            ),
            q["query_id"],
        ),
    )

    if authz_filter_current is not None and authz_filter_tuned is not None:
        _check_group(
            "W-C1_C2_authorized",
            "production_port",
            cat_c["mixed_visibility_retrieval"],
            lambda q: (
                canonicalize_authorized_result(
                    execute_authorized_graph_retrieval(
                        query_port=q_cur,
                        authz_filter=authz_filter_current,
                        auth_ctx=MemoryAuthContext(
                            tenant_id=UUID(q["tenant_id"]),
                            actor_user_id=UUID(q["actor_user_id"]),
                            actor_principal=q["actor_principal"],
                        ),
                        terms=q["terms"],
                        explicit_entity_ids=q["seed_entity_ids"],
                        max_hops=int(q["max_hops"]),
                    )
                ),
                canonicalize_authorized_result(
                    execute_authorized_graph_retrieval(
                        query_port=q_tun,
                        authz_filter=authz_filter_tuned,
                        auth_ctx=MemoryAuthContext(
                            tenant_id=UUID(q["tenant_id"]),
                            actor_user_id=UUID(q["actor_user_id"]),
                            actor_principal=q["actor_principal"],
                        ),
                        terms=q["terms"],
                        explicit_entity_ids=q["seed_entity_ids"],
                        max_hops=int(q["max_hops"]),
                    )
                ),
                q["query_id"],
            ),
        )

    prod_ok = all(s.ok for s in summaries if s.scope == "production_port")
    ext_ok = all(s.ok for s in summaries if s.scope == "benchmark_extended")
    return {
        "overall_parity_ok": prod_ok and ext_ok,
        "production_port_parity_ok": prod_ok,
        "extended_query_parity_ok": ext_ok,
        "workloads": [s.to_dict() for s in summaries],
    }


# ---------------------------------------------------------------------------
# EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) Collector (§10)
# ---------------------------------------------------------------------------


def collect_representative_query_plans(
    adapter: PostgresCurrentBenchmarkAdapter,
    dataset_dir: Path | str,
) -> dict[str, Any]:
    """Capture real ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` plans for seed and traversal queries."""
    wq = load_workload_fixtures(dataset_dir)["workloads"]
    is_tuned = isinstance(adapter, PostgresTunedBenchmarkAdapter)
    plans: dict[str, Any] = {}

    # 1. Seed lookup (W-A2)
    q_a2 = wq["A_seed_entity_lookup"]["substring_label_lookup"][0]
    tid_a2 = UUID(q_a2["tenant_id"])
    term_a2 = str(q_a2["terms"][0])
    norm_a2 = term_a2.lower().replace(" ", "_")
    pat_a2 = f"%{_escape_like(term_a2)}%"
    pat_key_a2 = f"%{_escape_like(norm_a2)}%"

    if is_tuned:
        ent_sql, ent_params = build_tuned_seed_entities_sql(tid_a2, [term_a2], 25)
        meta_sql, meta_params = build_tuned_seed_meta_sql(tid_a2, [term_a2], 25)
        lbl_sql, lbl_params = build_tuned_seed_label_sql(tid_a2, [term_a2], 25)
    else:
        ent_sql = """
            SELECT entity_id, canonical_key
            FROM orbi_memory.memory_entities
            WHERE tenant_id = %s
              AND (lower(entity_id) = lower(%s) OR lower(canonical_key) = lower(%s)
                   OR canonical_key ILIKE %s ESCAPE '\\' OR entity_id ILIKE %s ESCAPE '\\')
            ORDER BY entity_id ASC
            LIMIT %s
        """
        ent_params = [tid_a2, term_a2, norm_a2, pat_key_a2, pat_a2, 50]
        meta_sql = """
            SELECT DISTINCT entity_id
            FROM orbi_memory.memory_entity_assertions
            WHERE tenant_id = %s
              AND (lower(COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) = lower(%s)
                   OR lower(COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) = lower(%s)
                   OR COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '') ILIKE %s ESCAPE '\\'
                   OR COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '') ILIKE %s ESCAPE '\\')
            ORDER BY entity_id ASC
            LIMIT %s
        """
        meta_params = [tid_a2, term_a2, norm_a2, pat_key_a2, pat_a2, 50]
        lbl_sql = """
            SELECT a.entity_id, a.memory_unit_id
            FROM orbi_memory.memory_entity_assertions a
            WHERE a.tenant_id = %s
              AND (a.label ILIKE %s ESCAPE '\\')
            ORDER BY a.entity_id ASC, a.memory_unit_id ASC
            LIMIT %s
        """
        lbl_params = [tid_a2, pat_a2, 100]

    plans["W-A2_seed_entities"] = adapter.explain_analyze_json(ent_sql, ent_params)
    plans["W-A2_seed_meta_ckey"] = adapter.explain_analyze_json(meta_sql, meta_params)
    plans["W-A2_seed_label"] = adapter.explain_analyze_json(lbl_sql, lbl_params)

    # 1b. Selective entity substring lookup (validates pg_trgm GIN index plan on selective terms)
    selective_term = "00042"
    sel_pat = f"%{_escape_like(selective_term)}%"
    if is_tuned:
        sel_sql, sel_params = build_tuned_seed_entities_sql(tid_a2, [selective_term], 25)
    else:
        sel_sql = """
            SELECT entity_id, canonical_key
            FROM orbi_memory.memory_entities
            WHERE tenant_id = %s
              AND (lower(entity_id) = lower(%s) OR lower(canonical_key) = lower(%s)
                   OR canonical_key ILIKE %s ESCAPE '\\' OR entity_id ILIKE %s ESCAPE '\\')
            ORDER BY entity_id ASC
            LIMIT %s
        """
        sel_params = [tid_a2, selective_term, selective_term, sel_pat, sel_pat, 50]
    plans["W-A2_seed_entities_selective"] = adapter.explain_analyze_json(sel_sql, sel_params)

    # 2. High-degree hub traversal (W-B6)
    q_hub = wq["B_graph_traversal"]["high_degree_hub_traversal"][0]
    tid_hub = UUID(q_hub["tenant_id"])
    hub_seeds = list(q_hub["seed_entity_ids"])
    if is_tuned:
        hub_sql, hub_params = build_recursive_lateral_traversal_sql(
            tenant_id=tid_hub,
            seeds=hub_seeds,
            max_hops=int(q_hub["max_hops"]),
            max_degree_per_node=int(q_hub["max_degree_per_node"]),
            max_edges=int(q_hub["max_edges"]),
        )
        hop1_lat_sql, hop1_lat_params = build_lateral_hop_sql(
            tenant_id=tid_hub,
            frontier=hub_seeds,
            seen_edge_ids=(),
            max_degree_per_node=int(q_hub["max_degree_per_node"]),
        )
        plans["W-B6_hub_lateral_hop1"] = adapter.explain_analyze_json(hop1_lat_sql, hop1_lat_params)
        plans["W-B6_hub_recursive_2hop"] = adapter.explain_analyze_json(hub_sql, hub_params)
    else:
        hub_sql = """
            SELECT edge_id, tenant_id, from_entity_id, predicate, to_entity_id
            FROM orbi_memory.memory_edges
            WHERE tenant_id = %s
              AND (from_entity_id = ANY(%s) OR to_entity_id = ANY(%s))
            ORDER BY edge_id ASC
        """
        plans["W-B6_hub_hop1_unbounded"] = adapter.explain_analyze_json(
            hub_sql, [tid_hub, hub_seeds, hub_seeds]
        )

    # 3. Standard 2-hop traversal (W-B1)
    q_b1 = wq["B_graph_traversal"]["two_hop_traversal"][0]
    tid_b1 = UUID(q_b1["tenant_id"])
    b1_seeds = list(q_b1["seed_entity_ids"])
    if is_tuned:
        b1_sql, b1_params = build_lateral_hop_sql(
            tenant_id=tid_b1,
            frontier=b1_seeds,
            seen_edge_ids=(),
            max_degree_per_node=int(q_b1["max_degree_per_node"]),
        )
    else:
        b1_sql = """
            SELECT edge_id, tenant_id, from_entity_id, predicate, to_entity_id
            FROM orbi_memory.memory_edges
            WHERE tenant_id = %s
              AND (from_entity_id = ANY(%s) OR to_entity_id = ANY(%s))
            ORDER BY edge_id ASC
        """
        b1_params = [tid_b1, b1_seeds, b1_seeds]
    plans["W-B1_hop1_expansion"] = adapter.explain_analyze_json(b1_sql, b1_params)

    return plans


# ---------------------------------------------------------------------------
# Executable Workload Callables for Runner (Categories A, B, C, D, E)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WorkloadCallableSpec:
    """Single-client or lifecycle workload specification executed by ``runner.py``."""

    workload_id: str
    category: str
    mode: str  # "phase_a_isolated" | "phase_ab_end_to_end" | "mutation_lifecycle"
    scope: str  # "production_port" | "benchmark_extended"
    fn: Callable[[int], Any]


def build_query_workloads(
    *,
    adapter: PostgresCurrentBenchmarkAdapter,
    dataset_dir: Path | str,
    authz_filter: BranchAuthzFilter | None = None,
) -> dict[str, WorkloadCallableSpec]:
    """Construct deterministic parameterized callables for Workloads A, B, C, and D."""
    wq = load_workload_fixtures(dataset_dir)["workloads"]
    owners = load_tenant_owner_map(dataset_dir)
    q_port = adapter.query_port
    ext_port = adapter.extended_query_view()

    cat_a = wq["A_seed_entity_lookup"]
    cat_b = wq["B_graph_traversal"]
    cat_c = wq["C_realistic_authorized_retrieval"]
    cat_d = wq["D_mutation_and_projection_lifecycle"]

    workloads: dict[str, WorkloadCallableSpec] = {}

    # Category A: Seed / Entity Lookup
    a1_list = cat_a["exact_entity_lookup"]
    workloads["W-A1"] = WorkloadCallableSpec(
        workload_id="W-A1",
        category="A_seed_entity_lookup",
        mode="phase_a_isolated",
        scope="production_port",
        fn=lambda i: q_port.find_seed_entities(
            tenant_id=UUID(a1_list[i % len(a1_list)]["tenant_id"]),
            terms=(),
            explicit_entity_ids=a1_list[i % len(a1_list)]["explicit_entity_ids"],
            limit=int(a1_list[i % len(a1_list)]["limit"]),
        ),
    )

    a2_list = cat_a["substring_label_lookup"]
    workloads["W-A2"] = WorkloadCallableSpec(
        workload_id="W-A2",
        category="A_seed_entity_lookup",
        mode="phase_a_isolated",
        scope="production_port",
        fn=lambda i: q_port.find_seed_entities(
            tenant_id=UUID(a2_list[i % len(a2_list)]["tenant_id"]),
            terms=a2_list[i % len(a2_list)]["terms"],
            limit=int(a2_list[i % len(a2_list)]["limit"]),
        ),
    )

    a3_list = cat_a["property_filtered_lookup"]
    workloads["W-A3"] = WorkloadCallableSpec(
        workload_id="W-A3",
        category="A_seed_entity_lookup",
        mode="phase_a_isolated",
        scope="benchmark_extended",
        fn=lambda i: ext_port.find_entities_by_properties(
            tenant_id=UUID(a3_list[i % len(a3_list)]["tenant_id"]),
            query=PropertyFilteredEntityQuery(
                entity_type=a3_list[i % len(a3_list)].get("entity_type"),
                attribute_filters=a3_list[i % len(a3_list)].get("attribute_filters", {}),
                limit=int(a3_list[i % len(a3_list)]["limit"]),
            ),
        ),
    )

    a4_whale = cat_a["tenant_skewed_lookup"]["whale_queries"]
    workloads["W-A4_whale"] = WorkloadCallableSpec(
        workload_id="W-A4_whale",
        category="A_seed_entity_lookup",
        mode="phase_a_isolated",
        scope="production_port",
        fn=lambda i: q_port.find_seed_entities(
            tenant_id=UUID(a4_whale[i % len(a4_whale)]["tenant_id"]),
            terms=a4_whale[i % len(a4_whale)]["terms"],
            limit=int(a4_whale[i % len(a4_whale)]["limit"]),
        ),
    )

    a4_small = cat_a["tenant_skewed_lookup"]["small_queries"]
    workloads["W-A4_small"] = WorkloadCallableSpec(
        workload_id="W-A4_small",
        category="A_seed_entity_lookup",
        mode="phase_a_isolated",
        scope="production_port",
        fn=lambda i: q_port.find_seed_entities(
            tenant_id=UUID(a4_small[i % len(a4_small)]["tenant_id"]),
            terms=a4_small[i % len(a4_small)]["terms"],
            limit=int(a4_small[i % len(a4_small)]["limit"]),
        ),
    )

    # Category B: Graph Traversal
    def _make_std_traversal(items: list[dict[str, Any]]) -> Callable[[int], Any]:
        def _call(i: int) -> Any:
            q = items[i % len(items)]
            return q_port.traverse_subgraph(
                tenant_id=UUID(q["tenant_id"]),
                query=GraphTraversalQuery(
                    seed_entity_ids=tuple(q["seed_entity_ids"]),
                    max_hops=int(q["max_hops"]),
                    max_degree_per_node=int(q["max_degree_per_node"]),
                    max_edges=int(q["max_edges"]),
                    max_paths=int(q["max_paths"]),
                ),
            )
        return _call

    for wid, key in (
        ("W-B0", "one_hop_traversal"),
        ("W-B1", "two_hop_traversal"),
        ("W-B2", "three_hop_traversal"),
        ("W-B3", "four_hop_traversal"),
        ("W-B6", "high_degree_hub_traversal"),
    ):
        workloads[wid] = WorkloadCallableSpec(
            workload_id=wid,
            category="B_graph_traversal",
            mode="phase_a_isolated",
            scope="production_port",
            fn=_make_std_traversal(cat_b[key]),
        )

    b4_list = cat_b["directional_traversal"]
    workloads["W-B4"] = WorkloadCallableSpec(
        workload_id="W-B4",
        category="B_graph_traversal",
        mode="phase_a_isolated",
        scope="benchmark_extended",
        fn=lambda i: ext_port.traverse_subgraph_extended(
            tenant_id=UUID(b4_list[i % len(b4_list)]["tenant_id"]),
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=tuple(b4_list[i % len(b4_list)]["seed_entity_ids"]),
                max_hops=int(b4_list[i % len(b4_list)]["max_hops"]),
                max_degree_per_node=int(b4_list[i % len(b4_list)]["max_degree_per_node"]),
                max_edges=int(b4_list[i % len(b4_list)]["max_edges"]),
                max_paths=int(b4_list[i % len(b4_list)]["max_paths"]),
                direction=TraversalDirection(b4_list[i % len(b4_list)]["direction"]),
            ),
        ),
    )

    b5_list = cat_b["predicate_filtered_traversal"]
    workloads["W-B5"] = WorkloadCallableSpec(
        workload_id="W-B5",
        category="B_graph_traversal",
        mode="phase_a_isolated",
        scope="benchmark_extended",
        fn=lambda i: ext_port.traverse_subgraph_extended(
            tenant_id=UUID(b5_list[i % len(b5_list)]["tenant_id"]),
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=tuple(b5_list[i % len(b5_list)]["seed_entity_ids"]),
                max_hops=int(b5_list[i % len(b5_list)]["max_hops"]),
                max_degree_per_node=int(b5_list[i % len(b5_list)]["max_degree_per_node"]),
                max_edges=int(b5_list[i % len(b5_list)]["max_edges"]),
                max_paths=int(b5_list[i % len(b5_list)]["max_paths"]),
                direction=TraversalDirection(b5_list[i % len(b5_list)]["direction"]),
                allowed_predicates=tuple(b5_list[i % len(b5_list)]["allowed_predicates"]),
            ),
        ),
    )

    # Category C: Realistic Authorized Retrieval (Mode B separated from Phase A)
    c3_list = cat_c["path_exploration_retrieval"]
    workloads["W-C3"] = WorkloadCallableSpec(
        workload_id="W-C3",
        category="C_realistic_authorized_retrieval",
        mode="phase_a_isolated",
        scope="benchmark_extended",
        fn=lambda i: ext_port.find_paths_between_entities(
            tenant_id=UUID(c3_list[i % len(c3_list)]["tenant_id"]),
            query=EntityPathQuery(
                source_entity_id=c3_list[i % len(c3_list)]["source_entity_id"],
                target_entity_id=c3_list[i % len(c3_list)]["target_entity_id"],
                max_hops=int(c3_list[i % len(c3_list)]["max_hops"]),
                max_paths=int(c3_list[i % len(c3_list)]["max_paths"]),
                allowed_predicates=tuple(c3_list[i % len(c3_list)].get("allowed_predicates", ())),
            ),
        ),
    )

    c4_list = cat_c["temporal_filtered_retrieval"]
    workloads["W-C4"] = WorkloadCallableSpec(
        workload_id="W-C4",
        category="C_realistic_authorized_retrieval",
        mode="phase_a_isolated",
        scope="benchmark_extended",
        fn=lambda i: ext_port.traverse_subgraph_extended(
            tenant_id=UUID(c4_list[i % len(c4_list)]["tenant_id"]),
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=tuple(c4_list[i % len(c4_list)]["seed_entity_ids"]),
                max_hops=int(c4_list[i % len(c4_list)]["max_hops"]),
                max_degree_per_node=int(c4_list[i % len(c4_list)]["max_degree_per_node"]),
                max_edges=int(c4_list[i % len(c4_list)]["max_edges"]),
                allowed_predicates=tuple(c4_list[i % len(c4_list)].get("allowed_predicates", ())),
                valid_at=_parse_iso(c4_list[i % len(c4_list)]["valid_at"]),
            ),
        ),
    )

    if authz_filter is not None:
        c_vis_list = cat_c["mixed_visibility_retrieval"]
        owner_c = [q for q in c_vis_list if q["actor_role"] == "OWNER"] or c_vis_list
        member_c = [q for q in c_vis_list if q["actor_role"] == "MEMBER"] or c_vis_list

        def _make_authz_fn(items: list[dict[str, Any]]) -> Callable[[int], Any]:
            def _call(i: int) -> Any:
                q = items[i % len(items)]
                return execute_authorized_graph_retrieval(
                    query_port=q_port,
                    authz_filter=authz_filter,
                    auth_ctx=MemoryAuthContext(
                        tenant_id=UUID(q["tenant_id"]),
                        actor_user_id=UUID(q["actor_user_id"]),
                        actor_principal=q["actor_principal"],
                    ),
                    terms=q["terms"],
                    explicit_entity_ids=q["seed_entity_ids"],
                    max_hops=int(q["max_hops"]),
                )
            return _call

        workloads["W-C1"] = WorkloadCallableSpec(
            workload_id="W-C1",
            category="C_realistic_authorized_retrieval",
            mode="phase_ab_end_to_end",
            scope="production_port",
            fn=_make_authz_fn(owner_c),
        )
        workloads["W-C2"] = WorkloadCallableSpec(
            workload_id="W-C2",
            category="C_realistic_authorized_retrieval",
            mode="phase_ab_end_to_end",
            scope="production_port",
            fn=_make_authz_fn(member_c),
        )

    # Category D: Mutation & Projection Lifecycle (isolated synthetic unit IDs per iteration)
    upsert_templates = cat_d["unit_upsert_scenarios"]
    hub_q = cat_b["high_degree_hub_traversal"][0]
    hub_tid = UUID(hub_q["tenant_id"])
    hub_eid = hub_q["seed_entity_ids"][0]
    hub_owner = owners[hub_tid]
    mut_counter = itertools.count(1)
    mut_lock = threading.Lock()
    mut_run_nonce = uuid4().hex[:12]

    def _next_mut_id(tag: str) -> UUID:
        with mut_lock:
            n = next(mut_counter)
        return uuid5(_BENCH_MUTATION_NS, f"{adapter.backend_id}:{mut_run_nonce}:{tag}:{n}")

    def _wd1_insert(i: int) -> Any:
        tmpl = upsert_templates[i % len(upsert_templates)]["snapshot"]
        tid = UUID(tmpl["tenant_id"])
        uid = _next_mut_id("wd1")
        e0 = tmpl["entities"][0]
        ed0 = tmpl["edges"][0]
        snap = ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=uid,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=e0["entity_id"],
                    entity_type=e0["entity_type"],
                    canonical_key=e0["canonical_key"],
                    memory_unit_id=uid,
                    label=e0["label"],
                    attributes=dict(e0["attributes"]),
                    asserted_entity_type=e0["entity_type"],
                    asserted_canonical_key=e0["canonical_key"],
                ),
            ),
            edges=(
                ProjectedEdgeSource(
                    edge_id=_next_mut_id("wd1_edge"),
                    from_entity_id=ed0["from_entity_id"],
                    predicate=ed0["predicate"],
                    to_entity_id=ed0["to_entity_id"],
                    memory_unit_id=uid,
                    attributes=dict(ed0["attributes"]),
                    valid_from=datetime(2026, 1, 1, tzinfo=timezone.utc),
                ),
            ),
        )
        res = adapter.upsert_authoritative_unit(snapshot=snap, owner_user_id=owners[tid])
        assert res.applied is True
        # Clean up synthetic unit via delete so repeated iterations don't bloat graph indefinitely.
        adapter.delete_authoritative_unit(tenant_id=tid, memory_unit_id=uid, source_version=2)
        return res

    def _wd2_replace_and_stale(i: int) -> Any:
        tmpl = upsert_templates[i % len(upsert_templates)]["snapshot"]
        tid = UUID(tmpl["tenant_id"])
        uid = _next_mut_id("wd2")
        e0 = tmpl["entities"][0]
        base = ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=uid,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=e0["entity_id"],
                    entity_type=e0["entity_type"],
                    canonical_key=e0["canonical_key"],
                    memory_unit_id=uid,
                    label=f"{e0['label']} v1",
                    attributes={"status": "active", "domain": "engineering"},
                    asserted_entity_type=e0["entity_type"],
                    asserted_canonical_key=e0["canonical_key"],
                ),
            ),
        )
        adapter.upsert_authoritative_unit(snapshot=base, owner_user_id=owners[tid])
        v2 = ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=uid,
            source_version=2,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=e0["entity_id"],
                    entity_type=e0["entity_type"],
                    canonical_key=e0["canonical_key"],
                    memory_unit_id=uid,
                    label=f"{e0['label']} v2",
                    attributes={"status": "review", "domain": "engineering"},
                    asserted_entity_type=e0["entity_type"],
                    asserted_canonical_key=e0["canonical_key"],
                ),
            ),
        )
        r_upd = adapter.upsert_authoritative_unit(snapshot=v2, owner_user_id=owners[tid])
        assert r_upd.applied is True and r_upd.applied_version == 2
        r_stale = adapter.upsert_authoritative_unit(snapshot=base, owner_user_id=owners[tid])
        assert r_stale.applied is False and r_stale.stale_rejected is True
        adapter.delete_authoritative_unit(tenant_id=tid, memory_unit_id=uid, source_version=3)
        return r_stale

    def _wd3_shared_hub_update(i: int) -> Any:
        tmpl = upsert_templates[0]["snapshot"]
        ed0 = tmpl["edges"][0]
        target_eid = ed0["to_entity_id"] if ed0["to_entity_id"] != hub_eid else ed0["from_entity_id"]
        uid = _next_mut_id("wd3")
        snap = ProjectedUnitSnapshot(
            tenant_id=hub_tid,
            memory_unit_id=uid,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=hub_eid,
                    entity_type=hub_eid.split(":", 1)[0],
                    canonical_key=hub_eid.replace(":", "_"),
                    memory_unit_id=uid,
                    label="Hub Shared Update",
                    attributes={"domain": "engineering", "status": "active"},
                    asserted_entity_type=hub_eid.split(":", 1)[0],
                    asserted_canonical_key=hub_eid.replace(":", "_"),
                ),
            ),
            edges=(
                ProjectedEdgeSource(
                    edge_id=_next_mut_id("wd3_edge"),
                    from_entity_id=hub_eid,
                    predicate="references",
                    to_entity_id=target_eid,
                    memory_unit_id=uid,
                    attributes={"confidence": 0.9, "source_kind": "explicit"},
                ),
            ),
        )
        res = adapter.upsert_authoritative_unit(snapshot=snap, owner_user_id=hub_owner)
        assert res.applied is True
        adapter.delete_authoritative_unit(tenant_id=hub_tid, memory_unit_id=uid, source_version=2)
        return res

    def _wd4_retire(i: int) -> Any:
        tmpl = upsert_templates[i % len(upsert_templates)]["snapshot"]
        tid = UUID(tmpl["tenant_id"])
        uid = _next_mut_id("wd4")
        e0 = tmpl["entities"][0]
        snap = ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=uid,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=e0["entity_id"],
                    entity_type=e0["entity_type"],
                    canonical_key=e0["canonical_key"],
                    memory_unit_id=uid,
                    label=f"{e0['label']} retire",
                    attributes={"status": "active"},
                    asserted_entity_type=e0["entity_type"],
                    asserted_canonical_key=e0["canonical_key"],
                ),
            ),
        )
        adapter.upsert_authoritative_unit(snapshot=snap, owner_user_id=owners[tid])
        r_ret = adapter.retire_authoritative_unit(
            tenant_id=tid, memory_unit_id=uid, source_version=2
        )
        assert r_ret.applied is True and r_ret.applied_version == 2
        r_stale = adapter.upsert_authoritative_unit(snapshot=snap, owner_user_id=owners[tid])
        assert r_stale.applied is False and r_stale.stale_rejected is True
        return r_ret

    def _wd5_tombstone_delete_and_verify(i: int) -> Any:
        tmpl = upsert_templates[i % len(upsert_templates)]["snapshot"]
        tid = UUID(tmpl["tenant_id"])
        uid = _next_mut_id("wd5")
        e0 = tmpl["entities"][0]
        snap = ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=uid,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id=e0["entity_id"],
                    entity_type=e0["entity_type"],
                    canonical_key=e0["canonical_key"],
                    memory_unit_id=uid,
                    label=f"{e0['label']} tombstone",
                    attributes={"status": "active"},
                    asserted_entity_type=e0["entity_type"],
                    asserted_canonical_key=e0["canonical_key"],
                ),
            ),
        )
        adapter.upsert_authoritative_unit(snapshot=snap, owner_user_id=owners[tid])
        r_del = adapter.delete_authoritative_unit(
            tenant_id=tid, memory_unit_id=uid, source_version=4
        )
        assert r_del.applied is True and r_del.applied_version == 4
        # Anti-resurrection check
        r_res = adapter.upsert_authoritative_unit(
            snapshot=ProjectedUnitSnapshot(
                tenant_id=tid,
                memory_unit_id=uid,
                source_version=9,
                deletion_state=DeletionState.ACTIVE.value,
                is_retired=False,
                entities=snap.entities,
            ),
            owner_user_id=owners[tid],
        )
        assert r_res.applied is False and r_res.tombstoned_rejected is True
        report = adapter.verify_authoritative_units_absent(
            tenant_id=tid,
            memory_unit_ids=(uid,),
            required_tombstone_versions={uid: 4},
        )
        ok, err = validate_projection_absence_report(
            report,
            expected_projection_name=adapter.backend_id,
            expected_generation_id=1,
            expected_tenant_id=tid,
            expected_unit_ids=(uid,),
            required_tombstone_versions={uid: 4},
            require_resurrection_fence=True,
        )
        assert ok is True, f"W-D5 absence verification failed: {err}"
        return report

    workloads["W-D1"] = WorkloadCallableSpec(
        workload_id="W-D1",
        category="D_mutation_and_projection_lifecycle",
        mode="mutation_lifecycle",
        scope="production_port",
        fn=_wd1_insert,
    )
    workloads["W-D2"] = WorkloadCallableSpec(
        workload_id="W-D2",
        category="D_mutation_and_projection_lifecycle",
        mode="mutation_lifecycle",
        scope="production_port",
        fn=_wd2_replace_and_stale,
    )
    workloads["W-D3"] = WorkloadCallableSpec(
        workload_id="W-D3",
        category="D_mutation_and_projection_lifecycle",
        mode="mutation_lifecycle",
        scope="production_port",
        fn=_wd3_shared_hub_update,
    )
    workloads["W-D4"] = WorkloadCallableSpec(
        workload_id="W-D4",
        category="D_mutation_and_projection_lifecycle",
        mode="mutation_lifecycle",
        scope="production_port",
        fn=_wd4_retire,
    )
    workloads["W-D5"] = WorkloadCallableSpec(
        workload_id="W-D5",
        category="D_mutation_and_projection_lifecycle",
        mode="mutation_lifecycle",
        scope="production_port",
        fn=_wd5_tombstone_delete_and_verify,
    )

    return workloads
