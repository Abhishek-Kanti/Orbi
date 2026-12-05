"""MOD-10: Mandatory Phase B two-phase graph authorization & path reconstruction (ADR-013).

Enforces:
1. Match-specific seed provenance authorization (never unioning unrelated assertions or edges).
2. Structural metadata protection (Option 1A):
   - New assertions carry per-assertion ``asserted_entity_type`` / ``asserted_canonical_key``.
   - Legacy assertions lacking per-assertion structural provenance expose table-level
     ``entity_type`` / ``canonical_key`` ONLY when ALL assertions supporting that entity
     (established via complete unfiltered counts) are authorized; otherwise fail closed
     (redact to ``"unknown"`` / ``""`` and deny legacy structural-key seeding).
   - An authorized incident edge NEVER compensates for missing entity-assertion provenance.
3. Strictly distinct Stage B1 (edge-source authorization), Stage B2 (entity-assertion
   authorization), and Stage B3 (post-authz path reconstruction over authorized edges only,
   preventing any unauthorized intermediate node or edge from bridging authorized endpoints).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from uuid import UUID

from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.models import (
    GraphPathProjection,
    GraphTraversalResult,
    MemoryAuthContext,
    MemoryEdgeProjection,
    MemoryEntityProjection,
)
from orbi.modules.mod10_memory.ports import (
    MAX_BOUNDED_GRAPH_HOPS,
    ORBI_ASSERTION_META_KEY,
    GraphSeedCandidate,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawGraphSubgraph,
)

REDACTED_ENTITY_TYPE: str = "unknown"
REDACTED_CANONICAL_KEY: str = ""
NO_AUTHORIZED_GRAPH_RESULTS_REASON: str = "NO_AUTHORIZED_RESULTS"


def resolve_authorized_structural_metadata(
    profile: RawEntityProfileRecord,
    authorized_assertions: Sequence[RawEntityAssertion],
) -> tuple[str, str]:
    """Resolve ``(entity_type, canonical_key)`` strictly from authorized provenance (Option 1A).

    - Prefers per-assertion ``asserted_entity_type`` / ``asserted_canonical_key`` from authorized
      assertions (written via ``_orbi_meta``).
    - For legacy rows lacking per-assertion provenance, exposes ``profile.entity_type`` /
      ``profile.canonical_key`` ONLY when completeness is proven AND every assertion on the entity
      is authorized. Otherwise fails closed with ``("unknown", "")``.
    """
    if not authorized_assertions:
        return (REDACTED_ENTITY_TYPE, REDACTED_CANONICAL_KEY)

    resolved_type: str | None = None
    resolved_key: str | None = None
    for assertion in authorized_assertions:
        if resolved_type is None and assertion.asserted_entity_type:
            resolved_type = assertion.asserted_entity_type
        if resolved_key is None and assertion.asserted_canonical_key:
            resolved_key = assertion.asserted_canonical_key
        if resolved_type is not None and resolved_key is not None:
            return (resolved_type, resolved_key)

    # Legacy fallback check: MUST establish that ALL assertions supporting this entity are authorized.
    all_entity_assertions_authorized = (
        profile.assertions_complete
        and profile.total_assertion_count > 0
        and profile.total_assertion_count == len(profile.assertions)
        and len(authorized_assertions) == profile.total_assertion_count
    )
    if all_entity_assertions_authorized:
        return (
            resolved_type if resolved_type is not None else profile.entity_type,
            resolved_key if resolved_key is not None else profile.canonical_key,
        )

    return (
        resolved_type if resolved_type is not None else REDACTED_ENTITY_TYPE,
        resolved_key if resolved_key is not None else REDACTED_CANONICAL_KEY,
    )


def authorize_seed_candidates(
    *,
    auth_ctx: MemoryAuthContext,
    candidates: Sequence[GraphSeedCandidate],
    authz_gate: BranchAuthzFilter,
    active_belief_only: bool = True,
    limit: int = 25,
) -> tuple[tuple[str, ...], bool, str]:
    """Authorize raw Phase A seed candidates using strictly match-specific provenance.

    Returns ``(authorized_seed_entity_ids, failed_closed, reason)``.
    """
    if not candidates:
        return ((), False, "OK")

    explicit_seeds: list[str] = []
    gated_candidates: list[GraphSeedCandidate] = []
    all_source_ids: list[UUID] = []

    for cand in candidates:
        eid = cand.entity_id.strip()
        if not eid:
            continue
        if cand.match_basis == "explicit_subject_id":
            if eid not in explicit_seeds:
                explicit_seeds.append(eid)
            continue
        # Missing provenance on any non-explicit seed fails closed immediately.
        if not cand.source_memory_unit_ids:
            continue
        gated_candidates.append(cand)
        all_source_ids.extend(cand.source_memory_unit_ids)

    authorized_set: set[UUID] = set()
    if all_source_ids:
        gate = authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=all_source_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return ((), True, gate.reason)
        authorized_set = set(gate.authorized_ids)

    seeds: list[str] = list(explicit_seeds)
    for cand in gated_candidates:
        if cand.requires_all_sources_authorized:
            # Legacy structural fallback: EVERY assertion supporting the entity must be authorized.
            allowed = bool(cand.source_memory_unit_ids) and all(
                mid in authorized_set for mid in cand.source_memory_unit_ids
            )
        else:
            # Match-specific provenance: at least one exact matching source record is authorized.
            allowed = any(mid in authorized_set for mid in cand.source_memory_unit_ids)
        if allowed and cand.entity_id not in seeds:
            seeds.append(cand.entity_id)

    return (tuple(seeds[:limit]), False, "OK")


def authorize_and_reconstruct_graph(
    *,
    auth_ctx: MemoryAuthContext,
    subgraph: RawGraphSubgraph,
    authz_gate: BranchAuthzFilter,
    max_hops: int = 2,
    max_paths: int = 64,
    active_belief_only: bool = True,
) -> GraphTraversalResult:
    """Execute mandatory Phase B graph authorization in three strictly distinct stages (ADR-013).

    Stage B1: Independent edge-source authorization.
    Stage B2: Independent entity-assertion authorization (with Option 1A structural protection).
    Stage B3: Post-authorization path reconstruction exclusively over surviving authorized edges.
    """
    if max_hops < 1 or max_hops > MAX_BOUNDED_GRAPH_HOPS:
        raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")
    if max_paths < 1:
        raise ValueError("max_paths must be >= 1")

    seeds = tuple(dict.fromkeys(s.strip() for s in subgraph.seed_entity_ids if s and s.strip()))
    if not seeds:
        return GraphTraversalResult(entities=(), edges=(), paths=(), reason="EMPTY_SEEDS")

    # Enforce tenant boundary defense-in-depth on raw Phase A records before authz.
    tenant_edges = [e for e in subgraph.edges if e.tenant_id == auth_ctx.tenant_id]
    tenant_entities = [e for e in subgraph.entities if e.tenant_id == auth_ctx.tenant_id]

    all_source_ids: list[UUID] = []
    for edge in tenant_edges:
        for src in edge.sources:
            if src.memory_unit_id is not None:
                all_source_ids.append(src.memory_unit_id)
    for ent in tenant_entities:
        for assertion in ent.assertions:
            if assertion.memory_unit_id is not None:
                all_source_ids.append(assertion.memory_unit_id)

    if not all_source_ids:
        # Verify OpenFGA/tenant availability even when no rows exist so nonexistent explicit
        # subject IDs and existing-but-inaccessible entities behave identically during outages.
        if hasattr(authz_gate, "verify_actor_tenant_access"):
            _, tc_failed_closed, tc_reason = authz_gate.verify_actor_tenant_access(
                auth_ctx=auth_ctx,
            )
            if tc_failed_closed:
                return GraphTraversalResult(
                    entities=(),
                    edges=(),
                    paths=(),
                    failed_closed=True,
                    reason=tc_reason,
                )
        return GraphTraversalResult(
            entities=(),
            edges=(),
            paths=(),
            failed_closed=False,
            reason=NO_AUTHORIZED_GRAPH_RESULTS_REASON,
        )

    gate = authz_gate.filter_authorized_active_ids(
        auth_ctx=auth_ctx,
        candidate_ids=all_source_ids,
        active_belief_only=active_belief_only,
    )
    if gate.failed_closed:
        return GraphTraversalResult(
            entities=(),
            edges=(),
            paths=(),
            failed_closed=True,
            reason=gate.reason,
        )

    authorized_set = set(gate.authorized_ids)
    if not authorized_set:
        # When Gate A blocked all rows prior to OpenFGA (e.g., private_user of another member),
        # still verify OpenFGA availability so outage behavior matches nonexistent & custom_acl IDs.
        if gate.reason == "ALL_BLOCKED_BY_TOMBSTONE_GATE" and hasattr(
            authz_gate, "verify_actor_tenant_access"
        ):
            _, tc_failed_closed, tc_reason = authz_gate.verify_actor_tenant_access(
                auth_ctx=auth_ctx,
            )
            if tc_failed_closed:
                return GraphTraversalResult(
                    entities=(),
                    edges=(),
                    paths=(),
                    failed_closed=True,
                    reason=tc_reason,
                )
        return GraphTraversalResult(
            entities=(),
            edges=(),
            paths=(),
            failed_closed=False,
            reason=NO_AUTHORIZED_GRAPH_RESULTS_REASON,
        )

    # ------------------------------------------------------------------
    # Stage B1: Independent edge-source authorization
    # ------------------------------------------------------------------
    authorized_edges: dict[UUID, MemoryEdgeProjection] = {}
    for edge in tenant_edges:
        surviving_sources: list[tuple[UUID, dict[str, object]]] = []
        for src in edge.sources:
            if src.memory_unit_id in authorized_set:
                surviving_sources.append((src.memory_unit_id, dict(src.attributes)))
        if not surviving_sources:
            continue
        authorized_edges[edge.edge_id] = MemoryEdgeProjection(
            edge_id=edge.edge_id,
            tenant_id=edge.tenant_id,
            from_entity_id=edge.from_entity_id,
            predicate=edge.predicate,
            to_entity_id=edge.to_entity_id,
            attributes_by_source=tuple(surviving_sources),
            source_memory_unit_ids=tuple(
                dict.fromkeys(mid for mid, _ in surviving_sources)
            ),
        )

    # ------------------------------------------------------------------
    # Stage B2: Independent entity-assertion authorization
    #           (Authorized edges NEVER authorize private endpoint metadata)
    # ------------------------------------------------------------------
    authorized_entity_profiles: dict[str, MemoryEntityProjection] = {}
    for profile in tenant_entities:
        auth_assertions = tuple(
            a for a in profile.assertions if a.memory_unit_id in authorized_set
        )
        if not auth_assertions:
            # Fail closed: an authorized edge must NEVER compensate for missing entity assertions.
            continue
        resolved_type, resolved_key = resolve_authorized_structural_metadata(
            profile,
            auth_assertions,
        )
        labels = tuple(dict.fromkeys(a.label for a in auth_assertions if a.label))
        clean_attrs_list: list[tuple[UUID, dict[str, object]]] = []
        for a in auth_assertions:
            if not isinstance(a.attributes, Mapping) or not a.attributes:
                continue
            sanitized = {
                k: v for k, v in a.attributes.items() if k != ORBI_ASSERTION_META_KEY
            }
            if sanitized:
                clean_attrs_list.append((a.memory_unit_id, sanitized))
        attrs = tuple(clean_attrs_list)
        assertion_sources = tuple(dict.fromkeys(a.memory_unit_id for a in auth_assertions))
        authorized_entity_profiles[profile.entity_id] = MemoryEntityProjection(
            tenant_id=profile.tenant_id,
            entity_id=profile.entity_id,
            entity_type=resolved_type,
            canonical_key=resolved_key,
            labels=labels,
            attributes_by_source=attrs,
            source_memory_unit_ids=assertion_sources,
        )

    # ------------------------------------------------------------------
    # Stage B3: Post-authorization path reconstruction
    #           Exclusively over Stage B1 authorized_edges (zero unauthorized bridging)
    # ------------------------------------------------------------------
    adj: dict[str, list[tuple[str, MemoryEdgeProjection]]] = {}
    for proj in authorized_edges.values():
        adj.setdefault(proj.from_entity_id, []).append((proj.to_entity_id, proj))
        adj.setdefault(proj.to_entity_id, []).append((proj.from_entity_id, proj))

    # Deterministic adjacency ordering for reproducible path selection under max_paths cap.
    for neighbors in adj.values():
        neighbors.sort(key=lambda pair: (pair[0], pair[1].predicate, str(pair[1].edge_id)))

    paths: list[GraphPathProjection] = []
    reachable_entities: set[str] = set(seeds)
    reachable_edge_ids: set[UUID] = set()
    seen_path_keys: set[tuple[tuple[str, ...], tuple[UUID, ...]]] = set()

    def _dfs(
        curr: str,
        entity_seq: tuple[str, ...],
        edge_seq: tuple[MemoryEdgeProjection, ...],
        depth: int,
    ) -> None:
        if depth >= max_hops or len(paths) >= max_paths:
            return
        for nxt, edge_proj in adj.get(curr, ()):
            if len(paths) >= max_paths:
                return
            if nxt in entity_seq:
                continue
            new_entities = (*entity_seq, nxt)
            new_edges = (*edge_seq, edge_proj)
            path_key = (new_entities, tuple(e.edge_id for e in new_edges))
            if path_key not in seen_path_keys:
                seen_path_keys.add(path_key)
                path_sources = tuple(
                    dict.fromkeys(
                        mid for e in new_edges for mid in e.source_memory_unit_ids
                    )
                )
                paths.append(
                    GraphPathProjection(
                        entity_ids=new_entities,
                        edges=new_edges,
                        source_memory_unit_ids=path_sources,
                    )
                )
                reachable_entities.update(new_entities)
                reachable_edge_ids.update(e.edge_id for e in new_edges)
            _dfs(nxt, new_entities, new_edges, depth + 1)

    for seed in seeds:
        _dfs(seed, (seed,), (), 0)

    surviving_entities = tuple(
        authorized_entity_profiles[profile.entity_id]
        for profile in tenant_entities
        if profile.entity_id in reachable_entities
        and profile.entity_id in authorized_entity_profiles
    )
    surviving_edges = tuple(
        authorized_edges[eid] for eid in authorized_edges if eid in reachable_edge_ids
    )
    return GraphTraversalResult(
        entities=surviving_entities,
        edges=surviving_edges,
        paths=tuple(paths),
        failed_closed=False,
        reason="OK",
    )
