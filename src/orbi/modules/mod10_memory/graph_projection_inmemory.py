"""MOD-10 M6.7 Stage 3: Non-production reference/conformance ``InMemoryDerivedGraphAdapter``.

STRICTLY NON-PRODUCTION:
- Intended solely for Stage 3 conformance verification, unit/integration testing, and
  fault-injection scenarios.
- ``PostgresKnowledgeGraphQueryAdapter`` remains the live production retrieval adapter.
- Implements BOTH ``DerivedGraphProjectionSyncPort`` (enforcing all 6 normative backend
  atomicity invariants under an internal ``RLock``) AND ``KnowledgeGraphQueryPort`` (scoped
  to one ``(projection_name, generation_id)`` via ``query_view``) so multi-hop Phase B
  authorization via ``authorize_and_reconstruct_graph`` can be verified end-to-end.
"""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from orbi.modules.mod10_memory.errors import (
    GraphProjectionAdapterConflictError,
    GraphProjectionAdapterUnavailableError,
)
from orbi.modules.mod10_memory.graph_pg import (
    _term_matches_structural_value,
    compute_canonical_projection_digest,
)
from orbi.modules.mod10_memory.ports import (
    GraphSeedCandidate,
    GraphTraversalQuery,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionAbsenceReport,
    ProjectionApplyResult,
    ProjectionDigest,
    ProjectionEmptyReport,
    ProjectionSealResult,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawGraphSubgraph,
)


@dataclass
class _EntityBucket:
    entity_id: str
    entity_type: str
    canonical_key: str
    assertions_by_unit: dict[UUID, ProjectedEntityAssertion] = field(default_factory=dict)


@dataclass
class _EdgeBucket:
    edge_id: UUID
    from_entity_id: str
    predicate: str
    to_entity_id: str
    sources_by_unit: dict[UUID, ProjectedEdgeSource] = field(default_factory=dict)


@dataclass
class _TenantGenerationState:
    entities: dict[str, _EntityBucket] = field(default_factory=dict)
    edges: dict[UUID, _EdgeBucket] = field(default_factory=dict)
    unit_versions: dict[UUID, int] = field(default_factory=dict)
    tombstones: dict[UUID, int] = field(default_factory=dict)


class InMemoryDerivedGraphAdapter:
    """Strictly non-production thread-safe reference adapter enforcing all 6 Stage 3 sync invariants."""

    is_production_adapter: bool = False

    def __init__(
        self,
        *,
        on_before_operation: Callable[[str, str, int], None] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._state: dict[tuple[str, int, UUID], _TenantGenerationState] = {}
        self._sealed_generations: set[tuple[str, int]] = set()
        self._healthy: bool = True
        self._on_before_operation = on_before_operation
        self._injected_failures: deque[tuple[str | None, Exception]] = deque()
        self._operation_counts: dict[str, int] = {}

    def set_healthy(self, healthy: bool) -> None:
        """Toggle simulated backend health for fault-injection tests."""
        with self._lock:
            self._healthy = bool(healthy)

    def inject_failure(self, exc: Exception, *, operation: str | None = None) -> None:
        """Queue a fault to be raised on the next matching adapter operation."""
        with self._lock:
            self._injected_failures.append((operation, exc))

    def operation_count(self, operation: str) -> int:
        """Return total invocation count for ``operation`` (for test assertions)."""
        with self._lock:
            return int(self._operation_counts.get(operation, 0))

    def _validate_scope(self, projection_name: str, generation_id: int) -> str:
        cleaned = projection_name.strip() if isinstance(projection_name, str) else ""
        if not cleaned:
            raise GraphProjectionAdapterConflictError(
                "projection_name must be non-empty",
                category="MALFORMED_EVENT_METADATA",
            )
        if not isinstance(generation_id, int) or isinstance(generation_id, bool) or generation_id < 1:
            raise GraphProjectionAdapterConflictError(
                "generation_id must be a positive integer",
                category="MISSING_GENERATION_ID",
            )
        return cleaned

    def _before_op(self, operation: str, projection_name: str, generation_id: int) -> None:
        if self._on_before_operation is not None:
            self._on_before_operation(operation, projection_name, generation_id)
        with self._lock:
            self._operation_counts[operation] = self._operation_counts.get(operation, 0) + 1
            if self._injected_failures:
                target_op, exc = self._injected_failures[0]
                if target_op is None or target_op == operation:
                    self._injected_failures.popleft()
                    raise exc
            if not self._healthy:
                raise GraphProjectionAdapterUnavailableError(
                    f"Simulated backend unavailable during {operation}",
                    category="ADAPTER_UNAVAILABLE",
                )

    def _get_or_create_state(
        self,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
    ) -> _TenantGenerationState:
        key = (projection_name, generation_id, tenant_id)
        bucket = self._state.get(key)
        if bucket is None:
            bucket = _TenantGenerationState()
            self._state[key] = bucket
        return bucket

    @staticmethod
    def _purge_unit_facts_locked(state: _TenantGenerationState, memory_unit_id: UUID) -> None:
        """Atomically remove all assertions & edge sources for ``memory_unit_id`` and prune orphans."""
        affected_edge_ids: list[UUID] = []
        affected_entity_ids: set[str] = set()

        for edge_id, ebucket in list(state.edges.items()):
            if memory_unit_id in ebucket.sources_by_unit:
                del ebucket.sources_by_unit[memory_unit_id]
                affected_edge_ids.append(edge_id)
                affected_entity_ids.add(ebucket.from_entity_id)
                affected_entity_ids.add(ebucket.to_entity_id)

        for eid, ent_bucket in list(state.entities.items()):
            if memory_unit_id in ent_bucket.assertions_by_unit:
                del ent_bucket.assertions_by_unit[memory_unit_id]
                affected_entity_ids.add(eid)

        # Remove edges that have zero surviving source units.
        for edge_id in affected_edge_ids:
            ebucket = state.edges.get(edge_id)
            if ebucket is not None and not ebucket.sources_by_unit:
                del state.edges[edge_id]

        # Remove entities that have zero surviving assertions AND zero incident surviving edges.
        if affected_entity_ids:
            incident_entities: set[str] = set()
            for ebucket in state.edges.values():
                incident_entities.add(ebucket.from_entity_id)
                incident_entities.add(ebucket.to_entity_id)
            for eid in affected_entity_ids:
                ent_bucket = state.entities.get(eid)
                if (
                    ent_bucket is not None
                    and not ent_bucket.assertions_by_unit
                    and eid not in incident_entities
                ):
                    del state.entities[eid]

    def upsert_unit_projection(
        self,
        *,
        projection_name: str,
        generation_id: int,
        snapshot: ProjectedUnitSnapshot,
        timeout_seconds: float | None = None,
    ) -> ProjectionApplyResult:
        """Atomically replace all facts for ``snapshot.memory_unit_id`` with version & tombstone fencing."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        self._before_op("upsert_unit_projection", pname, generation_id)

        if snapshot.deletion_state != "ACTIVE":
            raise GraphProjectionAdapterConflictError(
                "Cannot upsert non-ACTIVE unit into derived projection",
                category="ADAPTER_CONFLICT",
            )

        with self._lock:
            state = self._get_or_create_state(pname, generation_id, snapshot.tenant_id)
            uid = snapshot.memory_unit_id
            ver = int(snapshot.source_version)

            # Invariant 7: Permanent generation-level write seal (never resurrect into sealed gen).
            if (pname, generation_id) in self._sealed_generations:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=state.unit_versions.get(uid, 0),
                    stale_rejected=True,
                    tombstoned_rejected=False,
                    generation_sealed_rejected=True,
                )

            # Invariant 2: Permanent deletion tombstone fence (never resurrect deleted unit).
            tomb_ver = state.tombstones.get(uid)
            if tomb_ver is not None:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=tomb_ver,
                    stale_rejected=True,
                    tombstoned_rejected=True,
                )

            # Invariant 1: Monotonic source_version fence.
            last_ver = state.unit_versions.get(uid)
            if last_ver is not None and ver < last_ver:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=last_ver,
                    stale_rejected=True,
                    tombstoned_rejected=False,
                )

            # Retired unit snapshot removes active projected facts cleanly without resurrecting.
            if snapshot.is_retired:
                self._purge_unit_facts_locked(state, uid)
                state.unit_versions[uid] = ver
                return ProjectionApplyResult(
                    applied=True,
                    applied_version=ver,
                    assertion_count=0,
                    edge_source_count=0,
                )

            # Validate all assertions & edges belong strictly to snapshot.memory_unit_id.
            for ent in snapshot.entities:
                if ent.memory_unit_id != uid:
                    raise GraphProjectionAdapterConflictError(
                        "Assertion memory_unit_id does not match snapshot.memory_unit_id",
                        category="ADAPTER_CONFLICT",
                    )
            for edge in snapshot.edges:
                if edge.memory_unit_id != uid:
                    raise GraphProjectionAdapterConflictError(
                        "Edge memory_unit_id does not match snapshot.memory_unit_id",
                        category="ADAPTER_CONFLICT",
                    )

            # Invariant 3 & 4: Atomic full source-lineage replacement preserving other units' facts.
            self._purge_unit_facts_locked(state, uid)

            for ent in snapshot.entities:
                ebucket = state.entities.get(ent.entity_id)
                if ebucket is None:
                    ebucket = _EntityBucket(
                        entity_id=ent.entity_id,
                        entity_type=ent.entity_type,
                        canonical_key=ent.canonical_key,
                    )
                    state.entities[ent.entity_id] = ebucket
                ebucket.assertions_by_unit[uid] = ProjectedEntityAssertion(
                    entity_id=ent.entity_id,
                    entity_type=ent.entity_type,
                    canonical_key=ent.canonical_key,
                    memory_unit_id=uid,
                    label=ent.label,
                    attributes=dict(ent.attributes),
                    asserted_entity_type=ent.asserted_entity_type,
                    asserted_canonical_key=ent.asserted_canonical_key,
                )

            for edge in snapshot.edges:
                edge_bucket = state.edges.get(edge.edge_id)
                if edge_bucket is None:
                    edge_bucket = _EdgeBucket(
                        edge_id=edge.edge_id,
                        from_entity_id=edge.from_entity_id,
                        predicate=edge.predicate,
                        to_entity_id=edge.to_entity_id,
                    )
                    state.edges[edge.edge_id] = edge_bucket
                edge_bucket.sources_by_unit[uid] = ProjectedEdgeSource(
                    edge_id=edge.edge_id,
                    from_entity_id=edge.from_entity_id,
                    predicate=edge.predicate,
                    to_entity_id=edge.to_entity_id,
                    memory_unit_id=uid,
                    attributes=dict(edge.attributes),
                    valid_from=edge.valid_from,
                    valid_to=edge.valid_to,
                )

            state.unit_versions[uid] = ver
            return ProjectionApplyResult(
                applied=True,
                applied_version=ver,
                assertion_count=len(snapshot.entities),
                edge_source_count=len(snapshot.edges),
            )

    def retire_unit_projection(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
        memory_unit_id: UUID,
        source_version: int,
        timeout_seconds: float | None = None,
    ) -> ProjectionApplyResult:
        """Atomically retire one unit's active projected beliefs at ``source_version``."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        if source_version < 1:
            raise GraphProjectionAdapterConflictError(
                "source_version must be >= 1",
                category="MALFORMED_EVENT_METADATA",
            )
        self._before_op("retire_unit_projection", pname, generation_id)

        with self._lock:
            state = self._get_or_create_state(pname, generation_id, tenant_id)
            if (pname, generation_id) in self._sealed_generations:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=state.unit_versions.get(memory_unit_id, 0),
                    stale_rejected=True,
                    tombstoned_rejected=False,
                    generation_sealed_rejected=True,
                )
            tomb_ver = state.tombstones.get(memory_unit_id)
            if tomb_ver is not None:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=tomb_ver,
                    stale_rejected=True,
                    tombstoned_rejected=True,
                )

            last_ver = state.unit_versions.get(memory_unit_id)
            if last_ver is not None and source_version < last_ver:
                return ProjectionApplyResult(
                    applied=False,
                    applied_version=last_ver,
                    stale_rejected=True,
                    tombstoned_rejected=False,
                )

            self._purge_unit_facts_locked(state, memory_unit_id)
            state.unit_versions[memory_unit_id] = int(source_version)
            return ProjectionApplyResult(
                applied=True,
                applied_version=int(source_version),
                assertion_count=0,
                edge_source_count=0,
            )

    def delete_unit_sources(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
        memory_unit_id: UUID,
        source_version: int,
        timeout_seconds: float | None = None,
    ) -> ProjectionApplyResult:
        """Atomically purge all facts for ``memory_unit_id`` and install a permanent tombstone."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        if source_version < 1:
            raise GraphProjectionAdapterConflictError(
                "source_version must be >= 1",
                category="MALFORMED_EVENT_METADATA",
            )
        self._before_op("delete_unit_sources", pname, generation_id)

        with self._lock:
            state = self._get_or_create_state(pname, generation_id, tenant_id)
            self._purge_unit_facts_locked(state, memory_unit_id)
            prev_tomb = state.tombstones.get(memory_unit_id, 0)
            prev_ver = state.unit_versions.get(memory_unit_id, 0)
            new_ver = max(prev_tomb, prev_ver, int(source_version))
            state.tombstones[memory_unit_id] = new_ver
            state.unit_versions[memory_unit_id] = new_ver
            return ProjectionApplyResult(
                applied=True,
                applied_version=new_ver,
                assertion_count=0,
                edge_source_count=0,
            )

    def verify_unit_sources_absent(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
        required_tombstone_versions: Mapping[UUID, int] | None = None,
        timeout_seconds: float | None = None,
    ) -> ProjectionAbsenceReport:
        """Read-only, idempotent full-lineage absence + resurrection-fence verification."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        self._before_op("verify_unit_sources_absent", pname, generation_id)

        unique_ids = tuple(dict.fromkeys(memory_unit_ids))
        target_set = set(unique_ids)

        with self._lock:
            is_sealed = (pname, generation_id) in self._sealed_generations
            if not target_set:
                return ProjectionAbsenceReport(
                    projection_name=pname,
                    generation_id=generation_id,
                    tenant_id=tenant_id,
                    checked_memory_unit_ids=(),
                    absent=True,
                    generation_sealed=is_sealed,
                    fenced_against_resurrection=True,
                )

            state = self._state.get((pname, generation_id, tenant_id))
            rem_units: set[UUID] = set()
            rem_assertions = 0
            rem_edge_sources = 0
            verified_tombstones: list[tuple[UUID, int]] = []
            missing_tombstones: list[UUID] = []

            if state is not None:
                for ent_bucket in state.entities.values():
                    for uid in ent_bucket.assertions_by_unit:
                        if uid in target_set:
                            rem_assertions += 1
                            rem_units.add(uid)

                for edge_bucket in state.edges.values():
                    for uid in edge_bucket.sources_by_unit:
                        if uid in target_set:
                            rem_edge_sources += 1
                            rem_units.add(uid)

            for uid in sorted(target_set, key=str):
                tomb_ver = state.tombstones.get(uid) if state is not None else None
                if tomb_ver is not None:
                    verified_tombstones.append((uid, int(tomb_ver)))
                req_ver = (
                    required_tombstone_versions.get(uid)
                    if required_tombstone_versions is not None
                    else None
                )
                if not is_sealed:
                    if req_ver is None or req_ver < 1 or tomb_ver is None or int(tomb_ver) < int(req_ver):
                        missing_tombstones.append(uid)

            is_absent = rem_assertions == 0 and rem_edge_sources == 0
            is_fenced = is_absent and (is_sealed or len(missing_tombstones) == 0)
            return ProjectionAbsenceReport(
                projection_name=pname,
                generation_id=generation_id,
                tenant_id=tenant_id,
                checked_memory_unit_ids=unique_ids,
                absent=is_absent,
                remaining_unit_ids=tuple(sorted(rem_units, key=str)),
                remaining_assertion_count=rem_assertions,
                remaining_edge_source_count=rem_edge_sources,
                generation_sealed=is_sealed,
                verified_tombstone_versions=tuple(verified_tombstones),
                missing_tombstone_unit_ids=tuple(missing_tombstones),
                fenced_against_resurrection=is_fenced,
            )

    def seal_generation(
        self,
        *,
        projection_name: str,
        generation_id: int,
        timeout_seconds: float | None = None,
    ) -> ProjectionSealResult:
        """Idempotently and permanently seal ``(projection_name, generation_id)`` against upsert/retire."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        self._before_op("seal_generation", pname, generation_id)

        with self._lock:
            key = (pname, generation_id)
            already = key in self._sealed_generations
            self._sealed_generations.add(key)
            return ProjectionSealResult(
                projection_name=pname,
                generation_id=generation_id,
                sealed=True,
                already_sealed=already,
            )

    def verify_generation_empty(
        self,
        *,
        projection_name: str,
        generation_id: int,
        timeout_seconds: float | None = None,
    ) -> ProjectionEmptyReport:
        """Exhaustive cross-tenant emptiness verification for ``(projection_name, generation_id)``."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        self._before_op("verify_generation_empty", pname, generation_id)

        with self._lock:
            is_sealed = (pname, generation_id) in self._sealed_generations
            remaining_tenants: set[UUID] = set()
            remaining_units: set[tuple[UUID, UUID]] = set()
            remaining_assertions = 0
            remaining_edge_sources = 0
            remaining_entities = 0
            remaining_edges = 0

            for (sp, sg, stid), state in self._state.items():
                if sp != pname or sg != generation_id:
                    continue
                tenant_has_data = False
                if state.entities:
                    remaining_entities += len(state.entities)
                    tenant_has_data = True
                if state.edges:
                    remaining_edges += len(state.edges)
                    tenant_has_data = True
                for ent_bucket in state.entities.values():
                    for uid in ent_bucket.assertions_by_unit:
                        remaining_assertions += 1
                        remaining_units.add((stid, uid))
                        tenant_has_data = True
                for edge_bucket in state.edges.values():
                    for uid in edge_bucket.sources_by_unit:
                        remaining_edge_sources += 1
                        remaining_units.add((stid, uid))
                        tenant_has_data = True
                if tenant_has_data:
                    remaining_tenants.add(stid)

            is_empty = (
                len(remaining_tenants) == 0
                and len(remaining_units) == 0
                and remaining_assertions == 0
                and remaining_edge_sources == 0
                and remaining_entities == 0
                and remaining_edges == 0
            )
            return ProjectionEmptyReport(
                projection_name=pname,
                generation_id=generation_id,
                generation_sealed=is_sealed,
                empty=is_empty,
                remaining_tenant_count=len(remaining_tenants),
                remaining_unit_count=len(remaining_units),
                remaining_assertion_count=remaining_assertions,
                remaining_edge_source_count=remaining_edge_sources,
                remaining_entity_count=remaining_entities,
                remaining_edge_count=remaining_edges,
            )

    def compute_generation_digest(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID | None = None,
        timeout_seconds: float | None = None,
    ) -> ProjectionDigest:
        """Compute deterministic zero-plaintext digest for ``(projection_name, generation_id)``."""
        _ = timeout_seconds
        pname = self._validate_scope(projection_name, generation_id)
        self._before_op("compute_generation_digest", pname, generation_id)

        unit_versions: dict[tuple[UUID, UUID], int] = {}
        assertions: list[tuple[UUID, ProjectedEntityAssertion]] = []
        edge_sources: list[tuple[UUID, ProjectedEdgeSource]] = []

        with self._lock:
            for (sp, sg, stid), state in self._state.items():
                if sp != pname or sg != generation_id:
                    continue
                if tenant_id is not None and stid != tenant_id:
                    continue
                for uid, ver in state.unit_versions.items():
                    unit_versions[(stid, uid)] = ver
                for ent_bucket in state.entities.values():
                    for a in ent_bucket.assertions_by_unit.values():
                        assertions.append((stid, a))
                for edge_bucket in state.edges.values():
                    for es in edge_bucket.sources_by_unit.values():
                        edge_sources.append((stid, es))

        return compute_canonical_projection_digest(
            tenant_id=tenant_id,
            unit_versions=unit_versions,
            assertions=assertions,
            edge_sources=edge_sources,
        )

    def healthcheck(self, *, timeout_seconds: float | None = None) -> bool:
        """Return simulated backend health."""
        _ = timeout_seconds
        with self._lock:
            return self._healthy

    def query_view(
        self,
        *,
        projection_name: str,
        generation_id: int,
    ) -> _InMemoryGenerationQueryView:
        """Return a ``KnowledgeGraphQueryPort`` view scoped to ``(projection_name, generation_id)``."""
        pname = self._validate_scope(projection_name, generation_id)
        return _InMemoryGenerationQueryView(self, projection_name=pname, generation_id=generation_id)

    def _find_seed_entities(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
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

        clean_terms = [t.strip() for t in terms if isinstance(t, str) and t.strip()]
        if not clean_terms:
            return tuple(candidates[:limit])

        with self._lock:
            state = self._state.get((projection_name, generation_id, tenant_id))
            if state is None:
                return tuple(candidates[:limit])

            label_matches: dict[str, set[UUID]] = {}
            structural_matches: dict[str, set[UUID]] = {}
            structural_legacy: dict[str, bool] = {}

            for eid in sorted(state.entities):
                ent_bucket = state.entities[eid]
                for term in clean_terms:
                    t_low = term.lower()
                    for uid, a in ent_bucket.assertions_by_unit.items():
                        if t_low in a.label.lower():
                            label_matches.setdefault(eid, set()).add(uid)
                        if a.asserted_canonical_key is not None or a.asserted_entity_type is not None:
                            if _term_matches_structural_value(
                                term, a.asserted_canonical_key or ""
                            ) or _term_matches_structural_value(
                                term, a.asserted_entity_type or ""
                            ):
                                structural_matches.setdefault(eid, set()).add(uid)
                    if _term_matches_structural_value(
                        term, ent_bucket.canonical_key
                    ) or _term_matches_structural_value(term, ent_bucket.entity_type):
                        legacy_uids = [
                            uid
                            for uid, a in ent_bucket.assertions_by_unit.items()
                            if a.asserted_canonical_key is None and a.asserted_entity_type is None
                        ]
                        if legacy_uids:
                            structural_matches.setdefault(eid, set()).update(
                                ent_bucket.assertions_by_unit.keys()
                            )
                            structural_legacy[eid] = True

            for eid in sorted(label_matches):
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=eid,
                        source_memory_unit_ids=tuple(sorted(label_matches[eid], key=str)),
                        match_basis="assertion_label",
                        requires_all_sources_authorized=False,
                    )
                )
            for eid in sorted(structural_matches):
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=eid,
                        source_memory_unit_ids=tuple(sorted(structural_matches[eid], key=str)),
                        match_basis="structural_key",
                        requires_all_sources_authorized=bool(structural_legacy.get(eid, False)),
                    )
                )

        return tuple(candidates[:limit])

    def _traverse_subgraph(
        self,
        *,
        projection_name: str,
        generation_id: int,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        seeds = tuple(dict.fromkeys(s.strip() for s in query.seed_entity_ids if s and s.strip()))
        if not seeds:
            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        with self._lock:
            state = self._state.get((projection_name, generation_id, tenant_id))
            if state is None:
                return RawGraphSubgraph(
                    seed_entity_ids=seeds, entities=(), edges=(), truncated=False
                )

            visited_entities: set[str] = set(seeds)
            frontier: set[str] = set(seeds)
            collected_edges: dict[UUID, _EdgeBucket] = {}
            truncated = False

            for _hop in range(query.max_hops):
                if not frontier or len(collected_edges) >= query.max_edges:
                    break
                next_frontier: set[str] = set()
                for node_id in sorted(frontier):
                    incident = [
                        eb
                        for eb in state.edges.values()
                        if eb.from_entity_id == node_id or eb.to_entity_id == node_id
                    ]
                    incident.sort(key=lambda eb: (eb.from_entity_id, eb.predicate, eb.to_entity_id, str(eb.edge_id)))
                    if len(incident) > query.max_degree_per_node:
                        truncated = True
                        incident = incident[: query.max_degree_per_node]
                    for eb in incident:
                        if eb.edge_id not in collected_edges:
                            if len(collected_edges) >= query.max_edges:
                                truncated = True
                                break
                            collected_edges[eb.edge_id] = eb
                        other = eb.to_entity_id if eb.from_entity_id == node_id else eb.from_entity_id
                        if other not in visited_entities:
                            visited_entities.add(other)
                            next_frontier.add(other)
                frontier = next_frontier

            raw_entities: list[RawEntityProfileRecord] = []
            for eid in sorted(visited_entities):
                ent_bucket = state.entities.get(eid)
                if ent_bucket is None:
                    continue
                raw_assertions = tuple(
                    RawEntityAssertion(
                        entity_id=a.entity_id,
                        memory_unit_id=a.memory_unit_id,
                        label=a.label,
                        attributes=dict(a.attributes),
                        asserted_entity_type=a.asserted_entity_type,
                        asserted_canonical_key=a.asserted_canonical_key,
                    )
                    for a in sorted(
                        ent_bucket.assertions_by_unit.values(),
                        key=lambda x: str(x.memory_unit_id),
                    )
                )
                raw_entities.append(
                    RawEntityProfileRecord(
                        tenant_id=tenant_id,
                        entity_id=ent_bucket.entity_id,
                        entity_type=ent_bucket.entity_type,
                        canonical_key=ent_bucket.canonical_key,
                        assertions=raw_assertions,
                        total_assertion_count=len(raw_assertions),
                        assertions_complete=True,
                    )
                )

            raw_edges: list[RawEdgeRecord] = []
            for eb in sorted(
                collected_edges.values(),
                key=lambda x: (x.from_entity_id, x.predicate, x.to_entity_id, str(x.edge_id)),
            ):
                raw_sources = tuple(
                    RawEdgeSource(
                        edge_id=es.edge_id,
                        memory_unit_id=es.memory_unit_id,
                        attributes=dict(es.attributes),
                        valid_from=es.valid_from,
                        valid_to=es.valid_to,
                    )
                    for es in sorted(eb.sources_by_unit.values(), key=lambda x: str(x.memory_unit_id))
                )
                raw_edges.append(
                    RawEdgeRecord(
                        edge_id=eb.edge_id,
                        tenant_id=tenant_id,
                        from_entity_id=eb.from_entity_id,
                        predicate=eb.predicate,
                        to_entity_id=eb.to_entity_id,
                        sources=raw_sources,
                    )
                )

            return RawGraphSubgraph(
                seed_entity_ids=seeds,
                entities=tuple(raw_entities),
                edges=tuple(raw_edges),
                truncated=truncated,
            )


class _InMemoryGenerationQueryView:
    """Scoped ``KnowledgeGraphQueryPort`` view over one ``(projection_name, generation_id)``."""

    def __init__(
        self,
        adapter: InMemoryDerivedGraphAdapter,
        *,
        projection_name: str,
        generation_id: int,
    ) -> None:
        self._adapter = adapter
        self._projection_name = projection_name
        self._generation_id = generation_id

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        return self._adapter._find_seed_entities(
            projection_name=self._projection_name,
            generation_id=self._generation_id,
            tenant_id=tenant_id,
            terms=terms,
            explicit_entity_ids=explicit_entity_ids,
            limit=limit,
        )

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        return self._adapter._traverse_subgraph(
            projection_name=self._projection_name,
            generation_id=self._generation_id,
            tenant_id=tenant_id,
            query=query,
        )
