"""MOD-10: Minimal Phase 1 graph and retrieval ports and domain DTOs (ADR-011, ADR-013).

Defines strictly the 4 Phase 1 architectural seams:
1. ``AuthoritativeGraphFactStore`` — PostgreSQL-transactional authoritative graph-fact store.
2. ``KnowledgeGraphQueryPort`` — Query-only, backend-independent derived graph query port
   (zero fake no-op mutation methods; projection sync lifecycle is deferred to Phase 2).
3. ``RetrievalBranchPort`` — Single-path typed retrieval branch contract.
4. ``MemoryRetrievalPort`` — Read-only hybrid retrieval facade for tools and Brain consumers.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from orbi.modules.mod10_memory.models import (
    BranchResult,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    HybridRetrievalResult,
    MemoryAuthContext,
    QueryPlan,
    TemporalConstraint,
    VisibilityScope,
)

VALID_SEED_MATCH_BASES: frozenset[str] = frozenset(
    {"assertion_label", "structural_key", "explicit_subject_id"}
)

MAX_BOUNDED_GRAPH_HOPS: int = 5
ORBI_ASSERTION_META_KEY: str = "_orbi_meta"


@dataclass(frozen=True)
class RawEntityAssertion:
    """Raw, pre-authorization entity assertion record with optional per-assertion structural provenance."""

    entity_id: str
    memory_unit_id: UUID
    label: str
    attributes: dict[str, Any] = field(default_factory=dict)
    asserted_entity_type: str | None = None
    asserted_canonical_key: str | None = None
    unit_summary: str | None = None
    unit_content: str | None = None


@dataclass(frozen=True)
class RawEntityProfileRecord:
    """Raw, pre-authorization entity profile including completeness metadata for fail-closed legacy checks."""

    tenant_id: UUID
    entity_id: str
    entity_type: str
    canonical_key: str
    assertions: tuple[RawEntityAssertion, ...]
    total_assertion_count: int = 0
    assertions_complete: bool = False


@dataclass(frozen=True)
class RawEdgeSource:
    """Raw, pre-authorization edge provenance record bound to one ``memory_unit_id``."""

    edge_id: UUID
    memory_unit_id: UUID
    attributes: dict[str, Any] = field(default_factory=dict)
    valid_from: datetime | None = None
    valid_to: datetime | None = None


@dataclass(frozen=True)
class RawEdgeRecord:
    """Raw, pre-authorization directed edge with its independent per-source provenance records."""

    edge_id: UUID
    tenant_id: UUID
    from_entity_id: str
    predicate: str
    to_entity_id: str
    sources: tuple[RawEdgeSource, ...]


@dataclass(frozen=True)
class GraphSeedCandidate:
    """Raw, pre-authorization seed entity candidate with strictly match-specific provenance.

    - ``source_memory_unit_ids`` MUST contain ONLY the exact source records supporting
      ``match_basis``—never an indiscriminate union of every source on the entity.
    - When ``requires_all_sources_authorized`` is ``True`` (legacy structural-key fallback lacking
      per-assertion structural provenance), Phase B requires ALL listed assertions to be authorized
      and fails closed if any assertion is unauthorized or if the list is empty.
    """

    entity_id: str
    source_memory_unit_ids: tuple[UUID, ...]
    match_basis: str
    requires_all_sources_authorized: bool = False

    def __post_init__(self) -> None:
        if not self.entity_id or not self.entity_id.strip():
            raise ValueError("GraphSeedCandidate.entity_id must be non-empty")
        if self.match_basis not in VALID_SEED_MATCH_BASES:
            raise ValueError(
                f"GraphSeedCandidate.match_basis must be one of {sorted(VALID_SEED_MATCH_BASES)}, "
                f"got {self.match_basis!r}"
            )


@dataclass(frozen=True)
class GraphTraversalQuery:
    """Bounded, backend-independent specification for Phase A subgraph expansion."""

    seed_entity_ids: tuple[str, ...]
    max_hops: int = 2
    max_degree_per_node: int = 64
    max_edges: int = 256
    max_paths: int = 64

    def __post_init__(self) -> None:
        if self.max_hops < 1 or self.max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")
        if self.max_degree_per_node < 1:
            raise ValueError("max_degree_per_node must be >= 1")
        if self.max_edges < 1:
            raise ValueError("max_edges must be >= 1")
        if self.max_paths < 1:
            raise ValueError("max_paths must be >= 1")


@dataclass(frozen=True)
class RawGraphSubgraph:
    """Raw, pre-authorization subgraph returned by ``KnowledgeGraphQueryPort.traverse_subgraph``."""

    seed_entity_ids: tuple[str, ...]
    entities: tuple[RawEntityProfileRecord, ...]
    edges: tuple[RawEdgeRecord, ...]
    truncated: bool = False


@dataclass(frozen=True)
class GraphDependencySummary:
    """Non-plaintext graph dependency IDs captured prior to deletion scrubbing."""

    assertion_ids: tuple[UUID, ...]
    entity_ids: tuple[str, ...]
    edge_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class GraphPruneResult:
    """Counts of authoritative graph rows pruned during durable memory deletion."""

    deleted_assertions: int
    deleted_edge_sources: int
    deleted_orphan_edges: int
    deleted_orphan_entities: int


@dataclass(frozen=True)
class RetrievalBranchRequest:
    """Unified request envelope passed into ``RetrievalBranchPort.execute``."""

    query: str
    query_plan: QueryPlan
    auth_ctx: MemoryAuthContext
    top_k: int = 20
    max_hops: int = 2
    temporal_constraint: TemporalConstraint | None = None
    visibility_scope: VisibilityScope | None = None
    subject_entity_ids: tuple[str, ...] = ()
    now_utc: datetime | None = None


@runtime_checkable
class AuthoritativeGraphFactStore(Protocol):
    """PostgreSQL-transactional store for authoritative graph entities, assertions, and edges.

    Explicitly participates in caller PostgreSQL transactions (``conn``) on write/prune/verify
    methods so ``memory_units``, authoritative graph facts, outbox events, and audit logs commit
    or roll back atomically. Phase 2 rebuild helpers (e.g., ``load_unit_facts``) are deferred.
    """

    def write_unit_facts(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput],
        graph_edges: Sequence[GraphEdgeInput],
    ) -> None:
        """Persist authoritative entity assertions and directed edges inside caller transaction ``conn``."""

    def load_active_entity_profiles(
        self,
        *,
        tenant_id: UUID,
        entity_types: Sequence[str] | None = None,
    ) -> tuple[RawEntityProfileRecord, ...]:
        """Load active entity assertions and completeness metadata for ``EntityResolver``."""

    def list_entity_ids(
        self,
        *,
        tenant_id: UUID,
        entity_type: str | None = None,
    ) -> set[str]:
        """Return canonical ``entity_id`` values in ``tenant_id`` for collision-free ID allocation."""

    def collect_deletion_dependencies(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
    ) -> GraphDependencySummary:
        """Collect non-plaintext assertion, entity, and edge IDs linked to ``memory_unit_ids``."""

    def prune_unit_facts(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
        manifest_entity_ids: Sequence[str] = (),
        manifest_edge_ids: Sequence[UUID] = (),
    ) -> GraphPruneResult:
        """Prune assertions, edge sources, and orphaned edges/entities inside caller transaction ``conn``."""

    def verify_unit_facts_absent(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
    ) -> tuple[int, int]:
        """Return ``(remaining_assertions, remaining_edge_sources)`` for zero-retrievability verification."""


@runtime_checkable
class KnowledgeGraphQueryPort(Protocol):
    """Query-only, backend-independent derived graph query port (ADR-011, ADR-013).

    Deliberately exposes ZERO mutation/no-op methods, ZERO PostgreSQL connections, and makes
    ZERO authorization decisions. Every returned candidate retains match-specific or per-record
    ``source_memory_unit_ids`` for mandatory Phase B authorization via ``graph_authz``.
    """

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        """Discover raw seed entity candidates within ``tenant_id`` with match-specific provenance."""

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        """Expand a bounded raw subgraph within ``tenant_id`` without making authorization decisions."""


@runtime_checkable
class RetrievalBranchPort(Protocol):
    """Typed retrieval branch contract implemented by FTS, Vector, Graph, and Temporal branches."""

    branch_name: str

    def execute(self, request: RetrievalBranchRequest) -> BranchResult:
        """Execute this branch via its single authorized execution path and return ``BranchResult``."""


@runtime_checkable
class MemoryRetrievalPort(Protocol):
    """Stable read-only retrieval facade for memory tools, channel bindings, and Brain clients."""

    def retrieve(
        self,
        *,
        query: str,
        auth_ctx: MemoryAuthContext,
        limit: int | None = None,
        branch_top_k: int | None = None,
        max_hops: int = 2,
        subject_entity_ids: Sequence[str] = (),
        temporal_constraint: TemporalConstraint | None = None,
        visibility_scope: VisibilityScope | None = None,
        query_plan: QueryPlan | None = None,
        now_utc: datetime | None = None,
    ) -> HybridRetrievalResult:
        """Execute authorized hybrid memory retrieval for ``auth_ctx``."""
