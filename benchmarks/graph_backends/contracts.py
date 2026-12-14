"""Benchmark-local protocols composing Orbi MOD-10 production ports and DTOs.

Design boundary (M6.8 §3 & §8):
- Reuses ``KnowledgeGraphQueryPort``, ``DerivedGraphProjectionSyncPort``, and all canonical
  snapshot/digest/absence/emptiness DTOs directly from ``orbi.modules.mod10_memory`` without
  copying, forking, or altering production signatures.
- Separates **production-port conformance** (``ProductionProjectionBackend``) from
  **benchmark-only extended queries** (``BenchmarkExtendedQueryPort``).
- Implementing benchmark extensions NEVER expands production-port guarantees and NEVER
  substitutes for passing production-port conformance.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from orbi.modules.mod10_memory.graph_pg import compute_canonical_projection_digest
from orbi.modules.mod10_memory.ports import (
    MAX_BOUNDED_GRAPH_HOPS,
    DerivedGraphProjectionSyncPort,
    GraphSeedCandidate,
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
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
from orbi.modules.mod10_memory.projection_diagnostics import (
    validate_projection_absence_report,
    validate_projection_empty_report,
)

__all__ = [
    # Re-exported production contracts & validators (unmodified)
    "DerivedGraphProjectionSyncPort",
    "GraphSeedCandidate",
    "GraphTraversalQuery",
    "KnowledgeGraphQueryPort",
    "MAX_BOUNDED_GRAPH_HOPS",
    "ProjectedEdgeSource",
    "ProjectedEntityAssertion",
    "ProjectedUnitSnapshot",
    "ProjectionAbsenceReport",
    "ProjectionApplyResult",
    "ProjectionDigest",
    "ProjectionEmptyReport",
    "ProjectionSealResult",
    "RawEdgeRecord",
    "RawEdgeSource",
    "RawEntityAssertion",
    "RawEntityProfileRecord",
    "RawGraphSubgraph",
    "compute_canonical_projection_digest",
    "validate_projection_absence_report",
    "validate_projection_empty_report",
    # Benchmark-only extended query DTOs & protocols
    "BenchmarkExtendedQueryPort",
    "BenchmarkGraphBackend",
    "EntityPathQuery",
    "ExtendedGraphTraversalQuery",
    "ProductionProjectionBackend",
    "PropertyFilteredEntityQuery",
    "RawEntityPathResult",
    "TraversalDirection",
    "supports_benchmark_extended_queries",
    "supports_production_ports",
]


class TraversalDirection(StrEnum):
    """Direction filter for benchmark-only extended graph traversal queries."""

    OUTBOUND = "outbound"
    INBOUND = "inbound"
    BOTH = "both"


@dataclass(frozen=True)
class PropertyFilteredEntityQuery:
    """Benchmark-only query for entity-type and structured-attribute filtered lookup (W-A3)."""

    entity_type: str | None = None
    attribute_filters: Mapping[str, Any] = field(default_factory=dict)
    limit: int = 25

    def __post_init__(self) -> None:
        if self.limit < 1:
            raise ValueError("PropertyFilteredEntityQuery.limit must be >= 1")


@dataclass(frozen=True)
class ExtendedGraphTraversalQuery:
    """Benchmark-only extended traversal query (W-B4, W-B5, W-C4).

    Does NOT alter or replace production ``GraphTraversalQuery``.
    """

    seed_entity_ids: tuple[str, ...]
    max_hops: int = 2
    max_degree_per_node: int = 64
    max_edges: int = 256
    max_paths: int = 64
    direction: TraversalDirection = TraversalDirection.BOTH
    allowed_predicates: tuple[str, ...] = ()
    allowed_entity_types: tuple[str, ...] = ()
    valid_at: datetime | None = None

    def __post_init__(self) -> None:
        if self.max_hops < 1 or self.max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")
        if self.max_degree_per_node < 1:
            raise ValueError("max_degree_per_node must be >= 1")
        if self.max_edges < 1:
            raise ValueError("max_edges must be >= 1")
        if self.max_paths < 1:
            raise ValueError("max_paths must be >= 1")
        if self.valid_at is not None and (
            self.valid_at.tzinfo is None or self.valid_at.utcoffset() is None
        ):
            raise ValueError("valid_at must be timezone-aware")


@dataclass(frozen=True)
class EntityPathQuery:
    """Benchmark-only bounded shortest/simple path query between two entities (W-C3)."""

    source_entity_id: str
    target_entity_id: str
    max_hops: int = 4
    max_paths: int = 32
    allowed_predicates: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.source_entity_id.strip() or not self.target_entity_id.strip():
            raise ValueError("source_entity_id and target_entity_id must be non-empty")
        if self.max_hops < 1 or self.max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")
        if self.max_paths < 1:
            raise ValueError("max_paths must be >= 1")


@dataclass(frozen=True)
class RawEntityPathResult:
    """Benchmark-only pre-authorization path result preserving full source provenance."""

    source_entity_id: str
    target_entity_id: str
    paths: tuple[tuple[RawEdgeRecord, ...], ...]
    entities: tuple[RawEntityProfileRecord, ...]
    truncated: bool = False


@runtime_checkable
class ProductionProjectionBackend(DerivedGraphProjectionSyncPort, Protocol):
    """Production-port conformance surface: ``DerivedGraphProjectionSyncPort`` + scoped ``KnowledgeGraphQueryPort``.

    ``InMemoryDerivedGraphAdapter`` satisfies this protocol natively.
    """

    def query_view(
        self,
        *,
        projection_name: str,
        generation_id: int,
    ) -> KnowledgeGraphQueryPort:
        """Return a production ``KnowledgeGraphQueryPort`` view scoped to ``(projection_name, generation_id)``."""


@runtime_checkable
class BenchmarkExtendedQueryPort(Protocol):
    """Benchmark-only extended query surface (NOT part of production MOD-10 ports).

    Backends may opt in to these methods for extended benchmark workloads (W-A3, W-B4, W-B5,
    W-C3, W-C4). Absence of these methods MUST be reported explicitly as unsupported rather
    than silently skipped or treated as a production-port pass/failure.
    """

    def find_entities_by_properties(
        self,
        *,
        tenant_id: UUID,
        query: PropertyFilteredEntityQuery,
    ) -> tuple[GraphSeedCandidate, ...]:
        """Find candidate entities matching entity_type and structured attribute filters."""

    def traverse_subgraph_extended(
        self,
        *,
        tenant_id: UUID,
        query: ExtendedGraphTraversalQuery,
    ) -> RawGraphSubgraph:
        """Execute directional, predicate-filtered, or bitemporal bounded subgraph expansion."""

    def find_paths_between_entities(
        self,
        *,
        tenant_id: UUID,
        query: EntityPathQuery,
    ) -> RawEntityPathResult:
        """Discover bounded simple/shortest paths between ``source_entity_id`` and ``target_entity_id``."""


@runtime_checkable
class BenchmarkGraphBackend(ProductionProjectionBackend, Protocol):
    """Top-level benchmark backend protocol composing production ports and optional benchmark extensions.

    Conforming to ``BenchmarkExtendedQueryPort`` is strictly optional and tracked independently
    from mandatory ``ProductionProjectionBackend`` conformance.
    """

    backend_id: str

    def extended_query_view(
        self,
        *,
        projection_name: str,
        generation_id: int,
    ) -> BenchmarkExtendedQueryPort | None:
        """Return a benchmark-only extended query view, or ``None`` if unsupported."""


def supports_production_ports(backend: object) -> bool:
    """Return ``True`` iff ``backend`` exposes the full production sync + query view surface."""
    return isinstance(backend, ProductionProjectionBackend)


def supports_benchmark_extended_queries(
    backend: object,
    *,
    projection_name: str = "bench_probe",
    generation_id: int = 1,
) -> bool:
    """Return ``True`` iff ``backend`` provides a valid ``BenchmarkExtendedQueryPort`` view."""
    if not hasattr(backend, "extended_query_view"):
        return False
    view_fn = getattr(backend, "extended_query_view")
    if not callable(view_fn):
        return False
    view = view_fn(projection_name=projection_name, generation_id=generation_id)
    return isinstance(view, BenchmarkExtendedQueryPort)
