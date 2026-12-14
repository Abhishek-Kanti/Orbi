"""Orbi M6.8: Isolated graph backend evaluation & benchmarking suite.

Strictly non-production evaluation tooling isolated under ``benchmarks/graph_backends/``.
Reuses MOD-10 production ports, DTOs, ontology, and diagnostics without modifying ``src/orbi/``.
"""

from __future__ import annotations

from benchmarks.graph_backends.contracts import (
    BenchmarkExtendedQueryPort,
    BenchmarkGraphBackend,
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    ProductionProjectionBackend,
    PropertyFilteredEntityQuery,
    RawEntityPathResult,
    TraversalDirection,
    supports_benchmark_extended_queries,
    supports_production_ports,
)

__all__ = [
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
