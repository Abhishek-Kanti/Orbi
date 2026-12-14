"""Reusable M6.8 conformance harness for derived graph projection backends.

Uses real MOD-10 production DTOs, ports, and fail-closed validators without weakening or
mocking any invariant:
- ``DerivedGraphProjectionSyncPort`` & ``KnowledgeGraphQueryPort``
- ``compute_canonical_projection_digest``
- ``validate_projection_absence_report``
- ``validate_projection_empty_report``

Explicitly separates:
1. **Production-port conformance** (mandatory invariants 1–7 + query-view parity + canonical
   SHA-256 digest equality). Any single mandatory failure or unsupported mandatory operation
   causes ``overall_verdict = "FAIL"``.
2. **Benchmark-only extended-query conformance** (``BenchmarkExtendedQueryPort``). Backends
   that do not implement benchmark extensions (such as ``InMemoryDerivedGraphAdapter``) have
   those checks explicitly recorded as ``UNSUPPORTED`` and listed in ``unsupported_operations``
   rather than silently skipped or falsely marked ``PASS``.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.contracts import (
    BenchmarkExtendedQueryPort,
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    GraphTraversalQuery,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionDigest,
    PropertyFilteredEntityQuery,
    TraversalDirection,
    compute_canonical_projection_digest,
    validate_projection_absence_report,
    validate_projection_empty_report,
)
from orbi.modules.mod10_memory.errors import GraphProjectionAdapterConflictError
from orbi.modules.mod10_memory.models import DeletionState


class ConformanceScope(StrEnum):
    """Distinguishes mandatory production-port guarantees from benchmark-only extensions."""

    PRODUCTION_PORT = "production_port"
    BENCHMARK_EXTENDED = "benchmark_extended"


class ConformanceStatus(StrEnum):
    """Tri-state status preventing unsupported features from being silently passed."""

    PASS = "PASS"
    FAIL = "FAIL"
    UNSUPPORTED = "UNSUPPORTED"


@dataclass(frozen=True)
class ConformanceCheckResult:
    """Result of one named conformance invariant check."""

    name: str
    scope: ConformanceScope
    mandatory: bool
    status: ConformanceStatus
    failure_reason: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "details": dict(self.details),
            "failure_reason": self.failure_reason,
            "mandatory": self.mandatory,
            "name": self.name,
            "scope": self.scope.value,
            "status": self.status.value,
        }


@dataclass(frozen=True)
class ConformanceReport:
    """Structured conformance verdict emitted by ``run_conformance_suite``."""

    backend_id: str
    dataset_tier: str
    checks: tuple[ConformanceCheckResult, ...]
    unsupported_operations: tuple[str, ...]
    digest_info: dict[str, Any]
    production_port_verdict: str  # "PASS" | "FAIL"
    extended_query_verdict: str  # "PASS" | "FAIL" | "UNSUPPORTED"
    overall_verdict: str  # "PASS" | "FAIL"

    def to_dict(self) -> dict[str, Any]:
        return {
            "backend_id": self.backend_id,
            "checks": [c.to_dict() for c in self.checks],
            "dataset_tier": self.dataset_tier,
            "digest_info": dict(self.digest_info),
            "extended_query_verdict": self.extended_query_verdict,
            "overall_verdict": self.overall_verdict,
            "production_port_verdict": self.production_port_verdict,
            "unsupported_operations": list(self.unsupported_operations),
        }


def _parse_iso_optional(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def load_projected_snapshots_from_jsonl(
    snapshots_path: Path | str,
    *,
    max_units: int | None = None,
) -> Iterator[ProjectedUnitSnapshot]:
    """Stream canonical ``ProjectedUnitSnapshot`` DTOs directly from serialized ``snapshots.jsonl``."""
    count = 0
    with Path(snapshots_path).open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            row = json.loads(line)
            entities = tuple(
                ProjectedEntityAssertion(
                    entity_id=e["entity_id"],
                    entity_type=e["entity_type"],
                    canonical_key=e["canonical_key"],
                    memory_unit_id=UUID(e["memory_unit_id"]),
                    label=e.get("label", ""),
                    attributes=dict(e.get("attributes", {})),
                    asserted_entity_type=e.get("asserted_entity_type"),
                    asserted_canonical_key=e.get("asserted_canonical_key"),
                )
                for e in row.get("entities", [])
            )
            edges = tuple(
                ProjectedEdgeSource(
                    edge_id=UUID(ed["edge_id"]),
                    from_entity_id=ed["from_entity_id"],
                    predicate=ed["predicate"],
                    to_entity_id=ed["to_entity_id"],
                    memory_unit_id=UUID(ed["memory_unit_id"]),
                    attributes=dict(ed.get("attributes", {})),
                    valid_from=_parse_iso_optional(ed.get("valid_from")),
                    valid_to=_parse_iso_optional(ed.get("valid_to")),
                )
                for ed in row.get("edges", [])
            )
            yield ProjectedUnitSnapshot(
                tenant_id=UUID(row["tenant_id"]),
                memory_unit_id=UUID(row["memory_unit_id"]),
                source_version=int(row["source_version"]),
                deletion_state=str(row["deletion_state"]),
                is_retired=bool(row["is_retired"]),
                valid_from=_parse_iso_optional(row.get("valid_from")),
                valid_to=_parse_iso_optional(row.get("valid_to")),
                recorded_from=_parse_iso_optional(row.get("recorded_from")),
                recorded_to=_parse_iso_optional(row.get("recorded_to")),
                entities=entities,
                edges=edges,
            )
            count += 1
            if max_units is not None and count >= max_units:
                break


# Deterministic UUID fixtures for the standalone invariant suite (isolated namespace).
_T1 = UUID("0b1608ff-2026-5001-8000-000000000001")
_T2 = UUID("0b1608ff-2026-5002-8000-000000000002")
_U1 = UUID("0b1608ff-2026-5001-8000-000000000101")
_U2 = UUID("0b1608ff-2026-5001-8000-000000000102")
_U3 = UUID("0b1608ff-2026-5001-8000-000000000103")
_U4 = UUID("0b1608ff-2026-5001-8000-000000000104")
_U_T2 = UUID("0b1608ff-2026-5002-8000-000000000201")
_U_SEAL = UUID("0b1608ff-2026-5001-8000-000000000301")

_E_SHARED_EDGE = UUID("0b1608ff-2026-5001-8000-000000001001")
_E_U1_ONLY_EDGE = UUID("0b1608ff-2026-5001-8000-000000001002")
_E_U1_V2_EDGE = UUID("0b1608ff-2026-5001-8000-000000001003")
_E_T2_EDGE = UUID("0b1608ff-2026-5002-8000-000000002001")

_DT_2025_JAN = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
_DT_2025_JUN = datetime(2025, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
_DT_2025_DEC = datetime(2025, 12, 31, 0, 0, 0, tzinfo=timezone.utc)


def _mk_assertion(
    *,
    entity_id: str,
    entity_type: str,
    canonical_key: str,
    unit_id: UUID,
    label: str,
    attrs: dict[str, Any] | None = None,
) -> ProjectedEntityAssertion:
    return ProjectedEntityAssertion(
        entity_id=entity_id,
        entity_type=entity_type,
        canonical_key=canonical_key,
        memory_unit_id=unit_id,
        label=label,
        attributes=dict(attrs or {"domain": "engineering", "status": "active"}),
        asserted_entity_type=entity_type,
        asserted_canonical_key=canonical_key,
    )


def _mk_edge(
    *,
    edge_id: UUID,
    from_entity_id: str,
    predicate: str,
    to_entity_id: str,
    unit_id: UUID,
    valid_from: datetime | None = _DT_2025_JAN,
    valid_to: datetime | None = None,
    confidence: float = 0.9,
) -> ProjectedEdgeSource:
    return ProjectedEdgeSource(
        edge_id=edge_id,
        from_entity_id=from_entity_id,
        predicate=predicate,
        to_entity_id=to_entity_id,
        memory_unit_id=unit_id,
        attributes={"confidence": confidence, "source_kind": "explicit"},
        valid_from=valid_from,
        valid_to=valid_to,
    )


def _run_check(
    *,
    name: str,
    scope: ConformanceScope,
    mandatory: bool,
    fn: Callable[[], dict[str, Any] | None],
    backend: Any = None,
) -> ConformanceCheckResult:
    try:
        details = fn() or {}
        return ConformanceCheckResult(
            name=name,
            scope=scope,
            mandatory=mandatory,
            status=ConformanceStatus.PASS,
            failure_reason=None,
            details=details,
        )
    except NotImplementedError as exc:
        return ConformanceCheckResult(
            name=name,
            scope=scope,
            mandatory=mandatory,
            status=ConformanceStatus.UNSUPPORTED,
            failure_reason=f"Unsupported operation: {exc}",
        )
    except AttributeError as exc:
        if backend is not None and getattr(exc, "obj", None) is backend:
            return ConformanceCheckResult(
                name=name,
                scope=scope,
                mandatory=mandatory,
                status=ConformanceStatus.UNSUPPORTED,
                failure_reason=f"Missing required method/attribute on backend: {exc}",
            )
        return ConformanceCheckResult(
            name=name,
            scope=scope,
            mandatory=mandatory,
            status=ConformanceStatus.FAIL,
            failure_reason=f"AttributeError: {exc}",
        )
    except AssertionError as exc:
        return ConformanceCheckResult(
            name=name,
            scope=scope,
            mandatory=mandatory,
            status=ConformanceStatus.FAIL,
            failure_reason=str(exc) or "Assertion failed",
        )
    except Exception as exc:
        return ConformanceCheckResult(
            name=name,
            scope=scope,
            mandatory=mandatory,
            status=ConformanceStatus.FAIL,
            failure_reason=f"{type(exc).__name__}: {exc}",
        )


def _get_extended_view(
    backend: Any,
    *,
    projection_name: str,
    generation_id: int,
) -> BenchmarkExtendedQueryPort | None:
    fn = getattr(backend, "extended_query_view", None)
    if not callable(fn):
        return None
    view = fn(projection_name=projection_name, generation_id=generation_id)
    if isinstance(view, BenchmarkExtendedQueryPort):
        return view
    return None


def run_conformance_suite(
    backend: Any,
    *,
    backend_id: str | None = None,
    dataset_tier: str = "S10K",
    dataset_dir: Path | str | None = None,
    dataset_replay_limit: int | None = None,
    projection_name: str = "m6_8_conformance",
    generation_id: int = 1,
) -> ConformanceReport:
    """Execute the full M6.8 production-port and extended-query conformance suite.

    Args:
        backend: Adapter implementing ``DerivedGraphProjectionSyncPort`` and ``query_view``
            (e.g. ``InMemoryDerivedGraphAdapter`` or future PG/Neo4j/AGE adapters).
        backend_id: Logical identifier recorded in the report.
        dataset_tier: Tier label recorded in the report (e.g. ``"S10K"``).
        dataset_dir: Optional published dataset directory; when supplied, replays serialized
            snapshots from disk and verifies canonical SHA-256 digest parity.
        dataset_replay_limit: Optional cap on replayed units for fast smoke runs (``None`` replays all).
        projection_name: Projection namespace used for isolated invariant testing.
        generation_id: Base generation ID (the harness also uses ``generation_id + 1`` for
            isolation checks, ``generation_id + 2`` for seal/empty checks, and ``generation_id + 3``
            for dataset replay).
    """
    resolved_backend_id = backend_id or getattr(backend, "backend_id", None) or type(backend).__name__
    checks: list[ConformanceCheckResult] = []
    digest_info: dict[str, Any] = {}

    gen_main = generation_id
    gen_iso = generation_id + 1
    gen_seal = generation_id + 2
    gen_replay = generation_id + 3

    # Shared canonical fixtures mutated across checks 1..10 on (projection_name, gen_main).
    u1_v1_snapshot = ProjectedUnitSnapshot(
        tenant_id=_T1,
        memory_unit_id=_U1,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(
            _mk_assertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="person_alice",
                unit_id=_U1,
                label="Alice Alpha",
            ),
            _mk_assertion(
                entity_id="project:apollo",
                entity_type="project",
                canonical_key="project_apollo",
                unit_id=_U1,
                label="Project Apollo",
            ),
            _mk_assertion(
                entity_id="artifact:spec_v1",
                entity_type="artifact",
                canonical_key="artifact_spec_v1",
                unit_id=_U1,
                label="Spec V1",
            ),
        ),
        edges=(
            _mk_edge(
                edge_id=_E_SHARED_EDGE,
                from_entity_id="person:alice",
                predicate="assigned_to",
                to_entity_id="project:apollo",
                unit_id=_U1,
                valid_from=_DT_2025_JAN,
                valid_to=_DT_2025_DEC,
            ),
            _mk_edge(
                edge_id=_E_U1_ONLY_EDGE,
                from_entity_id="project:apollo",
                predicate="references",
                to_entity_id="artifact:spec_v1",
                unit_id=_U1,
            ),
        ),
    )

    u1_v2_snapshot = ProjectedUnitSnapshot(
        tenant_id=_T1,
        memory_unit_id=_U1,
        source_version=2,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(
            _mk_assertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="person_alice",
                unit_id=_U1,
                label="Alice Alpha Updated",
            ),
            _mk_assertion(
                entity_id="project:apollo",
                entity_type="project",
                canonical_key="project_apollo",
                unit_id=_U1,
                label="Project Apollo",
            ),
            _mk_assertion(
                entity_id="artifact:spec_v2",
                entity_type="artifact",
                canonical_key="artifact_spec_v2",
                unit_id=_U1,
                label="Spec V2",
            ),
        ),
        edges=(
            _mk_edge(
                edge_id=_E_SHARED_EDGE,
                from_entity_id="person:alice",
                predicate="assigned_to",
                to_entity_id="project:apollo",
                unit_id=_U1,
                valid_from=_DT_2025_JAN,
                valid_to=_DT_2025_DEC,
            ),
            _mk_edge(
                edge_id=_E_U1_V2_EDGE,
                from_entity_id="project:apollo",
                predicate="references",
                to_entity_id="artifact:spec_v2",
                unit_id=_U1,
            ),
        ),
    )

    u2_v1_snapshot = ProjectedUnitSnapshot(
        tenant_id=_T1,
        memory_unit_id=_U2,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(
            _mk_assertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="person_alice",
                unit_id=_U2,
                label="Alice CoSource",
            ),
            _mk_assertion(
                entity_id="project:apollo",
                entity_type="project",
                canonical_key="project_apollo",
                unit_id=_U2,
                label="Project Apollo CoSource",
            ),
        ),
        edges=(
            _mk_edge(
                edge_id=_E_SHARED_EDGE,
                from_entity_id="person:alice",
                predicate="assigned_to",
                to_entity_id="project:apollo",
                unit_id=_U2,
                valid_from=_DT_2025_JUN,
                valid_to=None,
                confidence=0.95,
            ),
        ),
    )

    u3_retire_snapshot = ProjectedUnitSnapshot(
        tenant_id=_T1,
        memory_unit_id=_U3,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(
            _mk_assertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="person_alice",
                unit_id=_U3,
                label="Alice RetireTarget",
            ),
            _mk_assertion(
                entity_id="topic:retire_only",
                entity_type="topic",
                canonical_key="topic_retire_only",
                unit_id=_U3,
                label="Retire Only Topic",
            ),
        ),
        edges=(),
    )

    # 1. Unit projection insertion
    def _chk_insert() -> dict[str, Any]:
        assert backend.healthcheck() is True, "healthcheck() did not return True"
        res = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u1_v1_snapshot,
        )
        assert res.applied is True, f"expected applied=True, got {res}"
        assert res.applied_version == 1, f"expected applied_version=1, got {res.applied_version}"
        assert res.assertion_count == 3, f"expected assertion_count=3, got {res.assertion_count}"
        assert res.edge_source_count == 2, f"expected edge_source_count=2, got {res.edge_source_count}"

        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        seeds = qview.find_seed_entities(tenant_id=_T1, terms=["Apollo"], limit=10)
        seed_ids = {s.entity_id for s in seeds}
        assert "project:apollo" in seed_ids, f"inserted seed missing from find_seed_entities: {seed_ids}"
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=2),
        )
        ent_ids = {e.entity_id for e in sub.entities}
        assert {"person:alice", "project:apollo", "artifact:spec_v1"} <= ent_ids, (
            f"traverse_subgraph missing inserted entities: {ent_ids}"
        )
        return {"applied_version": res.applied_version, "entities_found": len(ent_ids)}

    checks.append(
        _run_check(
            name="unit_projection_insertion",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_insert,
        )
    )

    # 2. Unit replacement and monotonic source_version behavior
    def _chk_replace() -> dict[str, Any]:
        res = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u1_v2_snapshot,
        )
        assert res.applied is True, f"v2 replacement failed: {res}"
        assert res.applied_version == 2, f"expected version 2, got {res.applied_version}"

        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=2),
        )
        ent_ids = {e.entity_id for e in sub.entities}
        assert "artifact:spec_v2" in ent_ids, "v2 entity missing after replacement"
        assert "artifact:spec_v1" not in ent_ids, "orphaned v1 entity survived replacement"
        edge_ids = {e.edge_id for e in sub.edges}
        assert _E_U1_V2_EDGE in edge_ids, "v2 edge missing after replacement"
        assert _E_U1_ONLY_EDGE not in edge_ids, "orphaned v1 edge survived replacement"
        return {"applied_version": res.applied_version}

    checks.append(
        _run_check(
            name="unit_replacement_and_monotonic_version",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_replace,
        )
    )

    # 3. Stale write rejection
    def _chk_stale() -> dict[str, Any]:
        before_digest = backend.compute_generation_digest(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
        )
        res_upsert = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u1_v1_snapshot,
        )
        assert res_upsert.applied is False, f"stale v1 upsert was applied: {res_upsert}"
        assert res_upsert.stale_rejected is True, f"stale_rejected not set: {res_upsert}"
        assert res_upsert.tombstoned_rejected is False, f"unexpected tombstoned_rejected: {res_upsert}"
        assert res_upsert.applied_version == 2, f"expected applied_version=2, got {res_upsert.applied_version}"

        res_retire = backend.retire_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_id=_U1,
            source_version=1,
        )
        assert res_retire.applied is False and res_retire.stale_rejected is True, (
            f"stale v1 retire was not rejected: {res_retire}"
        )

        after_digest = backend.compute_generation_digest(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
        )
        assert before_digest == after_digest, "stale writes mutated projection digest"
        return {"rejected_version": 1, "preserved_version": 2}

    checks.append(
        _run_check(
            name="stale_write_rejection",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_stale,
        )
    )

    # 4. Shared entity preservation across multiple units
    def _chk_shared_entity() -> dict[str, Any]:
        res = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u2_v1_snapshot,
        )
        assert res.applied is True, f"u2 upsert failed: {res}"
        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=1),
        )
        alice = next((e for e in sub.entities if e.entity_id == "person:alice"), None)
        assert alice is not None, "shared entity person:alice missing"
        assert {a.memory_unit_id for a in alice.assertions} == {_U1, _U2}, (
            f"shared entity assertions mismatch: {[a.memory_unit_id for a in alice.assertions]}"
        )
        return {"shared_assertion_units": 2}

    checks.append(
        _run_check(
            name="shared_entity_preservation",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_shared_entity,
        )
    )

    # 5. Shared edge provenance preservation
    def _chk_shared_edge() -> dict[str, Any]:
        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=1),
        )
        shared = next((e for e in sub.edges if e.edge_id == _E_SHARED_EDGE), None)
        assert shared is not None, "shared edge missing"
        source_uids = {s.memory_unit_id for s in shared.sources}
        assert source_uids == {_U1, _U2}, f"expected both U1 and U2 sources on shared edge, got {source_uids}"
        return {"shared_edge_sources": len(shared.sources)}

    checks.append(
        _run_check(
            name="shared_edge_provenance_preservation",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_shared_edge,
        )
    )

    # 6. Unit retirement
    def _chk_retire() -> dict[str, Any]:
        ins = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u3_retire_snapshot,
        )
        assert ins.applied is True, f"u3 insert failed: {ins}"

        ret = backend.retire_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_id=_U3,
            source_version=2,
        )
        assert ret.applied is True and ret.applied_version == 2, f"u3 retire failed: {ret}"

        # Stale v1 upsert of retired unit must be rejected.
        stale = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            snapshot=u3_retire_snapshot,
        )
        assert stale.applied is False and stale.stale_rejected is True, (
            f"stale upsert after retirement was not rejected: {stale}"
        )

        # U3-only entity pruned, shared entity person:alice still holds U1 and U2.
        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        seeds_ret = qview.find_seed_entities(tenant_id=_T1, terms=["Retire Only"], limit=10)
        assert not seeds_ret, f"retired unit's exclusive entity still discoverable: {seeds_ret}"
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=1),
        )
        alice = next((e for e in sub.entities if e.entity_id == "person:alice"), None)
        assert alice is not None and {a.memory_unit_id for a in alice.assertions} == {_U1, _U2}, (
            "retiring U3 damaged U1/U2 assertions on shared entity"
        )
        return {"retired_unit_version": ret.applied_version}

    checks.append(
        _run_check(
            name="unit_retirement",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_retire,
        )
    )

    # 7. Partial source deletion (delete U1, preserve U2 on shared entity & shared edge)
    def _chk_partial_delete() -> dict[str, Any]:
        res = backend.delete_unit_sources(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_id=_U1,
            source_version=4,
        )
        assert res.applied is True and res.applied_version == 4, f"delete U1 failed: {res}"

        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=2),
        )
        ent_ids = {e.entity_id for e in sub.entities}
        assert "artifact:spec_v2" not in ent_ids, "U1-only entity survived delete_unit_sources"
        assert {"person:alice", "project:apollo"} <= ent_ids, "shared entities were erroneously deleted"
        alice = next(e for e in sub.entities if e.entity_id == "person:alice")
        assert {a.memory_unit_id for a in alice.assertions} == {_U2}, (
            f"expected only U2 assertion on person:alice, got {[a.memory_unit_id for a in alice.assertions]}"
        )
        shared_edge = next((e for e in sub.edges if e.edge_id == _E_SHARED_EDGE), None)
        assert shared_edge is not None, "shared edge erroneously deleted while U2 still active"
        assert {s.memory_unit_id for s in shared_edge.sources} == {_U2}, (
            f"expected only U2 source on shared edge, got {[s.memory_unit_id for s in shared_edge.sources]}"
        )
        assert all(e.edge_id != _E_U1_V2_EDGE for e in sub.edges), "U1-only edge survived deletion"
        return {"deleted_unit": str(_U1), "surviving_unit": str(_U2)}

    checks.append(
        _run_check(
            name="partial_source_deletion",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_partial_delete,
        )
    )

    # 8. Tombstone anti-resurrection behavior (U1 deleted at v_del=4)
    def _chk_anti_resurrection() -> dict[str, Any]:
        for attempt_ver in (3, 4, 99):
            res_u = backend.upsert_unit_projection(
                projection_name=projection_name,
                generation_id=gen_main,
                snapshot=ProjectedUnitSnapshot(
                    tenant_id=_T1,
                    memory_unit_id=_U1,
                    source_version=attempt_ver,
                    deletion_state=DeletionState.ACTIVE.value,
                    is_retired=False,
                    entities=u1_v2_snapshot.entities,
                    edges=u1_v2_snapshot.edges,
                ),
            )
            assert res_u.applied is False, f"tombstoned unit resurrected at v={attempt_ver}: {res_u}"
            assert res_u.tombstoned_rejected is True, (
                f"expected tombstoned_rejected=True at v={attempt_ver}: {res_u}"
            )
        res_r = backend.retire_unit_projection(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_id=_U1,
            source_version=99,
        )
        assert res_r.applied is False and res_r.tombstoned_rejected is True, (
            f"retire on tombstoned unit was not tombstone-rejected: {res_r}"
        )
        # Non-ACTIVE snapshot rejected with conflict error
        non_active_rejected = False
        try:
            backend.upsert_unit_projection(
                projection_name=projection_name,
                generation_id=gen_main,
                snapshot=ProjectedUnitSnapshot(
                    tenant_id=_T1,
                    memory_unit_id=_U4,
                    source_version=1,
                    deletion_state=DeletionState.COMPLETED.value,
                    is_retired=False,
                ),
            )
        except GraphProjectionAdapterConflictError:
            non_active_rejected = True
        assert non_active_rejected, "non-ACTIVE snapshot upsert did not raise GraphProjectionAdapterConflictError"
        return {"blocked_versions": [3, 4, 99]}

    checks.append(
        _run_check(
            name="tombstone_anti_resurrection",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_anti_resurrection,
        )
    )

    # 9. Full source deletion (delete remaining co-source U2 -> orphaned edge & entities purged)
    def _chk_full_delete() -> dict[str, Any]:
        res = backend.delete_unit_sources(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_id=_U2,
            source_version=5,
        )
        assert res.applied is True and res.applied_version == 5, f"delete U2 failed: {res}"

        qview = backend.query_view(projection_name=projection_name, generation_id=gen_main)
        sub = qview.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice", "project:apollo"), max_hops=2),
        )
        assert len(sub.entities) == 0, f"orphaned entities survived full source deletion: {sub.entities}"
        assert len(sub.edges) == 0, f"orphaned edges survived full source deletion: {sub.edges}"
        return {"deleted_units": [str(_U1), str(_U2)]}

    checks.append(
        _run_check(
            name="full_source_deletion",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_full_delete,
        )
    )

    # 10. Strict absence report validation (using real production validate_projection_absence_report)
    def _chk_absence_report() -> dict[str, Any]:
        req_versions = {_U1: 4, _U2: 5}
        report = backend.verify_unit_sources_absent(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_ids=(_U1, _U2),
            required_tombstone_versions=req_versions,
        )
        ok, err = validate_projection_absence_report(
            report,
            expected_projection_name=projection_name,
            expected_generation_id=gen_main,
            expected_tenant_id=_T1,
            expected_unit_ids=(_U1, _U2),
            required_tombstone_versions=req_versions,
            require_resurrection_fence=True,
        )
        assert ok is True, f"validate_projection_absence_report rejected valid report: {err}"

        # Negative fail-closed check: requiring a higher tombstone version than installed must fail!
        bad_req = {_U1: 4, _U2: 999}
        report_insufficient = backend.verify_unit_sources_absent(
            projection_name=projection_name,
            generation_id=gen_main,
            tenant_id=_T1,
            memory_unit_ids=(_U1, _U2),
            required_tombstone_versions=bad_req,
        )
        ok_bad, _ = validate_projection_absence_report(
            report_insufficient,
            expected_projection_name=projection_name,
            expected_generation_id=gen_main,
            expected_tenant_id=_T1,
            expected_unit_ids=(_U1, _U2),
            required_tombstone_versions=bad_req,
            require_resurrection_fence=True,
        )
        assert ok_bad is False, "validator failed to reject insufficient tombstone version"
        # Negative fail-closed check 2: still-active unit in gen_main (none left) -> test against
        # a fresh active unit _U4 inserted temporarily into gen_iso (or verify after isolation check).
        return {"verified_units": 2, "fenced": report.fenced_against_resurrection}

    checks.append(
        _run_check(
            name="strict_absence_report_validation",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_absence_report,
        )
    )

    # 11. Strict (projection_name, generation_id, tenant_id) isolation
    def _chk_isolation() -> dict[str, Any]:
        t2_snap = ProjectedUnitSnapshot(
            tenant_id=_T2,
            memory_unit_id=_U_T2,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                _mk_assertion(
                    entity_id="person:bob",
                    entity_type="person",
                    canonical_key="person_bob",
                    unit_id=_U_T2,
                    label="Bob TenantTwo",
                ),
                _mk_assertion(
                    entity_id="project:beacon",
                    entity_type="project",
                    canonical_key="project_beacon",
                    unit_id=_U_T2,
                    label="Project Beacon",
                ),
            ),
            edges=(
                _mk_edge(
                    edge_id=_E_T2_EDGE,
                    from_entity_id="person:bob",
                    predicate="owns",
                    to_entity_id="project:beacon",
                    unit_id=_U_T2,
                ),
            ),
        )
        # Insert into (projection_name, gen_iso, T1) and (projection_name, gen_iso, T2)
        r1 = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_iso,
            snapshot=u2_v1_snapshot,
        )
        r2 = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_iso,
            snapshot=t2_snap,
        )
        assert r1.applied and r2.applied

        q_iso = backend.query_view(projection_name=projection_name, generation_id=gen_iso)
        # T1 must not see T2's entities, and T2 must not see T1's entities.
        t1_seeds = q_iso.find_seed_entities(tenant_id=_T1, terms=["Beacon", "Bob"], limit=10)
        t2_seeds = q_iso.find_seed_entities(tenant_id=_T2, terms=["Apollo", "Alice"], limit=10)
        assert not t1_seeds, f"cross-tenant leak T2 -> T1: {t1_seeds}"
        assert not t2_seeds, f"cross-tenant leak T1 -> T2: {t2_seeds}"

        # Deleting U2 in gen_main must NOT have affected gen_iso (gen_iso still has U2!).
        sub_t1_iso = q_iso.traverse_subgraph(
            tenant_id=_T1,
            query=GraphTraversalQuery(seed_entity_ids=("person:alice",), max_hops=1),
        )
        assert {e.entity_id for e in sub_t1_iso.entities} == {"person:alice", "project:apollo"}, (
            "generation isolation violated between gen_main and gen_iso"
        )
        # Fail-closed absence check on still-active unit _U2 in gen_iso MUST report absent=False.
        active_absence = backend.verify_unit_sources_absent(
            projection_name=projection_name,
            generation_id=gen_iso,
            tenant_id=_T1,
            memory_unit_ids=(_U2,),
            required_tombstone_versions={_U2: 1},
        )
        ok_active, _ = validate_projection_absence_report(
            active_absence,
            expected_projection_name=projection_name,
            expected_generation_id=gen_iso,
            expected_tenant_id=_T1,
            expected_unit_ids=(_U2,),
            required_tombstone_versions={_U2: 1},
            require_resurrection_fence=True,
        )
        assert active_absence.absent is False and ok_active is False, (
            f"verify_unit_sources_absent failed to detect active facts in gen_iso: {active_absence}"
        )
        return {"isolated_generations": [gen_main, gen_iso], "isolated_tenants": 2}

    checks.append(
        _run_check(
            name="tenant_and_generation_isolation",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_isolation,
        )
    )

    # 12. Generation sealing and empty-generation verification
    def _chk_seal_and_empty() -> dict[str, Any]:
        seal_snap = ProjectedUnitSnapshot(
            tenant_id=_T1,
            memory_unit_id=_U_SEAL,
            source_version=1,
            deletion_state=DeletionState.ACTIVE.value,
            is_retired=False,
            entities=(
                _mk_assertion(
                    entity_id="topic:seal_check",
                    entity_type="topic",
                    canonical_key="topic_seal_check",
                    unit_id=_U_SEAL,
                    label="Seal Check Topic",
                ),
            ),
            edges=(),
        )
        ins = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_seal,
            snapshot=seal_snap,
        )
        assert ins.applied is True

        # Unsealed generation must fail validate_projection_empty_report.
        unsealed_empty = backend.verify_generation_empty(
            projection_name=projection_name,
            generation_id=gen_seal,
        )
        ok_unsealed, _ = validate_projection_empty_report(
            unsealed_empty,
            expected_projection_name=projection_name,
            expected_generation_id=gen_seal,
        )
        assert ok_unsealed is False, "unsealed/non-empty generation unexpectedly passed empty validator"

        # Seal idempotently
        s1 = backend.seal_generation(projection_name=projection_name, generation_id=gen_seal)
        s2 = backend.seal_generation(projection_name=projection_name, generation_id=gen_seal)
        assert s1.sealed is True and s1.already_sealed is False, f"first seal failed: {s1}"
        assert s2.sealed is True and s2.already_sealed is True, f"idempotent second seal failed: {s2}"

        # Sealed generation rejects upsert & retire permanently
        rej_u = backend.upsert_unit_projection(
            projection_name=projection_name,
            generation_id=gen_seal,
            snapshot=ProjectedUnitSnapshot(
                tenant_id=_T1,
                memory_unit_id=_U4,
                source_version=1,
                deletion_state=DeletionState.ACTIVE.value,
                is_retired=False,
                entities=(
                    _mk_assertion(
                        entity_id="topic:blocked",
                        entity_type="topic",
                        canonical_key="topic_blocked",
                        unit_id=_U4,
                        label="Blocked",
                    ),
                ),
            ),
        )
        assert rej_u.applied is False and rej_u.generation_sealed_rejected is True, (
            f"sealed generation did not reject upsert: {rej_u}"
        )
        rej_r = backend.retire_unit_projection(
            projection_name=projection_name,
            generation_id=gen_seal,
            tenant_id=_T1,
            memory_unit_id=_U_SEAL,
            source_version=2,
        )
        assert rej_r.applied is False and rej_r.generation_sealed_rejected is True, (
            f"sealed generation did not reject retire: {rej_r}"
        )

        # Sealed but still non-empty must fail validate_projection_empty_report.
        sealed_non_empty = backend.verify_generation_empty(
            projection_name=projection_name,
            generation_id=gen_seal,
        )
        ok_non_empty, _ = validate_projection_empty_report(
            sealed_non_empty,
            expected_projection_name=projection_name,
            expected_generation_id=gen_seal,
        )
        assert ok_non_empty is False, "sealed non-empty generation passed empty validator"

        # delete_unit_sources MUST still succeed on a sealed generation so draining finishes.
        del_res = backend.delete_unit_sources(
            projection_name=projection_name,
            generation_id=gen_seal,
            tenant_id=_T1,
            memory_unit_id=_U_SEAL,
            source_version=2,
        )
        assert del_res.applied is True, f"delete_unit_sources blocked on sealed generation: {del_res}"

        empty_report = backend.verify_generation_empty(
            projection_name=projection_name,
            generation_id=gen_seal,
        )
        ok_empty, err_empty = validate_projection_empty_report(
            empty_report,
            expected_projection_name=projection_name,
            expected_generation_id=gen_seal,
        )
        assert ok_empty is True, f"sealed empty generation rejected by validator: {err_empty}"
        return {"sealed": True, "empty_verified": True}

    checks.append(
        _run_check(
            name="generation_sealing_and_empty_verification",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_seal_and_empty,
        )
    )

    # 13. Canonical digest equality on gen_iso against independent compute_canonical_projection_digest oracle
    def _chk_digest_equality() -> dict[str, Any]:
        # Expected live state in gen_iso: u2_v1_snapshot (T1) + t2_snap (T2)
        expected_unit_versions = {
            (_T1, _U2): 1,
            (_T2, _U_T2): 1,
        }
        expected_assertions = [(_T1, a) for a in u2_v1_snapshot.entities] + [
            (
                _T2,
                _mk_assertion(
                    entity_id="person:bob",
                    entity_type="person",
                    canonical_key="person_bob",
                    unit_id=_U_T2,
                    label="Bob TenantTwo",
                ),
            ),
            (
                _T2,
                _mk_assertion(
                    entity_id="project:beacon",
                    entity_type="project",
                    canonical_key="project_beacon",
                    unit_id=_U_T2,
                    label="Project Beacon",
                ),
            ),
        ]
        expected_edges = [(_T1, e) for e in u2_v1_snapshot.edges] + [
            (
                _T2,
                _mk_edge(
                    edge_id=_E_T2_EDGE,
                    from_entity_id="person:bob",
                    predicate="owns",
                    to_entity_id="project:beacon",
                    unit_id=_U_T2,
                ),
            )
        ]

        expected_global = compute_canonical_projection_digest(
            tenant_id=None,
            unit_versions=expected_unit_versions,
            assertions=expected_assertions,
            edge_sources=expected_edges,
        )
        actual_global: ProjectionDigest = backend.compute_generation_digest(
            projection_name=projection_name,
            generation_id=gen_iso,
            tenant_id=None,
        )
        expected_t1 = compute_canonical_projection_digest(
            tenant_id=_T1,
            unit_versions={(_T1, _U2): 1},
            assertions=[(_T1, a) for a in u2_v1_snapshot.entities],
            edge_sources=[(_T1, e) for e in u2_v1_snapshot.edges],
        )
        actual_t1: ProjectionDigest = backend.compute_generation_digest(
            projection_name=projection_name,
            generation_id=gen_iso,
            tenant_id=_T1,
        )

        digest_info["synthetic_global_expected_sha256"] = expected_global.digest_sha256
        digest_info["synthetic_global_actual_sha256"] = actual_global.digest_sha256
        digest_info["synthetic_global_matched"] = actual_global == expected_global
        digest_info["synthetic_t1_matched"] = actual_t1 == expected_t1

        assert actual_global == expected_global, (
            f"global digest mismatch: actual={actual_global}, expected={expected_global}"
        )
        assert actual_t1 == expected_t1, (
            f"tenant digest mismatch: actual={actual_t1}, expected={expected_t1}"
        )
        return {
            "global_sha256": actual_global.digest_sha256,
            "unit_count": actual_global.unit_count,
            "assertion_count": actual_global.assertion_count,
            "edge_source_count": actual_global.edge_source_count,
        }

    checks.append(
        _run_check(
            name="canonical_digest_equality",
            scope=ConformanceScope.PRODUCTION_PORT,
            mandatory=True,
            backend=backend,
            fn=_chk_digest_equality,
        )
    )

    # 14. Optional serialized dataset replay parity check
    if dataset_dir is not None:
        ds_path = Path(dataset_dir).resolve()

        def _chk_dataset_replay() -> dict[str, Any]:
            snaps_path = ds_path / "snapshots.jsonl"
            assert snaps_path.is_file(), f"snapshots.jsonl not found in {ds_path}"
            oracle_versions: dict[tuple[UUID, UUID], int] = {}
            oracle_assertions: list[tuple[UUID, ProjectedEntityAssertion]] = []
            oracle_edges: list[tuple[UUID, ProjectedEdgeSource]] = []
            replayed_active = 0
            replayed_retired = 0
            replayed_tombstoned = 0

            for snap in load_projected_snapshots_from_jsonl(snaps_path, max_units=dataset_replay_limit):
                if snap.deletion_state == DeletionState.COMPLETED.value:
                    res = backend.delete_unit_sources(
                        projection_name=projection_name,
                        generation_id=gen_replay,
                        tenant_id=snap.tenant_id,
                        memory_unit_id=snap.memory_unit_id,
                        source_version=snap.source_version,
                    )
                    assert res.applied is True, f"dataset tombstoned delete failed: {res}"
                    replayed_tombstoned += 1
                elif snap.is_retired:
                    res = backend.retire_unit_projection(
                        projection_name=projection_name,
                        generation_id=gen_replay,
                        tenant_id=snap.tenant_id,
                        memory_unit_id=snap.memory_unit_id,
                        source_version=snap.source_version,
                    )
                    assert res.applied is True, f"dataset retired unit failed: {res}"
                    replayed_retired += 1
                else:
                    res = backend.upsert_unit_projection(
                        projection_name=projection_name,
                        generation_id=gen_replay,
                        snapshot=snap,
                    )
                    assert res.applied is True, f"dataset active upsert failed: {res}"
                    replayed_active += 1
                    oracle_versions[(snap.tenant_id, snap.memory_unit_id)] = snap.source_version
                    for ent in snap.entities:
                        oracle_assertions.append((snap.tenant_id, ent))
                    for edge in snap.edges:
                        oracle_edges.append((snap.tenant_id, edge))

            expected_ds = compute_canonical_projection_digest(
                tenant_id=None,
                unit_versions=oracle_versions,
                assertions=oracle_assertions,
                edge_sources=oracle_edges,
            )
            actual_ds = backend.compute_generation_digest(
                projection_name=projection_name,
                generation_id=gen_replay,
                tenant_id=None,
            )
            digest_info["dataset_expected_sha256"] = expected_ds.digest_sha256
            digest_info["dataset_actual_sha256"] = actual_ds.digest_sha256
            digest_info["dataset_unit_count"] = actual_ds.unit_count
            digest_info["dataset_assertion_count"] = actual_ds.assertion_count
            digest_info["dataset_edge_source_count"] = actual_ds.edge_source_count
            digest_info["dataset_matched"] = actual_ds == expected_ds

            assert actual_ds == expected_ds, (
                f"dataset replay digest mismatch: actual={actual_ds}, expected={expected_ds}"
            )
            return {
                "replayed_active": replayed_active,
                "replayed_retired": replayed_retired,
                "replayed_tombstoned": replayed_tombstoned,
                "digest_sha256": actual_ds.digest_sha256,
            }

        checks.append(
            _run_check(
                name="dataset_replay_digest_parity",
                scope=ConformanceScope.PRODUCTION_PORT,
                mandatory=True,
                backend=backend,
                fn=_chk_dataset_replay,
            )
        )

    # -----------------------------------------------------------------------
    # Benchmark-only extended-query conformance (clearly separated from
    # mandatory production-port conformance; never silently skipped or passed).
    # -----------------------------------------------------------------------
    def _ext_check_property(v: BenchmarkExtendedQueryPort) -> dict[str, Any]:
        cands = v.find_entities_by_properties(
            tenant_id=_T1,
            query=PropertyFilteredEntityQuery(
                entity_type="person",
                attribute_filters={"domain": "engineering"},
                limit=10,
            ),
        )
        found_ids = {c.entity_id for c in cands}
        assert "person:alice" in found_ids, f"expected person:alice in property lookup, got {found_ids}"
        assert "person:bob" not in found_ids, f"cross-tenant leak in property lookup: {found_ids}"
        return {"matches": len(cands)}

    def _ext_check_dir_pred(v: BenchmarkExtendedQueryPort) -> dict[str, Any]:
        out_sub = v.traverse_subgraph_extended(
            tenant_id=_T1,
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=("person:alice",),
                max_hops=2,
                direction=TraversalDirection.OUTBOUND,
                allowed_predicates=("assigned_to",),
            ),
        )
        out_ids = {e.edge_id for e in out_sub.edges}
        assert _E_SHARED_EDGE in out_ids, f"expected outbound assigned_to edge, got {out_ids}"

        in_sub = v.traverse_subgraph_extended(
            tenant_id=_T1,
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=("person:alice",),
                max_hops=1,
                direction=TraversalDirection.INBOUND,
                allowed_predicates=("assigned_to",),
            ),
        )
        assert len(in_sub.edges) == 0, f"expected 0 inbound assigned_to edges on person:alice, got {in_sub.edges}"
        return {"outbound_edges": len(out_sub.edges), "inbound_edges": len(in_sub.edges)}

    def _ext_check_temporal(v: BenchmarkExtendedQueryPort) -> dict[str, Any]:
        # In gen_iso, U2's edge has valid_from=2025-06-01, valid_to=None.
        sub_valid = v.traverse_subgraph_extended(
            tenant_id=_T1,
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=("person:alice",),
                max_hops=2,
                valid_at=_DT_2025_JUN,
            ),
        )
        assert _E_SHARED_EDGE in {e.edge_id for e in sub_valid.edges}, (
            "temporal filter omitted edge valid at 2025-06-01"
        )
        sub_before = v.traverse_subgraph_extended(
            tenant_id=_T1,
            query=ExtendedGraphTraversalQuery(
                seed_entity_ids=("person:alice",),
                max_hops=2,
                valid_at=_DT_2025_JAN,
            ),
        )
        assert len(sub_before.edges) == 0, (
            f"temporal filter returned edge before its valid_from (2025-06-01): {sub_before.edges}"
        )
        return {"valid_edges": len(sub_valid.edges), "pre_valid_edges": len(sub_before.edges)}

    def _ext_check_paths(v: BenchmarkExtendedQueryPort) -> dict[str, Any]:
        res = v.find_paths_between_entities(
            tenant_id=_T1,
            query=EntityPathQuery(
                source_entity_id="person:alice",
                target_entity_id="project:apollo",
                max_hops=2,
            ),
        )
        assert len(res.paths) >= 1, "expected at least one path from person:alice to project:apollo"
        assert any(
            any(edge.edge_id == _E_SHARED_EDGE for edge in path) for path in res.paths
        ), f"expected _E_SHARED_EDGE in returned paths: {res.paths}"
        return {"paths": len(res.paths)}

    ext_view = _get_extended_view(backend, projection_name=projection_name, generation_id=gen_iso)
    extended_specs: tuple[tuple[str, Callable[[BenchmarkExtendedQueryPort], dict[str, Any]]], ...] = (
        ("extended_property_filtered_lookup", _ext_check_property),
        ("extended_directional_and_predicate_traversal", _ext_check_dir_pred),
        ("extended_temporal_edge_filtering", _ext_check_temporal),
        ("extended_path_exploration", _ext_check_paths),
    )

    if ext_view is None:
        for ext_name, _ in extended_specs:
            checks.append(
                ConformanceCheckResult(
                    name=ext_name,
                    scope=ConformanceScope.BENCHMARK_EXTENDED,
                    mandatory=False,
                    status=ConformanceStatus.UNSUPPORTED,
                    failure_reason=(
                        "Backend does not implement BenchmarkExtendedQueryPort "
                        "(benchmark-only extension; not part of production MOD-10 ports)"
                    ),
                )
            )
    else:
        for ext_name, ext_fn in extended_specs:
            checks.append(
                _run_check(
                    name=ext_name,
                    scope=ConformanceScope.BENCHMARK_EXTENDED,
                    mandatory=False,
                    fn=lambda _fn=ext_fn, _v=ext_view: _fn(_v),
                    backend=ext_view,
                )
            )

    prod_checks = [c for c in checks if c.scope == ConformanceScope.PRODUCTION_PORT]
    ext_checks = [c for c in checks if c.scope == ConformanceScope.BENCHMARK_EXTENDED]

    # Any mandatory check that is FAIL or UNSUPPORTED fails production-port conformance.
    prod_passed = all(c.status == ConformanceStatus.PASS for c in prod_checks if c.mandatory)
    production_port_verdict = "PASS" if prod_passed else "FAIL"

    if all(c.status == ConformanceStatus.UNSUPPORTED for c in ext_checks):
        extended_query_verdict = "UNSUPPORTED"
    elif any(c.status == ConformanceStatus.FAIL for c in ext_checks):
        extended_query_verdict = "FAIL"
    elif all(c.status == ConformanceStatus.PASS for c in ext_checks):
        extended_query_verdict = "PASS"
    else:
        extended_query_verdict = "UNSUPPORTED"

    # Overall verdict fails if ANY mandatory production check fails/is unsupported,
    # OR if any implemented extended check fails.
    overall_verdict = (
        "PASS"
        if production_port_verdict == "PASS" and extended_query_verdict != "FAIL"
        else "FAIL"
    )
    unsupported_ops = tuple(c.name for c in checks if c.status == ConformanceStatus.UNSUPPORTED)

    return ConformanceReport(
        backend_id=resolved_backend_id,
        dataset_tier=dataset_tier,
        checks=tuple(checks),
        unsupported_operations=unsupported_ops,
        digest_info=digest_info,
        production_port_verdict=production_port_verdict,
        extended_query_verdict=extended_query_verdict,
        overall_verdict=overall_verdict,
    )
