"""Conformance harness and production-boundary tests for M6.8 Increment 1."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from benchmarks.graph_backends.contracts import (
    supports_benchmark_extended_queries,
    supports_production_ports,
)
from benchmarks.graph_backends.dataset.generator import (
    ORBI_BENCH_SEED,
    DatasetTier,
    generate_dataset,
)
from benchmarks.graph_backends.workloads.conformance import (
    ConformanceScope,
    ConformanceStatus,
    run_conformance_suite,
)
from orbi.modules.mod10_memory.graph_projection_inmemory import InMemoryDerivedGraphAdapter
from orbi.modules.mod10_memory.ports import ProjectionApplyResult


def test_reference_adapter_passes_all_production_invariants_and_reports_unsupported_extensions(
    tmp_path: Path,
) -> None:
    ds_dir = tmp_path / "S10K"
    generate_dataset(DatasetTier.S10K, ds_dir, seed=ORBI_BENCH_SEED)

    adapter = InMemoryDerivedGraphAdapter()
    assert supports_production_ports(adapter) is True
    assert supports_benchmark_extended_queries(adapter) is False

    report = run_conformance_suite(
        adapter,
        backend_id="inmemory_reference",
        dataset_tier="S10K",
        dataset_dir=ds_dir,
    )

    assert report.backend_id == "inmemory_reference"
    assert report.dataset_tier == "S10K"
    assert report.production_port_verdict == "PASS"
    assert report.overall_verdict == "PASS"

    prod_checks = [c for c in report.checks if c.scope == ConformanceScope.PRODUCTION_PORT]
    assert len(prod_checks) == 14
    for chk in prod_checks:
        assert chk.mandatory is True
        assert chk.status == ConformanceStatus.PASS, f"{chk.name} failed: {chk.failure_reason}"

    assert report.digest_info["synthetic_global_matched"] is True
    assert report.digest_info["synthetic_t1_matched"] is True
    assert report.digest_info["dataset_matched"] is True
    assert report.digest_info["dataset_assertion_count"] > 2_500
    assert report.digest_info["dataset_edge_source_count"] > 10_000

    # Benchmark-only extended queries MUST be explicitly reported as UNSUPPORTED (never silently passed).
    assert report.extended_query_verdict == "UNSUPPORTED"
    assert set(report.unsupported_operations) == {
        "extended_property_filtered_lookup",
        "extended_directional_and_predicate_traversal",
        "extended_temporal_edge_filtering",
        "extended_path_exploration",
    }
    ext_checks = [c for c in report.checks if c.scope == ConformanceScope.BENCHMARK_EXTENDED]
    assert all(c.status == ConformanceStatus.UNSUPPORTED for c in ext_checks)


def test_single_injected_mandatory_failure_forces_overall_fail() -> None:
    class _BrokenAntiResurrectionAdapter(InMemoryDerivedGraphAdapter):
        """Injects a single invariant defect: forgets tombstone fencing on upsert."""

        def delete_unit_sources(self, **kwargs: Any) -> ProjectionApplyResult:
            res = super().delete_unit_sources(**kwargs)
            # Clear the tombstone while keeping facts purged -> breaks anti-resurrection & absence fence!
            key = (kwargs["projection_name"], kwargs["generation_id"], kwargs["tenant_id"])
            state = self._state.get(key)
            if state is not None:
                state.tombstones.pop(kwargs["memory_unit_id"], None)
            return res

    report = run_conformance_suite(
        _BrokenAntiResurrectionAdapter(),
        backend_id="broken_tombstone_adapter",
        dataset_tier="S10K",
    )

    assert report.production_port_verdict == "FAIL"
    assert report.overall_verdict == "FAIL"
    failed_names = {c.name for c in report.checks if c.status == ConformanceStatus.FAIL}
    assert "tombstone_anti_resurrection" in failed_names
    assert "strict_absence_report_validation" in failed_names
    for chk in report.checks:
        if chk.status == ConformanceStatus.FAIL:
            assert chk.failure_reason


def test_unsupported_mandatory_production_operation_fails_overall_verdict() -> None:
    class _NoSealAdapter(InMemoryDerivedGraphAdapter):
        def seal_generation(self, **kwargs: Any):  # type: ignore[override]
            raise NotImplementedError("seal_generation not implemented")

    report = run_conformance_suite(
        _NoSealAdapter(),
        backend_id="missing_seal_adapter",
        dataset_tier="S10K",
    )

    assert report.production_port_verdict == "FAIL"
    assert report.overall_verdict == "FAIL"
    assert "generation_sealing_and_empty_verification" in report.unsupported_operations
    seal_chk = next(
        c for c in report.checks if c.name == "generation_sealing_and_empty_verification"
    )
    assert seal_chk.status == ConformanceStatus.UNSUPPORTED
    assert seal_chk.mandatory is True


def test_extended_queries_cannot_mask_missing_production_ports_and_empty_extended_fails() -> None:
    class _EmptyExtendedOnlyStub:
        backend_id = "empty_extended_only_stub"

        def extended_query_view(self, *, projection_name: str, generation_id: int):
            return self

        def find_entities_by_properties(self, *, tenant_id: Any, query: Any):
            return ()

        def traverse_subgraph_extended(self, *, tenant_id: Any, query: Any):
            from orbi.modules.mod10_memory.ports import RawGraphSubgraph

            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        def find_paths_between_entities(self, *, tenant_id: Any, query: Any):
            from benchmarks.graph_backends.contracts import RawEntityPathResult

            return RawEntityPathResult(
                source_entity_id=query.source_entity_id,
                target_entity_id=query.target_entity_id,
                paths=(),
                entities=(),
                truncated=False,
            )

    stub = _EmptyExtendedOnlyStub()
    assert supports_production_ports(stub) is False
    assert supports_benchmark_extended_queries(stub) is True

    report = run_conformance_suite(stub, dataset_tier="S10K")
    # Empty-return extended stub MUST fail semantic extended-query checks (no false PASS),
    # AND fail mandatory production-port checks.
    assert report.extended_query_verdict == "FAIL"
    assert report.production_port_verdict == "FAIL"
    assert report.overall_verdict == "FAIL"


def test_internal_attribute_error_is_classified_as_fail_not_unsupported() -> None:
    class _InternalBugAdapter(InMemoryDerivedGraphAdapter):
        def seal_generation(self, **kwargs: Any):  # type: ignore[override]
            none_obj: Any = None
            return none_obj.nonexistent_internal_attr

    report = run_conformance_suite(
        _InternalBugAdapter(),
        backend_id="internal_attr_bug_adapter",
        dataset_tier="S10K",
    )
    seal_chk = next(
        c for c in report.checks if c.name == "generation_sealing_and_empty_verification"
    )
    assert seal_chk.status == ConformanceStatus.FAIL
    assert "generation_sealing_and_empty_verification" not in report.unsupported_operations
    assert report.overall_verdict == "FAIL"


def test_production_source_tree_has_zero_imports_from_benchmarks() -> None:
    repo_root = Path(__file__).resolve().parents[3]
    src_root = repo_root / "src" / "orbi"
    assert src_root.is_dir()

    offenders: list[str] = []
    for py_file in src_root.rglob("*.py"):
        text = py_file.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith(("import benchmarks", "from benchmarks")):
                offenders.append(f"{py_file.relative_to(repo_root)}:{lineno}: {stripped}")
    assert offenders == [], f"Production code imports benchmarks: {offenders}"
