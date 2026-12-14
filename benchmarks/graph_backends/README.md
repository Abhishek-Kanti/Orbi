# Orbi M6.8 — Graph Backend Evaluation & Benchmark Suite

Strictly non-production evaluation tooling isolated under `benchmarks/graph_backends/`.
Reuses MOD-10 production ports, DTOs, ontology, and fail-closed validators directly from `src/orbi/modules/mod10_memory/` without altering production code, migrations, dependencies, or Docker topology.

## Current Status: Increment 1 (Dataset Generator & Conformance Harness)

Implemented in Increment 1:
- `contracts.py`: Composes unmodified `KnowledgeGraphQueryPort` and `DerivedGraphProjectionSyncPort` into `ProductionProjectionBackend`, and keeps benchmark-only filter/path extensions isolated in `BenchmarkExtendedQueryPort`.
- `dataset/generator.py`: Deterministic, zero-plaintext synthetic dataset generator (`ORBI_BENCH_SEED = 20261214`) supporting `S10K`, `S100K`, and `S500K` with atomic staged publication and SHA-256 manifest checksums.
- `dataset/validation.py`: Independent streaming disk-based integrity validator checking counts, checksums, ontology/enum domains, multi-source provenance, lifecycle consistency, bitemporal intervals, canonical ordering, cross-tenant isolation, and zero plaintext fields.
- `workloads/conformance.py`: Reusable conformance harness verified against `InMemoryDerivedGraphAdapter` using real MOD-10 DTOs and validators, reporting mandatory production-port conformance separately from benchmark-only extended-query support.

Not implemented in Increment 1 (deferred to Increments 2–5):
- PostgreSQL (`pg_current`, `pg_tuned`), Neo4j, and Apache AGE benchmark adapters.
- Query latency / throughput / concurrent benchmark runners.
- Benchmark Docker Compose services.

## Usage

### Run Focused Increment 1 Tests
```powershell
.venv\Scripts\pytest.exe benchmarks/graph_backends/tests
```

### Generate and Validate a Canonical Dataset Tier
```powershell
.venv\Scripts\python.exe -c "from benchmarks.graph_backends.dataset import generate_dataset; r = generate_dataset('S10K', 'benchmarks/graph_backends/datasets/S10K', overwrite=True); print(r.counts, r.manifest_sha256)"
```

### Run Conformance Against Reference `InMemoryDerivedGraphAdapter`
```powershell
.venv\Scripts\python.exe -c "import json; from orbi.modules.mod10_memory.graph_projection_inmemory import InMemoryDerivedGraphAdapter; from benchmarks.graph_backends.workloads.conformance import run_conformance_suite; rep = run_conformance_suite(InMemoryDerivedGraphAdapter(), dataset_tier='S10K'); print(json.dumps(rep.to_dict(), indent=2))"
```

## Conformance Semantics

1. **Production-port conformance (`ProductionProjectionBackend`)**: Tests all 7 `DerivedGraphProjectionSyncPort` invariants, scoped `KnowledgeGraphQueryPort` visibility, strict `validate_projection_absence_report` / `validate_projection_empty_report`, and canonical SHA-256 `ProjectionDigest` parity. Any single mandatory failure or unsupported mandatory operation yields `overall_verdict = "FAIL"`.
2. **Benchmark-only extended-query conformance (`BenchmarkExtendedQueryPort`)**: Tests benchmark-only directional, predicate, property, temporal, and path queries. Implementing these extensions never expands production-port guarantees. Backends that do not implement them (such as `InMemoryDerivedGraphAdapter`) report `extended_query_verdict = "UNSUPPORTED"` and explicitly enumerate every unsupported operation in `unsupported_operations`.
