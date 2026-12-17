# Orbi M6.8 — Graph Backend Evaluation & Benchmark Suite

Strictly non-production evaluation tooling isolated under `benchmarks/graph_backends/`.
Reuses MOD-10 production ports, DTOs, ontology, and fail-closed validators directly from `src/orbi/modules/mod10_memory/` without altering production code, migrations, dependencies, or root Docker topology.

## Current Status: Increment 2 Complete (PostgreSQL Baselines & Measurement Harness)

Implemented across Increments 1–2:
- `contracts.py`: Composes unmodified `KnowledgeGraphQueryPort` and `DerivedGraphProjectionSyncPort` into `ProductionProjectionBackend`, and keeps benchmark-only filter/path extensions isolated in `BenchmarkExtendedQueryPort`.
- `dataset/generator.py` & `dataset/validation.py`: Deterministic, zero-plaintext synthetic dataset generator (`ORBI_BENCH_SEED = 20261214`) supporting `S10K`, `S100K`, and `S500K` with atomic staged publication, SHA-256 manifest checksums, and streaming disk validation.
- `dataset/loader.py`: Canonical PostgreSQL dataset loader using streaming `psycopg` `COPY`, production Alembic migrations (`0001..0016`), symmetric `VACUUM ANALYZE`, separately timed `pg_tuned` index builds, exact row-count verification, global `ProjectionDigest` SHA-256 parity verification, and OpenFGA tenant/unit tuple seeding.
- `adapters/pg_current_adapter.py`: Thin wrapper around unmodified production `PostgresKnowledgeGraphQueryAdapter` and `PostgresAuthoritativeGraphFactStore`, plus baseline extended queries, Workload D mutation helpers, settings/storage introspection, and `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plan capture.
- `adapters/pg_tuned_adapter.py`: Benchmark-only tuned PostgreSQL adapter using `pg_trgm` / `btree_gin` GIN indexes, covering B-tree Index-Only Scans, SQL `WITH RECURSIVE` + `LATERAL` degree-capped traversal, and bidirectional meet-in-the-middle simple-path exploration (`W-C3`).
- `configs/`: Isolated `init-bench-databases.sql`, `pg_tuned.conf` (`shared_buffers=1GB`, `effective_cache_size=3GB`, `work_mem=32MB`, `maintenance_work_mem=512MB`, `random_page_cost=1.1`, `max_connections=100`), and `pg_tuned_indexes.sql`.
- `docker-compose.bench.yml`: Strictly isolated benchmark topology (`orbi-m68-bench`, named volumes, `4.0` CPU / `4g` memory / `4g` swap / `1g` shm, sequential profiles `pg_current` on `127.0.0.1:54331`, `pg_tuned` on `127.0.0.1:54332`, `openfga` on `127.0.0.1:8082`).
- `workloads/`: `conformance.py`, `wc3_oracle.py` (independent pure-Python bounded reference path oracle loaded directly from `snapshots.jsonl`), `suites.py` (Workloads `A–E`, Mode A isolated vs Mode B End-to-End Phase A+B, semantic parity verifier, `EXPLAIN` plan collector), `runner.py` (`perf_counter_ns`, warm-up, 3-run median/CV% aggregator preserving all outliers, sustained-timeout safeguard, reproducibility manifest & bundle writer), `resource_monitor.py` (1 Hz `docker stats` sampler), and `run_pg_baselines.py` (sequential orchestrator with per-profile checkpoints, `--resume`, timeout-avoidance lower-bound reporting, and CV% warning rendering).

Deferred to Increments 3–5 (not implemented in Increment 2):
- Neo4j and Apache AGE benchmark adapters, Docker services, and drivers.
- Cross-backend Gate 1–4 decision report (`docs/05-milestones/M6.8-benchmark-results-and-decision.md`).

## Usage

### Run All Benchmark Tests (Increment 1 + Increment 2 Unit & Real PostgreSQL Integration)
```powershell
.venv\Scripts\pytest.exe benchmarks/graph_backends/tests -v
```
*(Note: `test_pg_baselines_integration.py` starts and stops the isolated `orbi-m68-bench` Docker Compose containers automatically and verifies row counts, `ProjectionDigest` parity, semantic parity, `EXPLAIN (ANALYZE, BUFFERS)` index usage, Workload D mutations, `statement_timeout`, and 1 Hz Docker resource sampling.)*

### Generate and Validate a Canonical Dataset Tier
```powershell
.venv\Scripts\python.exe -c "from benchmarks.graph_backends.dataset import generate_dataset; r = generate_dataset('S10K', 'benchmarks/graph_backends/datasets/S10K', overwrite=True); print(r.counts, r.manifest_sha256)"
```

### Run Sequential `pg_current` vs `pg_tuned` Baselines
```powershell
# Full S10K run (3 reps, 500q/workload, cold-start, warm-up, Mode B OpenFGA, 60s concurrent W-E1..W-E3)
.venv\Scripts\python.exe -m benchmarks.graph_backends.workloads.run_pg_baselines --tiers S10K --run-id m68_inc2_s10k --resume

# S100K with explicit Mode B sample cap (30q/rep = 90 measured OpenFGA queries across 3 reps)
.venv\Scripts\python.exe -m benchmarks.graph_backends.workloads.run_pg_baselines --tiers S100K --mode-b-queries 30 --run-id m68_inc2_s100k --resume

# S500K Phase A + Mutations + Concurrent (Mode B explicitly marked NOT_RUN due to OpenFGA memory-datastore O(N^2) write scaling)
.venv\Scripts\python.exe -m benchmarks.graph_backends.workloads.run_pg_baselines --tiers S500K --skip-mode-b --run-id m68_inc2_s500k --resume
```
Result bundles are written to git-ignored `benchmarks/graph_backends/results/<run_id>/` (`report.json`, `report.md`, `manifest.json`, `query_plans.json`, `resource_samples.json`, `raw_latencies.json`).

### Manage Isolated Benchmark Containers Manually
```powershell
# Always run pg_current and pg_tuned sequentially, never concurrently during timed runs.
docker compose -f benchmarks/graph_backends/docker-compose.bench.yml --profile pg_current --profile pg_tuned --profile openfga stop
```

## Conformance & Parity Semantics

1. **Production-port conformance (`ProductionProjectionBackend`)**: Tests all 7 `DerivedGraphProjectionSyncPort` invariants, scoped `KnowledgeGraphQueryPort` visibility, strict `validate_projection_absence_report` / `validate_projection_empty_report`, and canonical SHA-256 `ProjectionDigest` parity. Any single mandatory failure or unsupported mandatory operation yields `overall_verdict = "FAIL"`.
2. **Benchmark-only extended-query conformance (`BenchmarkExtendedQueryPort`)**: Tests benchmark-only directional, predicate, property, temporal, and path queries without expanding production-port guarantees.
3. **PostgreSQL Profile Parity**: `pg_tuned` is compared against unmodified `pg_current` across standard, authorized Mode B, and extended query fixtures before interpreting latency deltas; any oracle timeout on `pg_current` (such as `W-C3` at `S100K`/`S500K`) is explicitly reported rather than masked.
