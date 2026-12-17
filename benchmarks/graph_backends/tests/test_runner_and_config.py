"""Unit tests for M6.8 Increment 2 Docker isolation, SQL parameterization, runner stats, and telemetry."""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

import psycopg
import pytest

from benchmarks.graph_backends.adapters.pg_tuned_adapter import (
    build_lateral_hop_sql,
    build_recursive_lateral_traversal_sql,
    build_tuned_seed_entities_sql,
    build_tuned_seed_label_sql,
    build_tuned_seed_meta_sql,
)
from benchmarks.graph_backends.dataset.generator import FORBIDDEN_PLAINTEXT_KEYS
from benchmarks.graph_backends.workloads.resource_monitor import (
    DockerResourceMonitor,
    ResourceSample,
    parse_docker_percent,
    parse_docker_size_mib,
)
from benchmarks.graph_backends.workloads.runner import (
    aggregate_multi_run_stats,
    build_reproducibility_manifest,
    compute_latency_stats,
    make_not_run_record,
    run_single_client_workload,
    run_warmup,
)
from benchmarks.graph_backends.workloads.suites import WorkloadCallableSpec

_BENCH_ROOT = Path(__file__).resolve().parents[1]
_REPO_ROOT = Path(__file__).resolve().parents[3]


def test_docker_compose_isolation_and_resource_parity() -> None:
    compose_text = (_BENCH_ROOT / "docker-compose.bench.yml").read_text(encoding="utf-8")
    # Distinct compose project & isolated ports (no production ports 54329 or 8080:8080)
    assert "name: orbi-m68-bench" in compose_text
    assert "127.0.0.1:54331:5432" in compose_text
    assert "127.0.0.1:54332:5432" in compose_text
    assert "127.0.0.1:8082:8080" in compose_text
    assert "54329" not in compose_text
    assert '"127.0.0.1:8080:8080"' not in compose_text

    # Strict Increment 2 scope: zero Neo4j or Apache AGE services
    lowered = compose_text.lower()
    assert "neo4j" not in lowered
    assert "apache/age" not in lowered

    # Resource parity & named Docker volumes (no host bind mount for PG data dir)
    assert compose_text.count('cpus: "4.0"') == 2
    assert compose_text.count('mem_limit: "4g"') == 2
    assert compose_text.count('memswap_limit: "4g"') == 2
    assert compose_text.count('shm_size: "1g"') == 2
    assert "bench_pg_current_data:/var/lib/postgresql/data" in compose_text
    assert "bench_pg_tuned_data:/var/lib/postgresql/data" in compose_text
    assert 'profiles: ["pg_current"]' in compose_text
    assert 'profiles: ["pg_tuned"]' in compose_text


def test_pg_tuned_configs_and_requirements_boundaries() -> None:
    conf_text = (_BENCH_ROOT / "configs" / "pg_tuned.conf").read_text(encoding="utf-8")
    for setting in (
        "shared_buffers = 1GB",
        "effective_cache_size = 3GB",
        "work_mem = 32MB",
        "maintenance_work_mem = 512MB",
        "random_page_cost = 1.1",
        "max_connections = 100",
    ):
        assert setting in conf_text

    idx_sql = (_BENCH_ROOT / "configs" / "pg_tuned_indexes.sql").read_text(encoding="utf-8")
    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm" in idx_sql
    assert "idx_bench_entities_eid_trgm" in idx_sql
    assert "idx_bench_entities_ckey_trgm" in idx_sql
    assert "idx_bench_assertions_label_trgm" in idx_sql
    assert "idx_bench_assertions_meta_ckey_trgm" in idx_sql
    assert "idx_bench_edges_from_pred_cover" in idx_sql
    assert "idx_bench_edges_to_pred_cover" in idx_sql
    assert "idx_bench_edge_sources_edge_cover" in idx_sql

    req_text = (_BENCH_ROOT / "requirements-bench.txt").read_text(encoding="utf-8").lower()
    assert "neo4j" not in req_text
    assert "age" not in req_text


def test_tuned_sql_builders_are_strictly_parameterized() -> None:
    tid = UUID("0b160811-0135-5000-8000-000000000000")
    injection_term = "foo'; DROP TABLE orbi_memory.memory_entities; --"

    for builder in (
        build_tuned_seed_entities_sql,
        build_tuned_seed_meta_sql,
        build_tuned_seed_label_sql,
    ):
        sql, params = builder(tid, [injection_term], 25)
        assert "DROP TABLE" not in sql
        assert "%s" in sql
        assert any("DROP TABLE" in str(p) for p in params)

    rec_sql, rec_params = build_recursive_lateral_traversal_sql(
        tenant_id=tid,
        seeds=["person:bad'; DELETE FROM memory_edges;--"],
        max_hops=2,
        max_degree_per_node=64,
        max_edges=256,
    )
    assert "DELETE FROM" not in rec_sql
    assert "WITH RECURSIVE" in rec_sql
    assert "CROSS JOIN LATERAL" in rec_sql
    assert len(rec_params) == 14

    hop_sql, hop_params = build_lateral_hop_sql(
        tenant_id=tid,
        frontier=["person:bad';--"],
        seen_edge_ids=[],
        max_degree_per_node=64,
    )
    assert "person:bad" not in hop_sql
    assert "CROSS JOIN LATERAL" in hop_sql
    assert len(hop_params) == 6


def test_latency_stats_retains_outliers_and_aggregates_medians_with_cv_warning() -> None:
    # Include an extreme 4,500 ms outlier: must NEVER be discarded from p99/max.
    samples = [1.0] * 98 + [10.0, 4500.0]
    stats = compute_latency_stats(samples, elapsed_seconds=5.0, error_count=1, timeout_count=1)
    assert stats.count == 100
    assert stats.success_count == 99
    assert stats.error_count == 1
    assert stats.timeout_count == 1
    assert stats.p50_ms == pytest.approx(1.0)
    assert stats.max_ms == pytest.approx(4500.0)
    assert stats.p99_ms > 50.0
    assert stats.error_rate_pct == pytest.approx(1.0)
    assert stats.timeout_rate_pct == pytest.approx(1.0)

    # Multi-run aggregation: median across 3 runs (never single-best) + CV > 15% warning
    r1 = compute_latency_stats([10.0] * 100, elapsed_seconds=1.0)
    r2 = compute_latency_stats([12.0] * 100, elapsed_seconds=1.0)
    r3 = compute_latency_stats([25.0] * 100, elapsed_seconds=1.0)
    agg = aggregate_multi_run_stats([r1, r2, r3])
    assert agg.repetitions == 3
    assert agg.median_p95_ms == pytest.approx(12.0)
    assert agg.p95_min_ms == pytest.approx(10.0)
    assert agg.p95_max_ms == pytest.approx(25.0)
    assert agg.cv_p95_pct > 15.0
    assert agg.cv_warning is True


def test_runner_tracks_timeouts_errors_warmup_and_not_run() -> None:
    def _flaky(i: int) -> None:
        if i == 1:
            raise TimeoutError("simulated timeout")
        if i == 2:
            raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
        if i == 3:
            raise RuntimeError("simulated transient error")

    spec = WorkloadCallableSpec(
        workload_id="W-TEST",
        category="B_graph_traversal",
        mode="phase_a_isolated",
        scope="production_port",
        fn=_flaky,
    )
    rec = run_single_client_workload(spec, num_queries=10)
    assert rec.status == "FAIL"
    assert rec.stats is not None
    assert rec.stats.count == 10
    assert rec.stats.error_count == 3
    assert rec.stats.timeout_count == 2
    assert len(rec.raw_latencies_ms) == 10

    warm = run_warmup([lambda i: i], min_seconds=0.02, min_queries=25)
    assert warm["queries_executed"] >= 25
    assert warm["elapsed_seconds"] >= 0.02

    nr = make_not_run_record(
        workload_id="W-E1",
        category="E_concurrent_and_mixed_workloads",
        mode="phase_a_isolated",
        scope="production_port",
        reason="Insufficient Docker VM RAM",
    )
    assert nr.status == "NOT_RUN"
    assert nr.stats is None
    assert "RAM" in (nr.reason or "")


def test_resource_monitor_degrades_gracefully_without_fabricating_metrics() -> None:
    assert parse_docker_size_mib("512MiB") == pytest.approx(512.0)
    assert parse_docker_size_mib("1.5GiB") == pytest.approx(1536.0)
    assert parse_docker_size_mib("invalid") is None
    assert parse_docker_percent("42.5%") == pytest.approx(42.5)

    def _failing_sampler(name: str) -> ResourceSample:
        return ResourceSample(
            timestamp_epoch_s=1.0,
            container_name=name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error="docker daemon unreachable",
        )

    mon = DockerResourceMonitor("fake-container", interval_seconds=0.1, sampler_fn=_failing_sampler)
    mon.start()
    import time

    time.sleep(0.15)
    summary = mon.stop()
    assert summary.available is False
    assert summary.cpu_mean_pct is None
    assert summary.mem_rss_peak_mib is None
    assert "docker daemon unreachable" in (summary.unavailable_reason or "")


def test_reproducibility_manifest_contains_zero_plaintext_keys() -> None:
    manifest = build_reproducibility_manifest(
        repo_root=_REPO_ROOT,
        profile="pg_tuned",
        tier="S10K",
        dataset_sha256="b5d8d154",
        container_name=None,
        pg_settings={"shared_buffers": "1GB"},
        storage_and_indexes={"graph_total_bytes": 1234, "indexes": []},
        workload_ids=["W-A1", "W-B1"],
        repetitions=3,
    )

    def _assert_no_plaintext(obj: object) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                assert str(k).lower() not in FORBIDDEN_PLAINTEXT_KEYS
                _assert_no_plaintext(v)
        elif isinstance(obj, list):
            for item in obj:
                _assert_no_plaintext(item)

    _assert_no_plaintext(manifest)
    assert manifest["git_commit_sha"]
    assert manifest["profile"] == "pg_tuned"
    assert manifest["dataset_tier"] == "S10K"


def test_wc3_timeout_avoidance_classification_and_report_rendering() -> None:
    from benchmarks.graph_backends.workloads.run_pg_baselines import (
        classify_workload_comparison,
        render_comparison_markdown,
    )

    cur_wc3_fail = {
        "status": "FAIL",
        "mode": "phase_a_isolated",
        "aggregate": {
            "median_p50_ms": 6299.6,
            "median_p95_ms": 8971.4,
            "total_errors": 38,
            "total_timeouts": 38,
            "per_run": [{"count": 16}, {"count": 20}, {"count": 26}],
        },
    }
    tun_wc3_ok = {
        "status": "OK",
        "mode": "phase_a_isolated",
        "aggregate": {
            "median_p50_ms": 24.86,
            "median_p95_ms": 54.68,
            "total_errors": 0,
            "total_timeouts": 0,
            "per_run": [{"count": 500}, {"count": 500}, {"count": 500}],
        },
    }
    comp_wc3 = classify_workload_comparison("W-C3", cur_wc3_fail, tun_wc3_ok)
    assert comp_wc3["comparison_type"] == "timeout_avoidance_lower_bound"
    assert comp_wc3["measured_p95_speedup"] is None
    assert comp_wc3["lower_bound_p95_ratio"] == pytest.approx(5000.0 / 54.68, rel=0.02)

    cur_wa1 = {
        "status": "OK",
        "mode": "phase_a_isolated",
        "aggregate": {
            "median_p50_ms": 0.004,
            "median_p95_ms": 0.005,
            "total_errors": 0,
            "total_timeouts": 0,
            "per_run": [{"count": 500}],
        },
    }
    tun_wa1 = {
        "status": "OK",
        "mode": "phase_a_isolated",
        "aggregate": {
            "median_p50_ms": 0.004,
            "median_p95_ms": 0.007,
            "total_errors": 0,
            "total_timeouts": 0,
            "per_run": [{"count": 500}],
        },
    }
    comp_wa1 = classify_workload_comparison("W-A1", cur_wa1, tun_wa1)
    assert comp_wa1["comparison_type"] == "trivial_no_db_io"
    assert comp_wa1["measured_p95_speedup"] is None

    cur_nr = make_not_run_record(
        workload_id="W-C1",
        category="C_realistic_authorized_retrieval",
        mode="phase_ab_end_to_end",
        scope="production_port",
        reason="OpenFGA O(N^2) memory write bottleneck at S500K",
    ).to_dict()
    comp_nr = classify_workload_comparison("W-C1", cur_nr, cur_nr)
    assert comp_nr["comparison_type"] == "not_run"
    assert comp_nr["measured_p95_speedup"] is None

    md = render_comparison_markdown(
        run_id="unit_test_run",
        host_env={
            "host_os": "TestOS",
            "host_cpu_count": 8,
            "host_ram_total_gib": 8.0,
            "docker_server_version": "29.0",
            "docker_ncpu": 8,
            "docker_vm_mem_gib": 3.71,
            "workspace_disk_free_gib": 100.0,
        },
        tier_comparisons={
            "S500K": {
                "parity": {"production_port_parity_ok": True, "extended_query_parity_ok": True},
                "pg_current": {
                    "load_result": {"data_load_seconds": 10.0, "analyze_seconds": 1.0, "digest_matched": True},
                    "validity_warnings": ["pg_current/S500K/W-A2: p95 CV% = 18.20% (> 15%)"],
                    "workloads": {"W-A1": cur_wa1, "W-C1": cur_nr, "W-C3": cur_wc3_fail},
                },
                "pg_tuned": {
                    "load_result": {"data_load_seconds": 12.0, "analyze_seconds": 1.5, "index_build_seconds": 2.0, "digest_matched": True},
                    "validity_warnings": ["pg_tuned/S500K/W-A4_whale: p95 CV% = 48.00% (> 15%)"],
                    "workloads": {"W-A1": tun_wa1, "W-C1": cur_nr, "W-C3": tun_wc3_ok},
                },
                "workload_comparisons": {"W-A1": comp_wa1, "W-C1": comp_nr, "W-C3": comp_wc3},
            }
        },
    )
    assert "Timeout avoidance (>=" in md
    assert "N/A (no DB I/O)" in md
    assert "OpenFGA O(N^2) memory write bottleneck" in md
    assert "pg_tuned/S500K/W-A4_whale: p95 CV% = 48.00% (> 15%)" in md


def test_tuned_sql_includes_escape_and_self_loop_dedup() -> None:
    tid = UUID("0b160811-0135-295e-5000-800000000000")
    s1, _ = build_tuned_seed_entities_sql(tid, ["Granite"], 25)
    s2, _ = build_tuned_seed_meta_sql(tid, ["Granite"], 25)
    s3, _ = build_tuned_seed_label_sql(tid, ["Granite"], 25)
    assert "ESCAPE '\\'" in s1
    assert "ESCAPE '\\'" in s2
    assert "ESCAPE '\\'" in s3

    rec_sql, _ = build_recursive_lateral_traversal_sql(
        tenant_id=tid,
        seeds=("person:t00_000000",),
        max_hops=2,
        max_degree_per_node=64,
        max_edges=256,
    )
    assert "e.from_entity_id <> s.seed_id" in rec_sql
    assert "e.from_entity_id <> b.next_node" in rec_sql

    lat_sql, _ = build_lateral_hop_sql(
        tenant_id=tid,
        frontier=("person:t00_000000",),
        seen_edge_ids=(),
        max_degree_per_node=64,
    )
    assert "e.from_entity_id <> f.node_id" in lat_sql


def test_independent_wc3_oracle_budget_exceeded_marks_unverified(tmp_path: Path) -> None:
    import json

    from benchmarks.graph_backends.contracts import EntityPathQuery
    from benchmarks.graph_backends.workloads.run_pg_baselines import compare_parity_snapshots
    from benchmarks.graph_backends.workloads.wc3_oracle import CanonicalDatasetPathOracle

    s10k = _BENCH_ROOT / "datasets" / "S10K"
    if not (s10k / "snapshots.jsonl").is_file():
        pytest.skip("S10K dataset not present on disk")
    wq = json.loads((s10k / "workload_queries.json").read_text(encoding="utf-8"))["workloads"]
    q0 = wq["C_realistic_authorized_retrieval"]["path_exploration_retrieval"][0]

    oracle = CanonicalDatasetPathOracle(s10k, tenant_filter={UUID(q0["tenant_id"])})
    res_unv, elapsed_ms, reason = oracle.find_paths_between_entities(
        tenant_id=UUID(q0["tenant_id"]),
        query=EntityPathQuery(
            source_entity_id=q0["source_entity_id"],
            target_entity_id=q0["target_entity_id"],
            max_hops=int(q0["max_hops"]),
            max_paths=int(q0["max_paths"]),
        ),
        max_explored_states=1,
    )
    assert res_unv is None
    assert elapsed_ms >= 0.0
    assert reason and "budget" in reason.lower()

    # Without dataset_dir, a pg_current timeout MUST fail parity as UNVERIFIED (never silently pass).
    parity = compare_parity_snapshots(
        {"W-C3": {q0["query_id"]: {"_parity_error": "QueryCanceled: statement timeout"}}},
        {"W-C3": {q0["query_id"]: {"paths": []}}},
        dataset_dir=None,
    )
    assert parity["extended_query_parity_ok"] is False
    assert parity["workloads"][0]["unverified"] == 1
    assert "UNVERIFIED" in parity["workloads"][0]["mismatches"][0]
