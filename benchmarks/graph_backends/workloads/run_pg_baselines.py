"""Sequential ``pg_current`` vs ``pg_tuned`` benchmark orchestrator for M6.8 Increment 2.

Enforces strict sequential container execution (never running ``bench-pg-current`` and
``bench-pg-tuned`` simultaneously during timed measurements), records exact semantic parity
against ``pg_current`` before accepting ``pg_tuned`` performance numbers, captures real
``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` query plans, and emits structured zero-plaintext
reports under ``benchmarks/graph_backends/results/<run_id>/``.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.adapters.pg_current_adapter import (
    PostgresCurrentBenchmarkAdapter,
)
from benchmarks.graph_backends.adapters.pg_tuned_adapter import (
    PostgresTunedBenchmarkAdapter,
)
from benchmarks.graph_backends.contracts import (
    EntityPathQuery,
    ExtendedGraphTraversalQuery,
    GraphTraversalQuery,
    PropertyFilteredEntityQuery,
    TraversalDirection,
)
from benchmarks.graph_backends.dataset.generator import DatasetTier, get_tier_spec
from benchmarks.graph_backends.dataset.loader import (
    LoadResult,
    load_dataset_into_postgres,
    seed_openfga_for_dataset,
)
from benchmarks.graph_backends.workloads.resource_monitor import (
    DockerResourceMonitor,
    collect_host_and_docker_environment,
)
from benchmarks.graph_backends.workloads.runner import (
    DEFAULT_CONCURRENT_SECONDS,
    DEFAULT_REPETITIONS,
    DEFAULT_SINGLE_CLIENT_QUERIES,
    DEFAULT_WARMUP_QUERIES,
    DEFAULT_WARMUP_SECONDS,
    LatencyStats,
    WorkloadRunRecord,
    aggregate_multi_run_stats,
    build_reproducibility_manifest,
    make_not_run_record,
    run_concurrent_workload,
    run_single_client_workload,
    run_warmup,
    write_benchmark_bundle,
)
from benchmarks.graph_backends.workloads.suites import (
    build_query_workloads,
    canonicalize_authorized_result,
    canonicalize_path_result,
    canonicalize_seed_candidates,
    canonicalize_subgraph,
    collect_representative_query_plans,
    execute_authorized_graph_retrieval,
    load_workload_fixtures,
)
from benchmarks.graph_backends.workloads.wc3_oracle import CanonicalDatasetPathOracle
from orbi.config import OrbiSettings
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod15_audit import AuditService

_BENCH_ROOT = Path(__file__).resolve().parents[1]
_REPO_ROOT = Path(__file__).resolve().parents[3]
_COMPOSE_FILE = _BENCH_ROOT / "docker-compose.bench.yml"

PG_CURRENT_URL = "postgresql://orbi:orbi_bench_pass@127.0.0.1:54331/orbi"
PG_TUNED_URL = "postgresql://orbi:orbi_bench_pass@127.0.0.1:54332/orbi"
OPENFGA_BENCH_URL = "http://127.0.0.1:8082"

PG_CURRENT_CONTAINER = "orbi-bench-pg-current"
PG_TUNED_CONTAINER = "orbi-bench-pg-tuned"
OPENFGA_CONTAINER = "orbi-bench-openfga"


def _docker_compose(args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose", "-f", str(_COMPOSE_FILE), *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=check)


def wait_container_healthy(container_name: str, *, timeout_seconds: float = 180.0) -> float:
    t0 = time.perf_counter()
    deadline = t0 + timeout_seconds
    while time.perf_counter() < deadline:
        proc = subprocess.run(
            ["docker", "inspect", "--format", "{{.State.Health.Status}}", container_name],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip() == "healthy":
            return time.perf_counter() - t0
        time.sleep(0.5)
    raise TimeoutError(f"Container {container_name} did not become healthy within {timeout_seconds}s")


def start_profile_container(profile: str, container_name: str) -> float:
    _docker_compose(["--profile", profile, "up", "-d"])
    return wait_container_healthy(container_name)


def restart_container(container_name: str) -> float:
    t0 = time.perf_counter()
    subprocess.run(["docker", "restart", "-t", "60", container_name], capture_output=True, text=True, check=True)
    wait_container_healthy(container_name)
    return time.perf_counter() - t0


def stop_profile_container(profile: str) -> None:
    _docker_compose(["--profile", profile, "stop", "-t", "60"], check=False)


def _capture_parity_snapshot(
    *,
    adapter: PostgresCurrentBenchmarkAdapter,
    dataset_dir: Path,
    authz_filter: BranchAuthzFilter | None,
    max_samples: int = 10,
) -> dict[str, dict[str, Any]]:
    """Capture deterministic canonical outputs for cross-profile semantic parity comparison."""
    wq = load_workload_fixtures(dataset_dir)["workloads"]
    q_port = adapter.query_port
    ext_port = adapter.extended_query_view()
    snap: dict[str, dict[str, Any]] = {}

    cat_a = wq["A_seed_entity_lookup"]
    snap["W-A1"] = {
        q["query_id"]: canonicalize_seed_candidates(
            q_port.find_seed_entities(
                tenant_id=UUID(q["tenant_id"]),
                terms=(),
                explicit_entity_ids=q["explicit_entity_ids"],
                limit=int(q["limit"]),
            )
        )
        for q in cat_a["exact_entity_lookup"][:max_samples]
    }
    snap["W-A2"] = {
        q["query_id"]: canonicalize_seed_candidates(
            q_port.find_seed_entities(
                tenant_id=UUID(q["tenant_id"]),
                terms=q["terms"],
                limit=int(q["limit"]),
            )
        )
        for q in cat_a["substring_label_lookup"][:max_samples]
    }
    snap["W-A3"] = {
        q["query_id"]: canonicalize_seed_candidates(
            ext_port.find_entities_by_properties(
                tenant_id=UUID(q["tenant_id"]),
                query=PropertyFilteredEntityQuery(
                    entity_type=q.get("entity_type"),
                    attribute_filters=q.get("attribute_filters", {}),
                    limit=int(q["limit"]),
                ),
            )
        )
        for q in cat_a["property_filtered_lookup"][:max_samples]
    }

    cat_b = wq["B_graph_traversal"]
    for wid, key in (
        ("W-B0", "one_hop_traversal"),
        ("W-B1", "two_hop_traversal"),
        ("W-B2", "three_hop_traversal"),
        ("W-B3", "four_hop_traversal"),
        ("W-B6", "high_degree_hub_traversal"),
    ):
        snap[wid] = {
            q["query_id"]: canonicalize_subgraph(
                q_port.traverse_subgraph(
                    tenant_id=UUID(q["tenant_id"]),
                    query=GraphTraversalQuery(
                        seed_entity_ids=tuple(q["seed_entity_ids"]),
                        max_hops=int(q["max_hops"]),
                        max_degree_per_node=int(q["max_degree_per_node"]),
                        max_edges=int(q["max_edges"]),
                        max_paths=int(q["max_paths"]),
                    ),
                )
            )
            for q in cat_b[key][:max_samples]
        }

    snap["W-B4"] = {
        q["query_id"]: canonicalize_subgraph(
            ext_port.traverse_subgraph_extended(
                tenant_id=UUID(q["tenant_id"]),
                query=ExtendedGraphTraversalQuery(
                    seed_entity_ids=tuple(q["seed_entity_ids"]),
                    max_hops=int(q["max_hops"]),
                    max_degree_per_node=int(q["max_degree_per_node"]),
                    max_edges=int(q["max_edges"]),
                    max_paths=int(q["max_paths"]),
                    direction=TraversalDirection(q["direction"]),
                ),
            )
        )
        for q in cat_b["directional_traversal"][:max_samples]
    }
    snap["W-B5"] = {
        q["query_id"]: canonicalize_subgraph(
            ext_port.traverse_subgraph_extended(
                tenant_id=UUID(q["tenant_id"]),
                query=ExtendedGraphTraversalQuery(
                    seed_entity_ids=tuple(q["seed_entity_ids"]),
                    max_hops=int(q["max_hops"]),
                    max_degree_per_node=int(q["max_degree_per_node"]),
                    max_edges=int(q["max_edges"]),
                    max_paths=int(q["max_paths"]),
                    direction=TraversalDirection(q["direction"]),
                    allowed_predicates=tuple(q["allowed_predicates"]),
                ),
            )
        )
        for q in cat_b["predicate_filtered_traversal"][:max_samples]
    }

    def _safe_capture(fn: Any) -> Any:
        try:
            return fn()
        except Exception as exc:
            return {"_parity_error": f"{type(exc).__name__}: {str(exc)[:160]}"}

    cat_c = wq["C_realistic_authorized_retrieval"]
    snap["W-C3"] = {
        q["query_id"]: _safe_capture(
            lambda q=q: canonicalize_path_result(
                ext_port.find_paths_between_entities(
                    tenant_id=UUID(q["tenant_id"]),
                    query=EntityPathQuery(
                        source_entity_id=q["source_entity_id"],
                        target_entity_id=q["target_entity_id"],
                        max_hops=int(q["max_hops"]),
                        max_paths=int(q["max_paths"]),
                        allowed_predicates=tuple(q.get("allowed_predicates", ())),
                    ),
                )
            )
        )
        for q in cat_c["path_exploration_retrieval"][:max_samples]
    }
    snap["W-C4"] = {
        q["query_id"]: canonicalize_subgraph(
            ext_port.traverse_subgraph_extended(
                tenant_id=UUID(q["tenant_id"]),
                query=ExtendedGraphTraversalQuery(
                    seed_entity_ids=tuple(q["seed_entity_ids"]),
                    max_hops=int(q["max_hops"]),
                    max_degree_per_node=int(q["max_degree_per_node"]),
                    max_edges=int(q["max_edges"]),
                    allowed_predicates=tuple(q.get("allowed_predicates", ())),
                    valid_at=datetime.fromisoformat(q["valid_at"].replace("Z", "+00:00")),
                ),
            )
        )
        for q in cat_c["temporal_filtered_retrieval"][:max_samples]
    }
    if authz_filter is not None:
        snap["W-C1_C2_authorized"] = {
            q["query_id"]: canonicalize_authorized_result(
                execute_authorized_graph_retrieval(
                    query_port=q_port,
                    authz_filter=authz_filter,
                    auth_ctx=MemoryAuthContext(
                        tenant_id=UUID(q["tenant_id"]),
                        actor_user_id=UUID(q["actor_user_id"]),
                        actor_principal=q["actor_principal"],
                    ),
                    terms=q["terms"],
                    explicit_entity_ids=q["seed_entity_ids"],
                    max_hops=int(q["max_hops"]),
                )
            )
            for q in cat_c["mixed_visibility_retrieval"][:max_samples]
        }
    return snap


def compare_parity_snapshots(
    oracle_snap: dict[str, dict[str, Any]],
    candidate_snap: dict[str, dict[str, Any]],
    *,
    dataset_dir: Path | None = None,
) -> dict[str, Any]:
    """Compare ``pg_tuned`` canonical outputs against ``pg_current`` oracle snapshot.

    When ``dataset_dir`` is supplied and a ``W-C3`` query timed out or errored on ``pg_current``,
    automatically falls back to the independent pure-Python ``CanonicalDatasetPathOracle`` over
    ``snapshots.jsonl`` and records oracle timing separately (or marks the query ``UNVERIFIED``
    if the independent oracle cannot establish expected paths).
    """
    prod_wids = {"W-A1", "W-A2", "W-B0", "W-B1", "W-B2", "W-B3", "W-B6", "W-C1_C2_authorized"}
    results: list[dict[str, Any]] = []
    prod_ok = True
    ext_ok = True
    wc3_oracle_summary: dict[str, Any] | None = None

    for wid, oracle_items in sorted(oracle_snap.items()):
        cand_items = candidate_snap.get(wid, {})
        mismatches: list[str] = []
        unverified_qids: list[str] = []
        passed = 0
        oracle_verified = 0

        # Prepare independent W-C3 oracle lazily only if needed
        wc3_oracle: CanonicalDatasetPathOracle | None = None
        wc3_query_by_id: dict[str, dict[str, Any]] = {}
        wc3_timings: list[dict[str, Any]] = []
        if wid == "W-C3" and dataset_dir is not None and any(
            isinstance(v, dict) and "_parity_error" in v for v in oracle_items.values()
        ):
            wq = load_workload_fixtures(dataset_dir)["workloads"]
            wc3_list = wq["C_realistic_authorized_retrieval"]["path_exploration_retrieval"]
            wc3_query_by_id = {q["query_id"]: q for q in wc3_list}
            needed_tenants = {
                UUID(wc3_query_by_id[qid]["tenant_id"])
                for qid, val in oracle_items.items()
                if isinstance(val, dict) and "_parity_error" in val and qid in wc3_query_by_id
            }
            if needed_tenants:
                wc3_oracle = CanonicalDatasetPathOracle(dataset_dir, tenant_filter=needed_tenants)

        for qid, expected in oracle_items.items():
            actual = cand_items.get(qid)
            if isinstance(actual, dict) and "_parity_error" in actual:
                mismatches.append(f"{qid}: pg_tuned error ({actual['_parity_error']})")
            elif isinstance(expected, dict) and "_parity_error" in expected:
                if wid == "W-C3" and wc3_oracle is not None and qid in wc3_query_by_id:
                    qdef = wc3_query_by_id[qid]
                    ores, oms, unv_reason = wc3_oracle.find_paths_between_entities(
                        tenant_id=UUID(qdef["tenant_id"]),
                        query=EntityPathQuery(
                            source_entity_id=qdef["source_entity_id"],
                            target_entity_id=qdef["target_entity_id"],
                            max_hops=int(qdef["max_hops"]),
                            max_paths=int(qdef["max_paths"]),
                            allowed_predicates=tuple(qdef.get("allowed_predicates", ())),
                        ),
                    )
                    if ores is None:
                        unverified_qids.append(qid)
                        mismatches.append(f"{qid}: UNVERIFIED ({unv_reason})")
                        wc3_timings.append(
                            {
                                "query_id": qid,
                                "oracle_elapsed_ms": round(oms, 4),
                                "status": "UNVERIFIED",
                                "reason": unv_reason,
                            }
                        )
                    else:
                        exp_oracle = canonicalize_path_result(ores)
                        if json.dumps(actual, sort_keys=True) == json.dumps(exp_oracle, sort_keys=True):
                            passed += 1
                            oracle_verified += 1
                            wc3_timings.append(
                                {
                                    "query_id": qid,
                                    "oracle_elapsed_ms": round(oms, 4),
                                    "status": "VERIFIED_BY_INDEPENDENT_ORACLE",
                                }
                            )
                        else:
                            mismatches.append(f"{qid}: pg_tuned != independent W-C3 oracle")
                            wc3_timings.append(
                                {
                                    "query_id": qid,
                                    "oracle_elapsed_ms": round(oms, 4),
                                    "status": "MISMATCH",
                                }
                            )
                else:
                    unverified_qids.append(qid)
                    mismatches.append(f"{qid}: UNVERIFIED - pg_current oracle error ({expected['_parity_error']})")
            elif json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True):
                passed += 1
            else:
                mismatches.append(f"{qid}: pg_tuned != pg_current")

        if wc3_oracle is not None:
            wc3_oracle_summary = {
                "oracle_load_seconds": round(wc3_oracle.load_seconds, 4),
                "queries_verified_by_oracle": oracle_verified,
                "queries_unverified": len(unverified_qids),
                "per_query": wc3_timings,
            }

        ok = len(mismatches) == 0 and len(unverified_qids) == 0 and len(oracle_items) > 0
        scope = "production_port" if wid in prod_wids else "benchmark_extended"
        if scope == "production_port" and not ok:
            prod_ok = False
        if scope == "benchmark_extended" and not ok:
            ext_ok = False
        results.append(
            {
                "checked": len(oracle_items),
                "failed": len(mismatches),
                "mismatches": mismatches[:5],
                "ok": ok,
                "passed": passed,
                "passed_via_independent_oracle": oracle_verified,
                "scope": scope,
                "unverified": len(unverified_qids),
                "workload_id": wid,
            }
        )
    return {
        "extended_query_parity_ok": ext_ok,
        "independent_wc3_oracle": wc3_oracle_summary,
        "overall_parity_ok": prod_ok and ext_ok,
        "production_port_parity_ok": prod_ok,
        "workloads": results,
    }


def _build_authz_filter(
    adapter: PostgresCurrentBenchmarkAdapter,
    dataset_dir: Path,
    *,
    tier: DatasetTier,
    seed: bool = True,
) -> tuple[BranchAuthzFilter, dict[str, int]]:
    """Bootstrap OpenFGA and optionally seed tenants/active units for Category C fixtures."""
    wq = load_workload_fixtures(dataset_dir)["workloads"]
    c_tenants = sorted(
        {q["tenant_id"] for q in wq["C_realistic_authorized_retrieval"]["mixed_visibility_retrieval"]}
    )
    audit = AuditService(adapter.pools)
    fga_client = OpenFGAClient(
        base_url=OPENFGA_BENCH_URL,
        timeout_seconds=10.0,
    )
    authz_service = AuthorizationService(
        pools=adapter.pools,
        client=fga_client,
        store_name=f"orbi_bench_{adapter.backend_id}_{tier.value.lower()}",
        audit_service=audit,
    )
    seed_info: dict[str, int] = {}
    if seed:
        seed_info = seed_openfga_for_dataset(
            authz_service=authz_service,
            dataset_dir=dataset_dir,
            tenant_ids=c_tenants,
        )
    return BranchAuthzFilter(adapter.pools, authz_service=authz_service), seed_info


def run_single_profile_tier(
    *,
    profile: str,
    tier: DatasetTier,
    dataset_dir: Path,
    repetitions: int = DEFAULT_REPETITIONS,
    num_queries: int = DEFAULT_SINGLE_CLIENT_QUERIES,
    mode_b_queries: int | None = None,
    warmup_seconds: float = DEFAULT_WARMUP_SECONDS,
    warmup_queries: int = DEFAULT_WARMUP_QUERIES,
    concurrent_seconds: float = DEFAULT_CONCURRENT_SECONDS,
    run_concurrent: bool = True,
    run_mode_b: bool = True,
    mode_b_skip_reason: str = "Mode B OpenFGA run disabled in runner invocation",
    verify_digest: bool = True,
    parity_max_samples: int = 10,
) -> dict[str, Any]:
    """Execute full lifecycle, cold-start, warm, concurrent, and Mode B benchmarks for one profile."""
    is_tuned = profile == "pg_tuned"
    db_url = PG_TUNED_URL if is_tuned else PG_CURRENT_URL
    container_name = PG_TUNED_CONTAINER if is_tuned else PG_CURRENT_CONTAINER

    # Guarantee other PG container is stopped before starting this one (strict sequential isolation).
    stop_profile_container("pg_current" if is_tuned else "pg_tuned")
    startup_s = start_profile_container(profile, container_name)

    if run_mode_b:
        stop_profile_container("openfga")
        start_profile_container("openfga", OPENFGA_CONTAINER)
    else:
        stop_profile_container("openfga")

    print(f"[{profile}/{tier.value}] Loading dataset into PostgreSQL...", flush=True)
    load_res: LoadResult = load_dataset_into_postgres(
        database_url=db_url,
        dataset_dir=dataset_dir,
        profile=profile,
        apply_tuned_indexes_sql=is_tuned,
        verify_digest=verify_digest,
    )
    print(
        f"[{profile}/{tier.value}] Load complete in {load_res.total_seconds:.2f}s "
        f"(data={load_res.data_load_seconds:.2f}s, idx={load_res.index_build_seconds:.2f}s, "
        f"digest_matched={load_res.digest_matched})",
        flush=True,
    )

    adapter_cls = PostgresTunedBenchmarkAdapter if is_tuned else PostgresCurrentBenchmarkAdapter
    adapter = adapter_cls(db_url)
    adapter.open()

    try:
        pg_settings = adapter.introspect_settings()
        storage_info = adapter.introspect_storage_and_indexes()
        query_plans = collect_representative_query_plans(adapter, dataset_dir)

        authz_filter: BranchAuthzFilter | None = None
        openfga_seed_info: dict[str, Any] = {}
        if run_mode_b:
            authz_filter, openfga_seed_info = _build_authz_filter(
                adapter, dataset_dir, tier=tier, seed=True
            )

        parity_snapshot = _capture_parity_snapshot(
            adapter=adapter,
            dataset_dir=dataset_dir,
            authz_filter=authz_filter,
            max_samples=parity_max_samples,
        )

        # Restart container before cold-start suite so PG buffer pool is genuinely cold.
        adapter.close()
        restart_s = restart_container(container_name)
        adapter = adapter_cls(db_url)
        adapter.open()
        if run_mode_b:
            authz_filter, _ = _build_authz_filter(adapter, dataset_dir, tier=tier, seed=False)

        workloads = build_query_workloads(
            adapter=adapter,
            dataset_dir=dataset_dir,
            authz_filter=authz_filter,
        )

        # Cold-start queries (50 queries across W-A2, W-B1, W-B2, W-B3, W-B6)
        cold_results: dict[str, Any] = {}
        for wid in ("W-A2", "W-B1", "W-B2", "W-B3", "W-B6"):
            cold_rec = run_single_client_workload(workloads[wid], num_queries=10)
            cold_results[wid] = cold_rec.to_dict(include_raw=False)

        # Multi-repetition warm runs (restart + warm-up between repetitions)
        single_client_ids = [
            "W-A1", "W-A2", "W-A3", "W-A4_whale", "W-A4_small",
            "W-B0", "W-B1", "W-B2", "W-B3", "W-B4", "W-B5", "W-B6",
            "W-C3", "W-C4",
            "W-D1", "W-D2", "W-D3", "W-D4", "W-D5",
        ]
        if authz_filter is not None:
            single_client_ids.extend(["W-C1", "W-C2"])

        per_workload_runs: dict[str, list[WorkloadRunRecord]] = {wid: [] for wid in single_client_ids}
        concurrent_runs: dict[str, list[WorkloadRunRecord]] = {
            "W-E1_c8": [],
            "W-E1_c32": [],
            "W-E2": [],
            "W-E3": [],
        }
        all_resource_summaries: list[dict[str, Any]] = []
        warmup_logs: list[dict[str, Any]] = []

        for rep in range(repetitions):
            print(f"[{profile}/{tier.value}] Starting repetition {rep + 1}/{repetitions}...", flush=True)
            if rep > 0:
                adapter.close()
                restart_container(container_name)
                adapter = adapter_cls(db_url)
                adapter.open()
                if run_mode_b:
                    authz_filter, _ = _build_authz_filter(
                        adapter, dataset_dir, tier=tier, seed=False
                    )
                workloads = build_query_workloads(
                    adapter=adapter,
                    dataset_dir=dataset_dir,
                    authz_filter=authz_filter,
                )

            warmup_info = run_warmup(
                [workloads["W-A2"].fn, workloads["W-B1"].fn, workloads["W-B2"].fn, workloads["W-B6"].fn],
                min_seconds=warmup_seconds,
                min_queries=warmup_queries,
            )
            warmup_logs.append({"repetition": rep + 1, **warmup_info})
            print(
                f"[{profile}/{tier.value}] Rep {rep + 1} warmup done "
                f"({warmup_info['queries_executed']}q in {warmup_info['elapsed_seconds']}s)",
                flush=True,
            )

            monitor = DockerResourceMonitor(container_name, interval_seconds=1.0)
            monitor.start()
            try:
                for wid in single_client_ids:
                    if wid.startswith("W-D"):
                        n_q = min(num_queries, 100)
                    elif wid in ("W-C1", "W-C2") and mode_b_queries is not None:
                        n_q = mode_b_queries
                    else:
                        n_q = num_queries
                    t_w = time.perf_counter()
                    rec = run_single_client_workload(workloads[wid], num_queries=n_q)
                    per_workload_runs[wid].append(rec)
                    st = rec.stats
                    print(
                        f"[{profile}/{tier.value} r{rep + 1}] {wid}: "
                        f"n={n_q} p50={st.p50_ms:.2f}ms p95={st.p95_ms:.2f}ms "
                        f"err={st.error_count} to={st.timeout_count} ({time.perf_counter() - t_w:.1f}s)",
                        flush=True,
                    )

                if run_concurrent:
                    # W-E1 (80/20 read/write mix at 8 and 32 concurrent workers)
                    for n_workers, cid in ((8, "W-E1_c8"), (32, "W-E1_c32")):
                        n_write = max(1, round(n_workers * 0.2))
                        n_read = n_workers - n_write
                        worker_fns = (
                            [("read_B1", workloads["W-B1"].fn) for _ in range(n_read // 2)]
                            + [("read_B2", workloads["W-B2"].fn) for _ in range(n_read - n_read // 2)]
                            + [("write_D1", workloads["W-D1"].fn) for _ in range(n_write)]
                        )
                        rec_c = run_concurrent_workload(
                            workload_id=cid,
                            category="E_concurrent_and_mixed_workloads",
                            mode="phase_a_isolated",
                            scope="production_port",
                            worker_fns=worker_fns,
                            duration_seconds=concurrent_seconds,
                        )
                        concurrent_runs[cid].append(rec_c)
                        print(
                            f"[{profile}/{tier.value} r{rep + 1}] {cid}: "
                            f"qps={rec_c.stats.qps:.1f} p95={rec_c.stats.p95_ms:.2f}ms "
                            f"err={rec_c.stats.error_count} to={rec_c.stats.timeout_count}",
                            flush=True,
                        )

                    # W-E2 (8 traversal workers + 2 deletion workers)
                    e2_workers = (
                        [("traverse_B1", workloads["W-B1"].fn) for _ in range(8)]
                        + [("delete_D5", workloads["W-D5"].fn) for _ in range(2)]
                    )
                    rec_e2 = run_concurrent_workload(
                        workload_id="W-E2",
                        category="E_concurrent_and_mixed_workloads",
                        mode="phase_a_isolated",
                        scope="production_port",
                        worker_fns=e2_workers,
                        duration_seconds=concurrent_seconds,
                    )
                    concurrent_runs["W-E2"].append(rec_e2)
                    print(
                        f"[{profile}/{tier.value} r{rep + 1}] W-E2: "
                        f"qps={rec_e2.stats.qps:.1f} p95={rec_e2.stats.p95_ms:.2f}ms "
                        f"err={rec_e2.stats.error_count} to={rec_e2.stats.timeout_count}",
                        flush=True,
                    )

                    # W-E3 (4 whale hub workers + 4 small-tenant workers)
                    e3_workers = (
                        [("whale_hub", workloads["W-B6"].fn) for _ in range(4)]
                        + [("small_tenant", workloads["W-A4_small"].fn) for _ in range(4)]
                    )
                    rec_e3 = run_concurrent_workload(
                        workload_id="W-E3",
                        category="E_concurrent_and_mixed_workloads",
                        mode="phase_a_isolated",
                        scope="production_port",
                        worker_fns=e3_workers,
                        duration_seconds=concurrent_seconds,
                    )
                    concurrent_runs["W-E3"].append(rec_e3)
                    print(
                        f"[{profile}/{tier.value} r{rep + 1}] W-E3: "
                        f"qps={rec_e3.stats.qps:.1f} p95={rec_e3.stats.p95_ms:.2f}ms "
                        f"err={rec_e3.stats.error_count} to={rec_e3.stats.timeout_count}",
                        flush=True,
                    )
            finally:
                res_summary = monitor.stop()
                all_resource_summaries.append(
                    {"repetition": rep + 1, **res_summary.to_dict(include_samples=True)}
                )

        pool_activity = adapter.introspect_pool_and_activity()

        # Aggregate multi-run medians & collect CV% warnings
        aggregated_workloads: dict[str, Any] = {}
        raw_latencies: dict[str, Any] = {}
        validity_warnings: list[str] = []

        all_groups = {**per_workload_runs, **concurrent_runs}
        for wid, records in sorted(all_groups.items()):
            if not records:
                nr = make_not_run_record(
                    workload_id=wid,
                    category="E_concurrent_and_mixed_workloads" if wid.startswith("W-E") else "C_realistic_authorized_retrieval",
                    mode="phase_a_isolated",
                    scope="production_port",
                    reason="Skipped by runner configuration",
                )
                aggregated_workloads[wid] = nr.to_dict()
                continue
            stats_list: list[LatencyStats] = [r.stats for r in records if r.stats is not None]
            agg = aggregate_multi_run_stats(stats_list)
            if agg.cv_warning:
                validity_warnings.append(
                    f"{profile}/{tier.value}/{wid}: p95 CV% = {agg.cv_p95_pct:.2f}% (> 15%)"
                )
            any_fail = any(r.status == "FAIL" for r in records)
            aggregated_workloads[wid] = {
                "aggregate": agg.to_dict(),
                "category": records[0].category,
                "error_samples": [s for r in records for s in r.error_samples][:10],
                "extra_last_run": records[-1].extra,
                "mode": records[0].mode,
                "scope": records[0].scope,
                "status": "FAIL" if any_fail else "OK",
            }
            raw_latencies[wid] = [
                [round(v, 4) for v in r.raw_latencies_ms] for r in records
            ]

        if not run_mode_b:
            for wid in ("W-C1", "W-C2"):
                aggregated_workloads[wid] = make_not_run_record(
                    workload_id=wid,
                    category="C_realistic_authorized_retrieval",
                    mode="phase_ab_end_to_end",
                    scope="production_port",
                    reason=mode_b_skip_reason,
                ).to_dict()

        manifest = build_reproducibility_manifest(
            repo_root=_REPO_ROOT,
            profile=profile,
            tier=tier.value,
            dataset_sha256=load_res.manifest_sha256,
            container_name=container_name,
            pg_settings=pg_settings,
            storage_and_indexes=storage_info,
            workload_ids=sorted(aggregated_workloads.keys()),
            repetitions=repetitions,
            validity_warnings=validity_warnings,
            extra={
                "container_startup_seconds": round(startup_s, 3),
                "container_restart_seconds": round(restart_s, 3),
                "mode_b_queries_per_rep": (
                    (mode_b_queries if mode_b_queries is not None else num_queries)
                    if run_mode_b
                    else 0
                ),
                "openfga_seed_info": openfga_seed_info,
                "phase_a_queries_per_rep": num_queries,
                "pool_and_activity": pool_activity,
                "warmup_logs": warmup_logs,
            },
        )
        return {
            "cold_start": cold_results,
            "load_result": load_res.to_dict(),
            "manifest": manifest,
            "parity_snapshot": parity_snapshot,
            "profile": profile,
            "query_plans": query_plans,
            "raw_latencies": raw_latencies,
            "resource_samples": all_resource_summaries,
            "tier": tier.value,
            "validity_warnings": validity_warnings,
            "workloads": aggregated_workloads,
        }
    finally:
        adapter.close()
        stop_profile_container(profile)
        if run_mode_b:
            stop_profile_container("openfga")


def classify_workload_comparison(
    wid: str,
    cur_rec: Mapping[str, Any],
    tun_rec: Mapping[str, Any],
    *,
    statement_timeout_ms: float = 5000.0,
) -> dict[str, Any]:
    """Produce consistent, honest comparison metadata shared by JSON and Markdown reports.

    Never computes a precisely measured speedup against a ``FAIL``/timed-out or ``NOT_RUN``
    baseline, and explicitly labels ``W-A1`` as a zero-DB Python short-circuit in production PG.
    """
    c_status = str(cur_rec.get("status", "NOT_RUN"))
    t_status = str(tun_rec.get("status", "NOT_RUN"))
    mode = str(cur_rec.get("mode") or tun_rec.get("mode") or "")

    c_agg = cur_rec.get("aggregate") if isinstance(cur_rec.get("aggregate"), Mapping) else None
    t_agg = tun_rec.get("aggregate") if isinstance(tun_rec.get("aggregate"), Mapping) else None

    out: dict[str, Any] = {
        "comparison_type": "not_run",
        "cur_errors": int(c_agg["total_errors"]) if c_agg else 0,
        "cur_p50_ms": c_agg["median_p50_ms"] if c_agg else None,
        "cur_p95_ms": c_agg["median_p95_ms"] if c_agg else None,
        "cur_status": c_status,
        "cur_timeouts": int(c_agg["total_timeouts"]) if c_agg else 0,
        "lower_bound_p95_ratio": None,
        "measured_p95_speedup": None,
        "mode": mode,
        "note": None,
        "tun_errors": int(t_agg["total_errors"]) if t_agg else 0,
        "tun_p50_ms": t_agg["median_p50_ms"] if t_agg else None,
        "tun_p95_ms": t_agg["median_p95_ms"] if t_agg else None,
        "tun_status": t_status,
        "tun_timeouts": int(t_agg["total_timeouts"]) if t_agg else 0,
        "workload_id": wid,
    }

    if c_status == "NOT_RUN" or t_status == "NOT_RUN":
        out["comparison_type"] = "not_run"
        out["note"] = str(cur_rec.get("reason") or tun_rec.get("reason") or "Not executed")
        return out

    if c_status == "OK" and t_status == "OK" and c_agg and t_agg:
        if wid == "W-A1":
            out["comparison_type"] = "trivial_no_db_io"
            out["note"] = (
                "No-DB short-circuit: explicit_entity_ids with terms=() returns in Python "
                "without querying PostgreSQL; microsecond ratio is noise."
            )
            return out
        cp95 = float(c_agg["median_p95_ms"])
        tp95 = float(t_agg["median_p95_ms"])
        out["comparison_type"] = "measured_speedup"
        out["measured_p95_speedup"] = round(cp95 / max(tp95, 1e-6), 2)
        if wid in ("W-C1", "W-C2"):
            n_cur = c_agg["per_run"][0]["count"] if c_agg.get("per_run") else None
            out["note"] = f"End-to-End Mode B (PG + OpenFGA; n={n_cur}/rep)"
        return out

    if c_status == "FAIL" and t_status == "OK" and c_agg and t_agg:
        c_to = int(c_agg["total_timeouts"])
        tp95 = float(t_agg["median_p95_ms"])
        if c_to > 0:
            # Timeout avoidance: lower-bound ratio against the 5,000 ms statement_timeout floor
            out["comparison_type"] = "timeout_avoidance_lower_bound"
            out["lower_bound_p95_ratio"] = round(statement_timeout_ms / max(tp95, 1e-6), 1)
            out["note"] = (
                f"Timeout avoidance (>= {out['lower_bound_p95_ratio']:.1f}x lower bound vs "
                f"{int(statement_timeout_ms)}ms timeout; pg_current FAIL with {c_to} timeouts, "
                f"pg_tuned OK at {tp95:.2f}ms p95)"
            )
        else:
            out["comparison_type"] = "baseline_failed"
            out["note"] = f"pg_current FAIL ({c_agg['total_errors']} errors), pg_tuned OK"
        return out

    if t_status == "FAIL":
        out["comparison_type"] = "candidate_failed"
        out["note"] = f"pg_tuned FAIL ({out['tun_errors']} errors, {out['tun_timeouts']} timeouts)"
        return out

    return out


def render_comparison_markdown(
    *,
    run_id: str,
    tier_comparisons: dict[str, Any],
    host_env: dict[str, Any],
) -> str:
    """Render a clean human-readable Markdown comparison of ``pg_current`` vs ``pg_tuned``."""
    lines: list[str] = [
        f"# Orbi M6.8 Increment 2 — PostgreSQL Baseline Comparison (`{run_id}`)",
        "",
        "## Host & Container Environment",
        f"- **Host OS / CPU / RAM:** {host_env.get('host_os')} | {host_env.get('host_cpu_count')} CPUs | {host_env.get('host_ram_total_gib')} GiB RAM",
        f"- **Docker Server / VM RAM:** {host_env.get('docker_server_version')} | {host_env.get('docker_ncpu')} CPUs | {host_env.get('docker_vm_mem_gib')} GiB VM RAM",
        f"- **Workspace Disk Free:** {host_env.get('workspace_disk_free_gib')} GiB",
        "",
    ]

    for tier_name, data in tier_comparisons.items():
        cur = data["pg_current"]
        tun = data["pg_tuned"]
        parity = data["parity"]
        comp_map = data.get("workload_comparisons") or {}
        lines.extend(
            [
                f"## Tier: `{tier_name}`",
                f"- **Semantic Parity (`pg_tuned` vs `pg_current`):** production_port=`{parity['production_port_parity_ok']}`, extended=`{parity['extended_query_parity_ok']}`",
                f"- **Ingestion (`pg_current`):** load={cur['load_result']['data_load_seconds']}s, vacuum_analyze={cur['load_result']['analyze_seconds']}s, digest_matched=`{cur['load_result']['digest_matched']}`",
                f"- **Ingestion (`pg_tuned`):** load={tun['load_result']['data_load_seconds']}s, vacuum_analyze={tun['load_result']['analyze_seconds']}s, index_build={tun['load_result']['index_build_seconds']}s, digest_matched=`{tun['load_result']['digest_matched']}`",
                "",
                "| Workload | Mode | `pg_current` p50 (ms) | `pg_current` p95 (ms) | `pg_tuned` p50 (ms) | `pg_tuned` p95 (ms) | Comparison (p95) | Status / Qualification |",
                "|---|---|---:|---:|---:|---:|---|---|",
            ]
        )
        all_wids = sorted(set(cur["workloads"].keys()) | set(tun["workloads"].keys()))
        not_run_notes: list[str] = []
        for wid in all_wids:
            cw = cur["workloads"].get(wid, {})
            tw = tun["workloads"].get(wid, {})
            comp = comp_map.get(wid) or classify_workload_comparison(wid, cw, tw)
            ctype = comp["comparison_type"]
            mode = comp["mode"]
            if ctype == "measured_speedup":
                note_suffix = f" ({comp['note']})" if comp.get("note") else ""
                lines.append(
                    f"| `{wid}` | `{mode}` | {comp['cur_p50_ms']:.3f} | {comp['cur_p95_ms']:.3f} "
                    f"| {comp['tun_p50_ms']:.3f} | {comp['tun_p95_ms']:.3f} "
                    f"| {comp['measured_p95_speedup']:.2f}x | OK{note_suffix} |"
                )
            elif ctype == "trivial_no_db_io":
                lines.append(
                    f"| `{wid}` | `{mode}` | {comp['cur_p50_ms']:.3f} | {comp['cur_p95_ms']:.3f} "
                    f"| {comp['tun_p50_ms']:.3f} | {comp['tun_p95_ms']:.3f} "
                    f"| N/A (no DB I/O) | OK — Python explicit-ID short-circuit |"
                )
            elif ctype == "timeout_avoidance_lower_bound":
                lines.append(
                    f"| `{wid}` | `{mode}` | {comp['cur_p50_ms']:.1f}* | {comp['cur_p95_ms']:.1f}* "
                    f"| {comp['tun_p50_ms']:.3f} | {comp['tun_p95_ms']:.3f} "
                    f"| Timeout avoidance (>= {comp['lower_bound_p95_ratio']:.1f}x lower bound) "
                    f"| cur=FAIL ({comp['cur_timeouts']} timeouts), tun=OK |"
                )
            elif ctype == "not_run":
                lines.append(
                    f"| `{wid}` | `{mode}` | - | - | - | - | NOT_RUN | cur={comp['cur_status']}, tun={comp['tun_status']} |"
                )
                not_run_notes.append(f"- `{wid}`: {comp.get('note')}")
            else:
                lines.append(
                    f"| `{wid}` | `{mode}` | - | - | - | - | N/A | cur={comp['cur_status']}, tun={comp['tun_status']} ({comp.get('note') or ''}) |"
                )

        lines.append("")
        if not_run_notes:
            lines.append("### Explicit `NOT_RUN` Workloads")
            lines.extend(not_run_notes)
            lines.append("")

        cur_warns = list(cur.get("validity_warnings", ()))
        tun_warns = list(tun.get("validity_warnings", ()))
        lines.append("### Run-Validity & CV% Warnings (`CV% > 15%` on p95)")
        if not cur_warns and not tun_warns:
            lines.append("- None (`CV% <= 15%` across all workloads).")
        else:
            for w in cur_warns + tun_warns:
                lines.append(f"- {w}")
        lines.append("")

    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Run M6.8 Increment 2 PostgreSQL baselines.")
    parser.add_argument("--tiers", nargs="+", default=["S10K", "S100K", "S500K"])
    parser.add_argument("--repetitions", type=int, default=DEFAULT_REPETITIONS)
    parser.add_argument("--queries", type=int, default=DEFAULT_SINGLE_CLIENT_QUERIES)
    parser.add_argument("--mode-b-queries", type=int, default=None)
    parser.add_argument("--warmup-seconds", type=float, default=DEFAULT_WARMUP_SECONDS)
    parser.add_argument("--warmup-queries", type=int, default=DEFAULT_WARMUP_QUERIES)
    parser.add_argument("--concurrent-seconds", type=float, default=DEFAULT_CONCURRENT_SECONDS)
    parser.add_argument("--skip-concurrent", action="store_true")
    parser.add_argument("--skip-mode-b", action="store_true")
    parser.add_argument(
        "--mode-b-skip-reason",
        default="Mode B OpenFGA run disabled in runner invocation",
    )
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    run_id = args.run_id or datetime.now(timezone.utc).strftime("pg_baselines_%Y%m%dT%H%M%SZ")
    out_root = _BENCH_ROOT / "results" / run_id
    out_root.mkdir(parents=True, exist_ok=True)
    host_env = collect_host_and_docker_environment(workspace_path=_REPO_ROOT)

    tier_comparisons: dict[str, Any] = {}
    all_manifests: dict[str, Any] = {}
    all_plans: dict[str, Any] = {}
    all_resources: dict[str, Any] = {}
    all_raw_latencies: dict[str, Any] = {}

    def _run_or_load_profile(profile_name: str, spec_tier: DatasetTier, ds_dir: Path) -> dict[str, Any]:
        ckpt = out_root / f"_checkpoint_{spec_tier.value}_{profile_name}.json"
        if args.resume and ckpt.is_file():
            print(f"[{profile_name}/{spec_tier.value}] Resuming from checkpoint {ckpt}", flush=True)
            return json.loads(ckpt.read_text(encoding="utf-8"))
        res = run_single_profile_tier(
            profile=profile_name,
            tier=spec_tier,
            dataset_dir=ds_dir,
            repetitions=args.repetitions,
            num_queries=args.queries,
            mode_b_queries=args.mode_b_queries,
            warmup_seconds=args.warmup_seconds,
            warmup_queries=args.warmup_queries,
            concurrent_seconds=args.concurrent_seconds,
            run_concurrent=not args.skip_concurrent,
            run_mode_b=not args.skip_mode_b,
            mode_b_skip_reason=args.mode_b_skip_reason,
            verify_digest=True,
        )
        ckpt.write_text(json.dumps(res, indent=2, sort_keys=True), encoding="utf-8")
        print(f"[{profile_name}/{spec_tier.value}] Saved checkpoint {ckpt}", flush=True)
        return res

    try:
        for tier_str in args.tiers:
            spec = get_tier_spec(tier_str)
            ds_dir = _BENCH_ROOT / "datasets" / spec.tier.value
            if not (ds_dir / "manifest.json").is_file():
                raise FileNotFoundError(
                    f"Canonical dataset {spec.tier.value} not found at {ds_dir}; run Increment 1 generator first."
                )

            cur_res = _run_or_load_profile("pg_current", spec.tier, ds_dir)
            tun_res = _run_or_load_profile("pg_tuned", spec.tier, ds_dir)
            parity = compare_parity_snapshots(
                cur_res["parity_snapshot"],
                tun_res["parity_snapshot"],
                dataset_dir=ds_dir,
            )

            # Strip bulky parity snapshot & raw latencies from report.json (stored separately)
            cur_summary = {k: v for k, v in cur_res.items() if k not in ("parity_snapshot", "raw_latencies", "query_plans", "resource_samples", "manifest")}
            tun_summary = {k: v for k, v in tun_res.items() if k not in ("parity_snapshot", "raw_latencies", "query_plans", "resource_samples", "manifest")}
            all_wids = sorted(set(cur_summary["workloads"].keys()) | set(tun_summary["workloads"].keys()))
            workload_comparisons = {
                wid: classify_workload_comparison(
                    wid,
                    cur_summary["workloads"].get(wid, {}),
                    tun_summary["workloads"].get(wid, {}),
                )
                for wid in all_wids
            }

            tier_comparisons[spec.tier.value] = {
                "parity": parity,
                "pg_current": cur_summary,
                "pg_tuned": tun_summary,
                "workload_comparisons": workload_comparisons,
            }
            all_manifests[spec.tier.value] = {
                "pg_current": cur_res["manifest"],
                "pg_tuned": tun_res["manifest"],
            }
            all_plans[spec.tier.value] = {
                "pg_current": cur_res["query_plans"],
                "pg_tuned": tun_res["query_plans"],
            }
            all_resources[spec.tier.value] = {
                "pg_current": cur_res["resource_samples"],
                "pg_tuned": tun_res["resource_samples"],
            }
            all_raw_latencies[spec.tier.value] = {
                "pg_current": cur_res["raw_latencies"],
                "pg_tuned": tun_res["raw_latencies"],
            }
    finally:
        stop_profile_container("pg_current")
        stop_profile_container("pg_tuned")
        stop_profile_container("openfga")

    report_payload = {
        "host_environment": host_env,
        "run_id": run_id,
        "tiers": tier_comparisons,
    }
    md_report = render_comparison_markdown(
        run_id=run_id,
        tier_comparisons=tier_comparisons,
        host_env=host_env,
    )
    out_dir = write_benchmark_bundle(
        results_dir=_BENCH_ROOT / "results" / run_id,
        report_payload=report_payload,
        markdown_report=md_report,
        manifest_payload=all_manifests,
        query_plans=all_plans,
        resource_samples=all_resources,
        raw_latencies=all_raw_latencies,
    )
    print(f"Saved M6.8 Increment 2 benchmark bundle to: {out_dir}")


if __name__ == "__main__":
    main()
