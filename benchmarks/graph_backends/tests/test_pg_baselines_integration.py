"""Real PostgreSQL integration tests for M6.8 Increment 2 (``pg_current`` vs ``pg_tuned``).

Exercises real isolated Docker PostgreSQL 16 containers (``orbi-bench-pg-current`` on 54331,
``orbi-bench-pg-tuned`` on 54332) and real OpenFGA (``orbi-bench-openfga`` on 8082) against
the canonical ``S10K`` dataset:
- Manifest verification, streaming COPY load, row-count parity, and canonical ProjectionDigest parity.
- Exact semantic equivalence between ``pg_current`` and ``pg_tuned`` across standard, authorized
  (Phase A+B), and extended workloads.
- Tenant isolation, hub degree-cap truncation, cycle termination, mixed-visibility Phase B
  zero-permission-unioning, statement timeout enforcement, Workload D mutations, real EXPLAIN
  (ANALYZE, BUFFERS, FORMAT JSON) index-usage verification, and 1 Hz Docker resource monitoring.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from uuid import UUID

import psycopg
import pytest

from benchmarks.graph_backends.adapters.pg_current_adapter import (
    PostgresCurrentBenchmarkAdapter,
)
from benchmarks.graph_backends.adapters.pg_tuned_adapter import (
    PostgresTunedBenchmarkAdapter,
)
from benchmarks.graph_backends.contracts import (
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    supports_benchmark_extended_queries,
    validate_projection_absence_report,
)
from benchmarks.graph_backends.dataset.generator import (
    ORBI_BENCH_SEED,
    DatasetTier,
    generate_dataset,
)
from benchmarks.graph_backends.dataset.loader import (
    load_dataset_into_postgres,
    seed_openfga_for_dataset,
)
from benchmarks.graph_backends.workloads.resource_monitor import DockerResourceMonitor
from benchmarks.graph_backends.workloads.run_pg_baselines import (
    OPENFGA_BENCH_URL,
    OPENFGA_CONTAINER,
    PG_CURRENT_CONTAINER,
    PG_CURRENT_URL,
    PG_TUNED_CONTAINER,
    PG_TUNED_URL,
    start_profile_container,
    stop_profile_container,
)
from benchmarks.graph_backends.workloads.runner import run_single_client_workload
from benchmarks.graph_backends.workloads.suites import (
    build_query_workloads,
    collect_representative_query_plans,
    execute_authorized_graph_retrieval,
    load_workload_fixtures,
    verify_pg_semantic_parity,
)
from orbi.config import OrbiSettings
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod15_audit import AuditService

_BENCH_ROOT = Path(__file__).resolve().parents[1]


def _docker_available() -> bool:
    try:
        proc = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        return proc.returncode == 0
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="Docker daemon unavailable in current execution environment",
)


@pytest.fixture(scope="module")
def s10k_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    existing = _BENCH_ROOT / "datasets" / "S10K"
    if (existing / "manifest.json").is_file():
        return existing
    out = tmp_path_factory.mktemp("s10k_pg_int") / "S10K"
    generate_dataset(DatasetTier.S10K, out, seed=ORBI_BENCH_SEED)
    return out


@pytest.fixture(scope="module")
def pg_integration_env(s10k_dir: Path):
    """Spin up isolated bench PG containers + OpenFGA for correctness parity tests, then tear down."""
    start_profile_container("pg_current", PG_CURRENT_CONTAINER)
    start_profile_container("pg_tuned", PG_TUNED_CONTAINER)
    start_profile_container("openfga", OPENFGA_CONTAINER)

    load_cur = load_dataset_into_postgres(
        database_url=PG_CURRENT_URL,
        dataset_dir=s10k_dir,
        profile="pg_current",
        apply_tuned_indexes_sql=False,
        verify_digest=True,
    )
    load_tun = load_dataset_into_postgres(
        database_url=PG_TUNED_URL,
        dataset_dir=s10k_dir,
        profile="pg_tuned",
        apply_tuned_indexes_sql=True,
        verify_digest=True,
    )

    cur_adapter = PostgresCurrentBenchmarkAdapter(PG_CURRENT_URL, pool_min_size=2, pool_max_size=8)
    tun_adapter = PostgresTunedBenchmarkAdapter(PG_TUNED_URL, pool_min_size=2, pool_max_size=8)
    cur_adapter.open()
    tun_adapter.open()

    wq = load_workload_fixtures(s10k_dir)["workloads"]
    c_tenants = sorted(
        {q["tenant_id"] for q in wq["C_realistic_authorized_retrieval"]["mixed_visibility_retrieval"]}
    )

    def _mk_authz(adapter: PostgresCurrentBenchmarkAdapter) -> BranchAuthzFilter:
        svc = AuthorizationService(
            pools=adapter.pools,
            client=OpenFGAClient(base_url=OPENFGA_BENCH_URL, timeout_seconds=10.0),
            store_name=f"orbi_int_{adapter.backend_id}",
            audit_service=AuditService(adapter.pools),
        )
        seed_openfga_for_dataset(authz_service=svc, dataset_dir=s10k_dir, tenant_ids=c_tenants)
        return BranchAuthzFilter(adapter.pools, authz_service=svc)

    authz_cur = _mk_authz(cur_adapter)
    authz_tun = _mk_authz(tun_adapter)

    try:
        yield {
            "s10k_dir": s10k_dir,
            "load_cur": load_cur,
            "load_tun": load_tun,
            "cur": cur_adapter,
            "tun": tun_adapter,
            "authz_cur": authz_cur,
            "authz_tun": authz_tun,
        }
    finally:
        cur_adapter.close()
        tun_adapter.close()
        stop_profile_container("pg_current")
        stop_profile_container("pg_tuned")
        stop_profile_container("openfga")


def test_loading_row_counts_digest_parity_and_effective_settings(pg_integration_env: dict) -> None:
    load_cur = pg_integration_env["load_cur"]
    load_tun = pg_integration_env["load_tun"]
    cur = pg_integration_env["cur"]
    tun = pg_integration_env["tun"]

    assert load_cur.row_counts_matched is True
    assert load_tun.row_counts_matched is True
    assert load_cur.row_counts == load_tun.row_counts
    assert load_cur.digest_matched is True
    assert load_tun.digest_matched is True
    assert load_cur.digest_sha256 == load_tun.digest_sha256
    # Matches Increment 1 InMemoryDerivedGraphAdapter canonical S10K digest bit-for-bit!
    assert load_cur.digest_sha256 == "dfdef20a0d81297c9b6f62b0205f99f6f84464df4e5697b56241e66ed2d4dcdc"

    assert load_cur.index_build_seconds == 0.0
    assert load_tun.index_build_seconds > 0.0

    # Port compatibility
    assert isinstance(cur.query_port, KnowledgeGraphQueryPort)
    assert isinstance(tun.query_port, KnowledgeGraphQueryPort)
    assert supports_benchmark_extended_queries(cur) is True
    assert supports_benchmark_extended_queries(tun) is True

    # Effective PG settings confirm pg_current is untuned and pg_tuned applies M6.8 §4.2.D settings
    s_cur = cur.introspect_settings()
    s_tun = tun.introspect_settings()
    assert s_cur["shared_buffers"] == "128MB"
    assert s_tun["shared_buffers"] == "1GB"
    assert s_tun["effective_cache_size"] == "3GB"
    assert s_tun["work_mem"] == "32MB"
    assert s_tun["maintenance_work_mem"] == "512MB"
    assert s_tun["random_page_cost"] == "1.1"
    assert s_tun["max_connections"] == "100"
    assert s_cur["statement_timeout"] == "5s"
    assert s_tun["statement_timeout"] == "5s"


def test_exact_semantic_parity_standard_authorized_and_extended_queries(
    pg_integration_env: dict,
) -> None:
    parity = verify_pg_semantic_parity(
        pg_current=pg_integration_env["cur"],
        pg_tuned=pg_integration_env["tun"],
        dataset_dir=pg_integration_env["s10k_dir"],
        authz_filter_current=pg_integration_env["authz_cur"],
        authz_filter_tuned=pg_integration_env["authz_tun"],
        max_samples_per_workload=10,
    )
    assert parity["production_port_parity_ok"] is True, f"Standard parity failed: {parity}"
    assert parity["extended_query_parity_ok"] is True, f"Extended parity failed: {parity}"
    assert parity["overall_parity_ok"] is True


def test_tenant_isolation_hub_degree_cap_cycles_and_zero_permission_unioning(
    pg_integration_env: dict,
) -> None:
    s10k_dir = pg_integration_env["s10k_dir"]
    tun: PostgresTunedBenchmarkAdapter = pg_integration_env["tun"]
    authz_tun: BranchAuthzFilter = pg_integration_env["authz_tun"]
    wq = load_workload_fixtures(s10k_dir)["workloads"]

    # 1. Tenant isolation: querying Tenant 0's hub inside Tenant 4 returns zero edges/entities.
    t0_id = UUID(wq["A_seed_entity_lookup"]["tenant_skewed_lookup"]["whale_tenant_id"])
    t4_id = UUID(wq["A_seed_entity_lookup"]["tenant_skewed_lookup"]["small_tenant_id"])
    hub_eid = wq["B_graph_traversal"]["high_degree_hub_traversal"][0]["seed_entity_ids"][0]

    cross_sub = tun.query_port.traverse_subgraph(
        tenant_id=t4_id,
        query=GraphTraversalQuery(seed_entity_ids=(hub_eid,), max_hops=2),
    )
    assert cross_sub.entities == ()
    assert cross_sub.edges == ()

    # 2. High-degree hub truncation & bounded traversal
    hub_sub = tun.query_port.traverse_subgraph(
        tenant_id=t0_id,
        query=GraphTraversalQuery(
            seed_entity_ids=(hub_eid,),
            max_hops=2,
            max_degree_per_node=64,
            max_edges=256,
        ),
    )
    assert hub_sub.truncated is True
    assert len(hub_sub.edges) <= 256
    assert all(e.tenant_id == t0_id for e in hub_sub.entities)
    assert all(ed.tenant_id == t0_id for ed in hub_sub.edges)

    # 3. 4-hop cycle termination
    q4 = wq["B_graph_traversal"]["four_hop_traversal"][0]
    cyc_sub = tun.query_port.traverse_subgraph(
        tenant_id=UUID(q4["tenant_id"]),
        query=GraphTraversalQuery(
            seed_entity_ids=tuple(q4["seed_entity_ids"]),
            max_hops=4,
            max_degree_per_node=32,
            max_edges=512,
        ),
    )
    assert len(cyc_sub.edges) <= 512

    # 4. Mixed-visibility Phase B authorization: non-owner MEMBER must NEVER see OWNER's private units.
    c_items = wq["C_realistic_authorized_retrieval"]["mixed_visibility_retrieval"]
    member_q = next(q for q in c_items if q["actor_role"] == "MEMBER")
    member_tid = UUID(member_q["tenant_id"])
    member_principal = member_q["actor_principal"]

    auth_res = execute_authorized_graph_retrieval(
        query_port=tun.query_port,
        authz_filter=authz_tun,
        auth_ctx=MemoryAuthContext(
            tenant_id=member_tid,
            actor_user_id=UUID(member_q["actor_user_id"]),
            actor_principal=member_principal,
        ),
        terms=member_q["terms"],
        explicit_entity_ids=member_q["seed_entity_ids"],
        max_hops=int(member_q["max_hops"]),
    )
    assert auth_res.failed_closed is False
    # Verify every authorized memory_unit_id returned to MEMBER is NOT another user's private_user unit.
    auth_unit_ids: set[UUID] = set()
    for ent in auth_res.entities:
        auth_unit_ids.update(ent.source_memory_unit_ids)
    for ed in auth_res.edges:
        auth_unit_ids.update(ed.source_memory_unit_ids)
    if auth_unit_ids:
        with tun.pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT memory_unit_id, visibility_scope, owner_principal
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (member_tid, list(auth_unit_ids)),
            ).fetchall()
        for r in rows:
            if r["visibility_scope"] == "private_user":
                assert r["owner_principal"] == member_principal, (
                    f"Private leakage detected for MEMBER: {r}"
                )


def test_explain_analyze_confirms_tuned_index_usage_and_sql_degree_cap(
    pg_integration_env: dict,
) -> None:
    s10k_dir = pg_integration_env["s10k_dir"]
    cur: PostgresCurrentBenchmarkAdapter = pg_integration_env["cur"]
    tun: PostgresTunedBenchmarkAdapter = pg_integration_env["tun"]

    cur_plans = collect_representative_query_plans(cur, s10k_dir)
    tun_plans = collect_representative_query_plans(tun, s10k_dir)

    # Seed lookup plans on pg_tuned must use pg_trgm GIN indexes on selective entity/label lookups!
    assert any(
        ("idx_bench_entities_" in idx or "idx_memory_entities_" in idx)
        for idx in tun_plans["W-A2_seed_entities_selective"]["indexes_used"]
    ), f"pg_tuned selective entity lookup did not use trgm index: {tun_plans['W-A2_seed_entities_selective']}"
    assert any(
        (
            "idx_bench_assertions_label_trgm" in idx
            or "idx_memory_entity_assertions_label_trgm" in idx
        )
        for idx in tun_plans["W-A2_seed_label"]["indexes_used"]
    ), f"pg_tuned W-A2_seed_label did not use label trgm index: {tun_plans['W-A2_seed_label']}"
    assert tun_plans["W-A2_seed_entities"]["seq_scans"] == []
    assert tun_plans["W-A2_seed_label"]["seq_scans"] == []

    # Hub hop-1 on pg_tuned must use covering indexes AND cap returned rows at <= 65 (not full 313 hub!)
    hub_lat = tun_plans["W-B6_hub_lateral_hop1"]
    assert any(
        ("idx_bench_edges_" in idx or "idx_memory_edges_" in idx)
        for idx in hub_lat["indexes_used"]
    ), f"pg_tuned W-B6 hub did not use covering edge index: {hub_lat}"
    assert hub_lat["root_actual_rows"] <= 65
    # Contrast with pg_current returning full unbounded hub degree (> 150 rows)
    assert cur_plans["W-B6_hub_hop1_unbounded"]["root_actual_rows"] >= 150


def test_workload_d_mutations_timeout_and_resource_monitor_on_real_pg(
    pg_integration_env: dict,
) -> None:
    s10k_dir = pg_integration_env["s10k_dir"]
    tun: PostgresTunedBenchmarkAdapter = pg_integration_env["tun"]
    workloads = build_query_workloads(adapter=tun, dataset_dir=s10k_dir)

    # Execute 2 iterations of every Workload D scenario (W-D1..W-D5)
    for wid in ("W-D1", "W-D2", "W-D3", "W-D4", "W-D5"):
        rec = run_single_client_workload(workloads[wid], num_queries=2)
        assert rec.status == "OK", f"{wid} failed: {rec.error_samples}"

    # Verify statement_timeout enforces cancellation cleanly
    with tun.pools.memory_connection() as conn:
        conn.execute("SET LOCAL statement_timeout = '50ms'")
        with pytest.raises(psycopg.errors.QueryCanceled):
            conn.execute("SELECT pg_sleep(0.5)")
        conn.rollback()

    # Verify real 1 Hz DockerResourceMonitor collects valid CPU/RSS from bench-pg-tuned
    mon = DockerResourceMonitor(PG_TUNED_CONTAINER, interval_seconds=0.5)
    mon.start()
    import time

    time.sleep(1.2)
    summary = mon.stop()
    assert summary.available is True, f"Resource monitor failed: {summary.unavailable_reason}"
    assert summary.sample_count >= 1
    assert summary.mem_rss_peak_mib is not None and summary.mem_rss_peak_mib > 0


def test_independent_wc3_oracle_matches_pg_current_and_pg_tuned_on_s10k(
    pg_integration_env: dict,
) -> None:
    import json

    from benchmarks.graph_backends.contracts import EntityPathQuery
    from benchmarks.graph_backends.workloads.run_pg_baselines import compare_parity_snapshots
    from benchmarks.graph_backends.workloads.suites import canonicalize_path_result
    from benchmarks.graph_backends.workloads.wc3_oracle import CanonicalDatasetPathOracle

    s10k_dir: Path = pg_integration_env["s10k_dir"]
    cur: PostgresCurrentBenchmarkAdapter = pg_integration_env["cur"]
    tun: PostgresTunedBenchmarkAdapter = pg_integration_env["tun"]
    wq = load_workload_fixtures(s10k_dir)["workloads"]
    c3_queries = wq["C_realistic_authorized_retrieval"]["path_exploration_retrieval"]

    oracle = CanonicalDatasetPathOracle(s10k_dir)
    ext_cur = cur.extended_query_view()
    ext_tun = tun.extended_query_view()

    tun_snap: dict[str, dict] = {}
    for q in c3_queries:
        tid = UUID(q["tenant_id"])
        epq = EntityPathQuery(
            source_entity_id=q["source_entity_id"],
            target_entity_id=q["target_entity_id"],
            max_hops=int(q["max_hops"]),
            max_paths=int(q["max_paths"]),
            allowed_predicates=tuple(q.get("allowed_predicates", ())),
        )
        ores, oms, err = oracle.find_paths_between_entities(tenant_id=tid, query=epq)
        assert err is None and ores is not None
        assert oms >= 0.0

        cres = ext_cur.find_paths_between_entities(tenant_id=tid, query=epq)
        tres = ext_tun.find_paths_between_entities(tenant_id=tid, query=epq)

        o_canon = canonicalize_path_result(ores)
        c_canon = canonicalize_path_result(cres)
        t_canon = canonicalize_path_result(tres)
        assert json.dumps(o_canon, sort_keys=True) == json.dumps(c_canon, sort_keys=True)
        assert json.dumps(o_canon, sort_keys=True) == json.dumps(t_canon, sort_keys=True)
        tun_snap[q["query_id"]] = t_canon

    # Simulate pg_current timeout on C_path_000 and verify compare_parity_snapshots resolves it via oracle.
    sim_cur_snap = {
        c3_queries[0]["query_id"]: {"_parity_error": "QueryCanceled: statement timeout"},
        **{q["query_id"]: tun_snap[q["query_id"]] for q in c3_queries[1:]},
    }
    parity = compare_parity_snapshots(
        {"W-C3": sim_cur_snap},
        {"W-C3": tun_snap},
        dataset_dir=s10k_dir,
    )
    assert parity["extended_query_parity_ok"] is True
    assert parity["independent_wc3_oracle"] is not None
    assert parity["independent_wc3_oracle"]["queries_verified_by_oracle"] == 1
    assert parity["workloads"][0]["passed_via_independent_oracle"] == 1
    assert parity["workloads"][0]["unverified"] == 0


def test_adversarial_hub_multi_source_self_loop_cross_tenant_and_bridge_isolation(
    pg_integration_env: dict,
) -> None:
    """Adversarial SQL & provenance parity test on real PostgreSQL + OpenFGA.

    Seeds an isolated synthetic fixture into both pg_current and pg_tuned with:
    - High-degree hub (25 neighbors > max_degree_per_node=6) with 2 independent provenance sources per edge
    - Self-loop on the hub (testing LATERAL UNION ALL deduplication & W-C3 simple-path exclusion)
    - Directed cycle (hub -> cyc_a -> cyc_b -> hub)
    - 20 parallel predicates between hub and a neighbor (exercising >=18 parallel-edge hop-2 fallback)
    - Cross-tenant edges reusing the exact same entity_id strings in a second tenant
    - Unauthorized intermediate bridge node (shared edges through a PRIVATE_USER-only bridge entity)
    """
    import json
    from datetime import datetime, timezone
    from uuid import uuid5

    from benchmarks.graph_backends.contracts import (
        EntityPathQuery,
        ExtendedGraphTraversalQuery,
        ProjectedEdgeSource,
        ProjectedEntityAssertion,
        ProjectedUnitSnapshot,
        TraversalDirection,
    )
    from benchmarks.graph_backends.workloads.suites import (
        canonicalize_authorized_result,
        canonicalize_path_result,
        canonicalize_subgraph,
    )
    from orbi.modules.mod09_authz import format_ref
    from orbi.modules.mod09_authz.client import TupleKey
    from orbi.modules.mod10_memory.models import DeletionState, MemoryAuthContext

    cur: PostgresCurrentBenchmarkAdapter = pg_integration_env["cur"]
    tun: PostgresTunedBenchmarkAdapter = pg_integration_env["tun"]
    authz_cur: BranchAuthzFilter = pg_integration_env["authz_cur"]
    authz_tun: BranchAuthzFilter = pg_integration_env["authz_tun"]
    wq = load_workload_fixtures(pg_integration_env["s10k_dir"])["workloads"]

    # Reuse two existing tenants & OWNER/MEMBER actors from S10K fixtures
    vis_list = wq["C_realistic_authorized_retrieval"]["mixed_visibility_retrieval"]
    t0_owner = next(q for q in vis_list if q["actor_role"] == "OWNER")
    t0_member = next(
        q for q in vis_list if q["tenant_id"] == t0_owner["tenant_id"] and q["actor_role"] == "MEMBER"
    )
    t1_owner = next(
        q for q in vis_list if q["tenant_id"] != t0_owner["tenant_id"] and q["actor_role"] == "OWNER"
    )

    tid_a = UUID(t0_owner["tenant_id"])
    owner_a = UUID(t0_owner["actor_user_id"])
    member_a = UUID(t0_member["actor_user_id"])
    tid_b = UUID(t1_owner["tenant_id"])
    owner_b = UUID(t1_owner["actor_user_id"])

    ns = UUID("99999999-1111-2222-3333-444444444444")
    u_shared_1 = uuid5(ns, "u_shared_1")
    u_shared_2 = uuid5(ns, "u_shared_2")
    u_private_bridge = uuid5(ns, "u_private_bridge")
    u_tenant_b = uuid5(ns, "u_tenant_b")
    created_units: list[tuple[UUID, UUID]] = [
        (tid_a, u_shared_1),
        (tid_a, u_shared_2),
        (tid_a, u_private_bridge),
        (tid_b, u_tenant_b),
    ]

    hub = "person:adv_hub_001"
    par_nbr = "project:adv_par_nbr"
    par_hop2 = "artifact:adv_par_hop2"
    cyc_a = "event:adv_cyc_a"
    cyc_b = "event:adv_cyc_b"
    bridge_priv = "topic:adv_priv_bridge"
    beyond_bridge = "goal:adv_beyond_bridge"
    spokes = [f"artifact:adv_spoke_{i:02d}" for i in range(25)]

    t_valid_early = datetime(2025, 1, 1, tzinfo=timezone.utc)
    t_valid_mid = datetime(2025, 6, 1, tzinfo=timezone.utc)
    t_valid_late = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _ent(eid: str, uid: UUID, label: str) -> ProjectedEntityAssertion:
        et = eid.split(":", 1)[0]
        ck = eid.replace(":", "_")
        return ProjectedEntityAssertion(
            entity_id=eid,
            entity_type=et,
            canonical_key=ck,
            memory_unit_id=uid,
            label=label,
            attributes={"adv": True},
            asserted_entity_type=et,
            asserted_canonical_key=ck,
        )

    # Deterministic edge UUIDs crafted so e_self_loop and e_cyc_1 are ALWAYS within hub's top-6
    # ORDER BY edge_id ASC window (guaranteed to exercise self-loop dedup + multi-source under degree cap!).
    e_self_loop_id = UUID("00000000-0000-4000-8000-000000000001")
    e_cyc_1_id = UUID("00000000-0000-4000-8000-000000000002")
    e_cyc_2_id = UUID("00000000-0000-4000-8000-000000000003")
    e_cyc_3_id = UUID("00000000-0000-4000-8000-000000000004")
    e_par_hop2_id = UUID("00000000-0000-4000-8000-000000000005")
    e_bridge_in_id = UUID("00000000-0000-4000-8000-000000000006")
    e_bridge_out_id = UUID("00000000-0000-4000-8000-000000000007")

    # Unit 1 (SHARED_TENANT): hub + 25 spokes + self-loop + cycle + 20 parallel predicates + hop-2 edge
    u1_entities = [
        _ent(hub, u_shared_1, "AdvHub Shared One"),
        _ent(par_nbr, u_shared_1, "AdvParNbr"),
        _ent(par_hop2, u_shared_1, "AdvParHop2"),
        _ent(cyc_a, u_shared_1, "AdvCycA"),
        _ent(cyc_b, u_shared_1, "AdvCycB"),
        _ent(beyond_bridge, u_shared_1, "AdvBeyondBridge"),
        *[_ent(s, u_shared_1, f"AdvSpoke {i}") for i, s in enumerate(spokes)],
    ]
    u1_edges: list[ProjectedEdgeSource] = [
        # Self-loop on hub
        ProjectedEdgeSource(
            edge_id=e_self_loop_id,
            from_entity_id=hub,
            predicate="references",
            to_entity_id=hub,
            memory_unit_id=u_shared_1,
            attributes={"kind": "self_loop"},
            valid_from=t_valid_early,
        ),
        # Directed cycle: hub -> cyc_a -> cyc_b -> hub
        ProjectedEdgeSource(
            edge_id=e_cyc_1_id,
            from_entity_id=hub,
            predicate="depends_on",
            to_entity_id=cyc_a,
            memory_unit_id=u_shared_1,
            attributes={"src": 1},
            valid_from=t_valid_early,
            valid_to=t_valid_mid,
        ),
        ProjectedEdgeSource(
            edge_id=e_cyc_2_id,
            from_entity_id=cyc_a,
            predicate="depends_on",
            to_entity_id=cyc_b,
            memory_unit_id=u_shared_1,
            attributes={"src": 1},
            valid_from=t_valid_early,
        ),
        ProjectedEdgeSource(
            edge_id=e_cyc_3_id,
            from_entity_id=cyc_b,
            predicate="depends_on",
            to_entity_id=hub,
            memory_unit_id=u_shared_1,
            attributes={"src": 1},
            valid_from=t_valid_early,
        ),
        # Hop-2 target off par_nbr (must NOT be dropped even with 20 parallel predicates hub->par_nbr!)
        ProjectedEdgeSource(
            edge_id=e_par_hop2_id,
            from_entity_id=par_nbr,
            predicate="affects",
            to_entity_id=par_hop2,
            memory_unit_id=u_shared_1,
            attributes={"src": 1},
            valid_from=t_valid_early,
        ),
    ]
    # 20 distinct parallel predicates between hub and par_nbr
    for p_i in range(20):
        u1_edges.append(
            ProjectedEdgeSource(
                edge_id=UUID(f"00000000-0000-4000-8000-0000000001{p_i:02d}"),
                from_entity_id=hub,
                predicate=f"adv_pred_{p_i:02d}",
                to_entity_id=par_nbr,
                memory_unit_id=u_shared_1,
                attributes={"par_idx": p_i},
                valid_from=t_valid_early,
            )
        )
    # 25 spokes off hub
    for s_i, s_eid in enumerate(spokes):
        u1_edges.append(
            ProjectedEdgeSource(
                edge_id=UUID(f"00000000-0000-4000-8000-0000000002{s_i:02d}"),
                from_entity_id=hub,
                predicate="references",
                to_entity_id=s_eid,
                memory_unit_id=u_shared_1,
                attributes={"spoke": s_i, "src": 1},
                valid_from=t_valid_early,
            )
        )

    snap_u1 = ProjectedUnitSnapshot(
        tenant_id=tid_a,
        memory_unit_id=u_shared_1,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=tuple(u1_entities),
        edges=tuple(u1_edges),
    )

    # Unit 2 (SHARED_TENANT): independent second provenance source on SAME logical edge_ids!
    u2_edges = [
        ProjectedEdgeSource(
            edge_id=e_cyc_1_id,
            from_entity_id=hub,
            predicate="depends_on",
            to_entity_id=cyc_a,
            memory_unit_id=u_shared_2,
            attributes={"src": 2},
            valid_from=t_valid_mid,
            valid_to=t_valid_late,
        ),
        *[
            ProjectedEdgeSource(
                edge_id=UUID(f"00000000-0000-4000-8000-0000000002{s_i:02d}"),
                from_entity_id=hub,
                predicate="references",
                to_entity_id=spokes[s_i],
                memory_unit_id=u_shared_2,
                attributes={"spoke": s_i, "src": 2},
                valid_from=t_valid_early,
            )
            for s_i in range(5)
        ],
    ]
    snap_u2 = ProjectedUnitSnapshot(
        tenant_id=tid_a,
        memory_unit_id=u_shared_2,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(_ent(hub, u_shared_2, "AdvHub Shared Two"),),
        edges=tuple(u2_edges),
    )

    # Unit 3 (PRIVATE_USER owned by OWNER_A only): bridge edges hub -> bridge_priv -> beyond_bridge
    snap_u3 = ProjectedUnitSnapshot(
        tenant_id=tid_a,
        memory_unit_id=u_private_bridge,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(_ent(bridge_priv, u_private_bridge, "AdvSecretBridge"),),
        edges=(
            ProjectedEdgeSource(
                edge_id=e_bridge_in_id,
                from_entity_id=hub,
                predicate="affects",
                to_entity_id=bridge_priv,
                memory_unit_id=u_private_bridge,
                attributes={"secret": True},
                valid_from=t_valid_early,
            ),
            ProjectedEdgeSource(
                edge_id=e_bridge_out_id,
                from_entity_id=bridge_priv,
                predicate="affects",
                to_entity_id=beyond_bridge,
                memory_unit_id=u_private_bridge,
                attributes={"secret": True},
                valid_from=t_valid_early,
            ),
        ),
    )

    # Unit 4 (Tenant B): IDENTICAL entity_id strings as Tenant A (`hub`, `cyc_a`, `cyc_b`)!
    snap_tb = ProjectedUnitSnapshot(
        tenant_id=tid_b,
        memory_unit_id=u_tenant_b,
        source_version=1,
        deletion_state=DeletionState.ACTIVE.value,
        is_retired=False,
        entities=(
            _ent(hub, u_tenant_b, "TenantB Clashing Hub"),
            _ent(cyc_a, u_tenant_b, "TenantB Clashing CycA"),
        ),
        edges=(
            ProjectedEdgeSource(
                edge_id=UUID("00000000-0000-4000-8000-000000000999"),
                from_entity_id=hub,
                predicate="references",
                to_entity_id=cyc_a,
                memory_unit_id=u_tenant_b,
                attributes={"tenant": "B"},
                valid_from=t_valid_early,
            ),
        ),
    )

    def _seed_exact_snapshot(
        adapter: PostgresCurrentBenchmarkAdapter,
        snapshot: ProjectedUnitSnapshot,
        owner_user_id: UUID,
        visibility_scope: str,
    ) -> None:
        """Persist snapshot with exact deterministic edge_ids identical across both PG instances."""
        from orbi.modules.mod10_memory.ports import ORBI_ASSERTION_META_KEY

        sharing_basis = "tenant_shared" if visibility_scope == "shared_tenant" else None
        with adapter.pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    visibility_scope, sharing_basis, is_sensitive, content, summary,
                    content_hash, source_provenance, trust_tier, confidence,
                    resolution_origin, valid_from, recorded_from, recorded_to,
                    deletion_state, source_version, sync_state, embedding_sync_state
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, FALSE, NULL, NULL, %s, NULL,
                    'user_explicit', 0.9, 'CREATE', now(), now(), NULL,
                    'ACTIVE', 1, 'SYNCED', 'INDEXED'
                )
                ON CONFLICT (memory_unit_id) DO NOTHING
                """,
                (
                    snapshot.memory_unit_id,
                    snapshot.tenant_id,
                    owner_user_id,
                    f"user:{owner_user_id}",
                    visibility_scope,
                    sharing_basis,
                    f"adv-{snapshot.memory_unit_id.hex}",
                ),
            )
            for ent in snapshot.entities:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entities (
                        tenant_id, entity_id, entity_type, canonical_key
                    ) VALUES (%s, %s, %s, %s)
                    ON CONFLICT (tenant_id, entity_id) DO NOTHING
                    """,
                    (snapshot.tenant_id, ent.entity_id, ent.entity_type, ent.canonical_key),
                )
                attrs = dict(ent.attributes)
                attrs[ORBI_ASSERTION_META_KEY] = {
                    "entity_type": ent.asserted_entity_type,
                    "canonical_key": ent.asserted_canonical_key,
                }
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entity_assertions (
                        assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes
                    ) VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                    ON CONFLICT (tenant_id, entity_id, memory_unit_id) DO NOTHING
                    """,
                    (
                        uuid5(ns, f"a:{snapshot.tenant_id}:{ent.entity_id}:{ent.memory_unit_id}"),
                        snapshot.tenant_id,
                        ent.entity_id,
                        ent.memory_unit_id,
                        ent.label,
                        json.dumps(attrs, sort_keys=True),
                    ),
                )
            for ed in snapshot.edges:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_edges (
                        edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (tenant_id, from_entity_id, predicate, to_entity_id) DO NOTHING
                    """,
                    (ed.edge_id, snapshot.tenant_id, ed.from_entity_id, ed.predicate, ed.to_entity_id),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_edge_sources (
                        tenant_id, edge_id, memory_unit_id, attributes, valid_from, valid_to
                    ) VALUES (%s, %s, %s, %s::jsonb, %s, %s)
                    ON CONFLICT (edge_id, memory_unit_id) DO NOTHING
                    """,
                    (
                        snapshot.tenant_id,
                        ed.edge_id,
                        ed.memory_unit_id,
                        json.dumps(dict(ed.attributes), sort_keys=True),
                        ed.valid_from,
                        ed.valid_to,
                    ),
                )
            conn.commit()

    try:
        # Insert identical adversarial fixture (exact same edge_ids!) into BOTH pg_current and pg_tuned
        for adapter, authz in ((cur, authz_cur), (tun, authz_tun)):
            _seed_exact_snapshot(adapter, snap_u1, owner_a, "shared_tenant")
            _seed_exact_snapshot(adapter, snap_u2, owner_a, "shared_tenant")
            _seed_exact_snapshot(adapter, snap_u3, owner_a, "private_user")
            _seed_exact_snapshot(adapter, snap_tb, owner_b, "shared_tenant")

            # Register OpenFGA tuples for u_shared_1, u_shared_2 (shared), u_private_bridge (private)
            t_ref_a = format_ref("tenant", str(tid_a))
            u_ref_oa = format_ref("user", str(owner_a))
            tuples = [
                TupleKey(user=t_ref_a, relation="tenant", object=format_ref("memory_unit", str(u_shared_1))),
                TupleKey(user=u_ref_oa, relation="owner_principal", object=format_ref("memory_unit", str(u_shared_1))),
                TupleKey(user=t_ref_a, relation="shared_tenant", object=format_ref("memory_unit", str(u_shared_1))),
                TupleKey(user=t_ref_a, relation="tenant", object=format_ref("memory_unit", str(u_shared_2))),
                TupleKey(user=u_ref_oa, relation="owner_principal", object=format_ref("memory_unit", str(u_shared_2))),
                TupleKey(user=t_ref_a, relation="shared_tenant", object=format_ref("memory_unit", str(u_shared_2))),
                TupleKey(user=t_ref_a, relation="tenant", object=format_ref("memory_unit", str(u_private_bridge))),
                TupleKey(user=u_ref_oa, relation="owner_principal", object=format_ref("memory_unit", str(u_private_bridge))),
            ]
            authz._authz_service.register_entity_tuples(writes=tuples)

        # 1. Hub degree-cap + self-loop + multi-source provenance parity (max_degree_per_node=6)
        q_hub = GraphTraversalQuery(
            seed_entity_ids=(hub,), max_hops=2, max_degree_per_node=6, max_edges=128
        )
        sub_cur = cur.query_port.traverse_subgraph(tenant_id=tid_a, query=q_hub)
        sub_tun = tun.query_port.traverse_subgraph(tenant_id=tid_a, query=q_hub)
        assert sub_cur.truncated is True
        assert sub_tun.truncated is True
        assert json.dumps(canonicalize_subgraph(sub_cur), sort_keys=True) == json.dumps(
            canonicalize_subgraph(sub_tun), sort_keys=True
        )
        # Verify multi-source provenance NOT collapsed on (hub, depends_on, cyc_a) or shared spokes
        q_full = GraphTraversalQuery(
            seed_entity_ids=(hub,), max_hops=2, max_degree_per_node=64, max_edges=256
        )
        full_cur = cur.query_port.traverse_subgraph(tenant_id=tid_a, query=q_full)
        full_tun = tun.query_port.traverse_subgraph(tenant_id=tid_a, query=q_full)
        assert json.dumps(canonicalize_subgraph(full_cur), sort_keys=True) == json.dumps(
            canonicalize_subgraph(full_tun), sort_keys=True
        )
        cyc1_edges = [
            e for e in full_tun.edges if e.from_entity_id == hub and e.to_entity_id == cyc_a
        ]
        assert len(cyc1_edges) == 1
        assert {s.memory_unit_id for s in cyc1_edges[0].sources} == {u_shared_1, u_shared_2}
        # Verify >=18 parallel predicates guard did NOT drop hop-2 edge (par_nbr -> par_hop2)!
        assert any(
            e.from_entity_id == par_nbr and e.to_entity_id == par_hop2 for e in full_tun.edges
        )
        # Verify ZERO Tenant B unit IDs leaked into Tenant A subgraph despite identical entity_ids!
        for e in full_tun.edges:
            assert all(s.memory_unit_id != u_tenant_b for s in e.sources)
        for ent in full_tun.entities:
            assert all(a.memory_unit_id != u_tenant_b for a in ent.assertions)

        # 2. W-C3 simple-path check with self-loop on src & directed cycle:
        #    MUST NOT emit non-simple path [hub, hub, cyc_a] or revisit nodes!
        q_path = EntityPathQuery(
            source_entity_id=hub, target_entity_id=cyc_b, max_hops=4, max_paths=32
        )
        p_cur = cur.extended_query_view().find_paths_between_entities(tenant_id=tid_a, query=q_path)
        p_tun = tun.extended_query_view().find_paths_between_entities(tenant_id=tid_a, query=q_path)
        assert json.dumps(canonicalize_path_result(p_cur), sort_keys=True) == json.dumps(
            canonicalize_path_result(p_tun), sort_keys=True
        )
        assert len(p_tun.paths) == 1
        assert [e.from_entity_id for e in p_tun.paths[0]] == [hub, cyc_a]
        assert [e.to_entity_id for e in p_tun.paths[0]] == [cyc_a, cyc_b]

        # 3. Directional + temporal extended traversal parity (valid_at between early & mid vs mid & late)
        for direction in (TraversalDirection.OUTBOUND, TraversalDirection.INBOUND, TraversalDirection.BOTH):
            q_ext = ExtendedGraphTraversalQuery(
                seed_entity_ids=(hub,),
                max_hops=2,
                max_degree_per_node=6,
                max_edges=128,
                direction=direction,
                allowed_predicates=("depends_on", "references"),
                valid_at=datetime(2025, 3, 1, tzinfo=timezone.utc),
            )
            ec = cur.extended_query_view().traverse_subgraph_extended(tenant_id=tid_a, query=q_ext)
            et = tun.extended_query_view().traverse_subgraph_extended(tenant_id=tid_a, query=q_ext)
            assert json.dumps(canonicalize_subgraph(ec), sort_keys=True) == json.dumps(
                canonicalize_subgraph(et), sort_keys=True
            )

        # 4. Unauthorized intermediate bridge isolation (Phase B via real BranchAuthzFilter + OpenFGA):
        #    MEMBER must NEVER traverse through PRIVATE_USER bridge_priv to reach beyond_bridge!
        member_ctx = MemoryAuthContext(
            tenant_id=tid_a,
            actor_user_id=member_a,
            actor_principal=t0_member["actor_principal"],
        )
        res_cur = execute_authorized_graph_retrieval(
            query_port=cur.query_port,
            authz_filter=authz_cur,
            auth_ctx=member_ctx,
            terms=(),
            explicit_entity_ids=(hub,),
            max_hops=2,
            max_degree_per_node=64,
            max_edges=256,
        )
        res_tun = execute_authorized_graph_retrieval(
            query_port=tun.query_port,
            authz_filter=authz_tun,
            auth_ctx=member_ctx,
            terms=(),
            explicit_entity_ids=(hub,),
            max_hops=2,
            max_degree_per_node=64,
            max_edges=256,
        )
        assert res_cur.failed_closed is False and res_tun.failed_closed is False
        assert json.dumps(canonicalize_authorized_result(res_cur), sort_keys=True) == json.dumps(
            canonicalize_authorized_result(res_tun), sort_keys=True
        )
        # Neither bridge_priv nor beyond_bridge may appear in MEMBER's authorized entities or paths!
        member_eids = {e.entity_id for e in res_tun.entities}
        assert bridge_priv not in member_eids
        assert beyond_bridge not in member_eids
        for path in res_tun.paths:
            for edge in path.edges:
                assert edge.from_entity_id != bridge_priv and edge.to_entity_id != bridge_priv
    finally:
        # Clean up adversarial units cleanly from both profiles
        for adapter in (cur, tun):
            for tid, uid in created_units:
                try:
                    adapter.delete_authoritative_unit(
                        tenant_id=tid, memory_unit_id=uid, source_version=99
                    )
                except Exception:
                    pass
