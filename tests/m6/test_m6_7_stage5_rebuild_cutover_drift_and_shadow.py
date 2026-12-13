"""M6.7 Stage 5: Projection Lifecycle, Resumable Rebuild, Atomic Cutover, Drift Audit & Shadow Query Tests.

Real PostgreSQL + OpenFGA integration, crash-recovery, and concurrency tests covering:
- Increment 1: Migration 0016 upgrade/downgrade/upgrade, shared global platform-operator authorization,
  ProjectionLifecycleService (register, duplicate guard, promote, drain, rollback, sealed/decommissioned rejection).
- Increment 2: ProjectionRebuildCoordinator (monotonic generation allocation, Barrier A/C, resumable keyset
  snapshotting, lease-token fencing, F1 producer-vs-cutover race, F2 EPQ post-cutover arrival, F3 out-of-order
  event_seq, crash-resume at 50% under concurrent mutations/deletions, DLQ cutover block, G_old deletion barrier,
  multi-connection deadlock-free concurrency).
- Increment 3: ProjectionDriftAuditor (Priority-0 tombstone leak detection + GRAPH_DELETE enqueue, digest
  parity mismatch detection, zero authoritative PG mutation), ShadowGraphQueryAdapter (default OFF,
  timeout/failure isolation, identical Phase B authz, zero plaintext, shadow tombstone leak alert),
  and OrbiRuntimeContainer wiring.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    DeletionState,
    GlobalProjectionOperatorCapabilityIssuer,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphProjectionDecommissionService,
    GraphProjectionSyncWorker,
    GraphTraversalQuery,
    InMemoryDerivedGraphAdapter,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryFoundationStore,
    MemoryProjectionLifecycleError,
    MemoryProjectionRebuildError,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionAbsenceReport,
    ProjectionDriftAuditor,
    ProjectionLifecycleService,
    ProjectionRebuildCoordinator,
    ShadowGraphQueryAdapter,
    StubEmbeddingAdapter,
)
from orbi.modules.mod15_audit import AuditService

_TEST_STAGE5_HMAC_SECRET = "stage5-global-platform-operator-secret-9876543210fedcba"


class _Stage5TestEnv:
    """Hermetic Stage 5 fixture managing tenants, platform operators, targets, builds, ops, and audits."""

    def __init__(self, db_pools: DatabasePools) -> None:
        self.db_pools = db_pools
        self.tenant_ids: list[UUID] = []
        self.tenant_user_roles: list[tuple[UUID, UUID, str]] = []
        self.platform_operator_user_ids: list[UUID] = []
        self.projection_names: set[str] = set()
        self.clients: list[OpenFGAClient] = []

    def seed_tenant_users(
        self,
        *,
        slug_prefix: str = "m67s5",
        roles: tuple[str, ...] = ("OWNER",),
    ) -> tuple[UUID, list[UUID]]:
        tenant_id = uuid4()
        user_ids = [uuid4() for _ in roles]
        self.tenant_ids.append(tenant_id)
        with self.db_pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
                VALUES (%s, %s, %s, 'HOUSEHOLD')
                """,
                (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
            )
            for idx, (uid, role) in enumerate(zip(user_ids, roles, strict=True)):
                conn.execute(
                    """
                    INSERT INTO orbi_app.users (user_id, handle, display_name)
                    VALUES (%s, %s, %s)
                    """,
                    (uid, f"{slug_prefix}-u{idx}-{uid.hex[:6]}", f"User {idx}"),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                    VALUES (%s, %s, %s)
                    """,
                    (tenant_id, uid, role),
                )
                self.tenant_user_roles.append((tenant_id, uid, role))
        return tenant_id, user_ids

    def seed_platform_operator(
        self,
        *,
        user_id: UUID | None = None,
        status: str = "ACTIVE",
        grant_pg: bool = True,
    ) -> UUID:
        uid = user_id or uuid4()
        self.platform_operator_user_ids.append(uid)
        with self.db_pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id) DO NOTHING
                """,
                (uid, f"m67s5-platop-{uid.hex[:8]}", "Stage 5 Platform Operator"),
            )
            if grant_pg:
                conn.execute(
                    """
                    INSERT INTO orbi_app.platform_operators (user_id, role, status, granted_by, revoked_at)
                    VALUES (%s, 'PROJECTION_OPERATOR', %s, 'system:stage5_test', %s)
                    ON CONFLICT (user_id) DO UPDATE
                    SET status = EXCLUDED.status,
                        revoked_at = EXCLUDED.revoked_at
                    """,
                    (
                        uid,
                        status,
                        datetime.now(timezone.utc) if status == "REVOKED" else None,
                    ),
                )
        return uid

    def track_projection(self, projection_name: str) -> str:
        self.projection_names.add(projection_name)
        return projection_name

    def db_now(self) -> datetime:
        with self.db_pools.memory_connection() as conn:
            row = conn.execute("SELECT clock_timestamp() AS ts").fetchone()
            assert row is not None
            return row["ts"]

    def make_services(
        self,
        m0_settings: OrbiSettings,
        *,
        adapters: dict[str, InMemoryDerivedGraphAdapter] | None = None,
        openfga_platform_operators: tuple[UUID, ...] = (),
    ) -> dict[str, Any]:
        audit = AuditService(self.db_pools)
        client = OpenFGAClient(
            m0_settings.openfga_api_url,
            timeout_seconds=m0_settings.openfga_timeout_seconds,
        )
        self.clients.append(client)
        authz = AuthorizationService(
            self.db_pools,
            client,
            store_name=f"orbi-m67-s5-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="system:m67_s5_test")
        writes: list[TupleKey] = []
        for tid, uid, role in self.tenant_user_roles:
            rel = "admin" if role.upper() == "OWNER" else "member"
            writes.append(
                TupleKey(
                    user=format_ref("user", uid),
                    relation=rel,
                    object=format_ref("tenant", tid),
                )
            )
        for plat_uid in openfga_platform_operators:
            writes.append(
                TupleKey(
                    user=format_ref("user", plat_uid),
                    relation="projection_operator",
                    object="platform:global",
                )
            )
        if writes:
            authz.update_policy_tuples(writes=writes)

        adapter_map = dict(adapters or {})
        store = MemoryFoundationStore(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=StubEmbeddingAdapter(),
            derived_projection_adapters=adapter_map,
        )
        worker = GraphProjectionSyncWorker(
            self.db_pools,
            store=store,
            adapters=adapter_map,
            audit_service=audit,
        )
        decomm = GraphProjectionDecommissionService(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            adapters=adapter_map,
            hmac_secret=_TEST_STAGE5_HMAC_SECRET,
        )
        lifecycle = ProjectionLifecycleService(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            adapters=adapter_map,
            hmac_secret=_TEST_STAGE5_HMAC_SECRET,
        )
        rebuilder = ProjectionRebuildCoordinator(
            self.db_pools,
            store=store,
            worker=worker,
            authz_service=authz,
            audit_service=audit,
            adapters=adapter_map,
            hmac_secret=_TEST_STAGE5_HMAC_SECRET,
            snapshot_batch_size=2,
            barrier_timeout_seconds=10.0,
            barrier_poll_interval_seconds=0.02,
        )
        issuer = GlobalProjectionOperatorCapabilityIssuer(hmac_secret=_TEST_STAGE5_HMAC_SECRET)
        return {
            "client": client,
            "authz": authz,
            "audit": audit,
            "store": store,
            "worker": worker,
            "decomm": decomm,
            "lifecycle": lifecycle,
            "rebuilder": rebuilder,
            "issuer": issuer,
            "adapters": adapter_map,
        }

    def cleanup(self) -> None:
        for client in self.clients:
            try:
                client.close()
            except Exception:
                pass
        with self.db_pools.memory_connection() as conn:
            for tid in self.tenant_ids:
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tid,))
            for pname in self.projection_names:
                conn.execute("DELETE FROM orbi_memory.memory_projection_decommission_ops WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_builds WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))
        with self.db_pools.app_connection() as conn:
            if self.projection_names:
                conn.execute("SET LOCAL session_replication_role = 'replica'")
                conn.execute(
                    """
                    DELETE FROM orbi_app.audit_events
                    WHERE (
                        event_type LIKE 'memory.projection.%%'
                        OR event_type LIKE 'memory.projection_lifecycle.%%'
                        OR event_type LIKE 'memory.decommission.%%'
                        OR event_type LIKE 'memory.drift.%%'
                        OR event_type LIKE 'memory.rebuild.%%'
                    )
                      AND details ->> 'projection_name' = ANY(%s)
                    """,
                    (list(self.projection_names),),
                )
            for uid in self.platform_operator_user_ids:
                conn.execute("DELETE FROM orbi_app.platform_operators WHERE user_id = %s", (uid,))


@pytest.fixture()
def stage5_env(db_pools: DatabasePools) -> Any:
    env = _Stage5TestEnv(db_pools)
    try:
        yield env
    finally:
        env.cleanup()


# =====================================================================
# Increment 1: Registration, Authorization, Lifecycle & Rollback Tests
# =====================================================================


def test_stage5_inc1_registration_authz_health_and_duplicate_guards(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    _, (tenant_owner,) = stage5_env.seed_tenant_users(slug_prefix="s5inc1", roles=("OWNER",))
    op_openfga_only = stage5_env.seed_platform_operator(grant_pg=False)
    op_pg_only = stage5_env.seed_platform_operator(grant_pg=True)
    op_valid = stage5_env.seed_platform_operator(grant_pg=True)

    pname = stage5_env.track_projection(f"proj_s5_reg_{uuid4().hex[:6]}")
    p_unregistered_adapter = stage5_env.track_projection(f"proj_s5_noadapt_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(op_openfga_only, op_valid),
    )
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    # 1. Tenant OWNER cannot register global projection targets.
    cap_owner = issuer.issue(
        operator_user_id=tenant_owner,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(cap_owner, projection_name=pname, backend_type="IN_MEMORY_TEST")

    # 2. OpenFGA-only operator rejected in PG + emits durable denial audit!
    cap_fga = issuer.issue(
        operator_user_id=op_openfga_only,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(cap_fga, projection_name=pname, backend_type="IN_MEMORY_TEST")
    with stage5_env.db_pools.app_connection() as conn:
        deny_row = conn.execute(
            """
            SELECT details ->> 'reason_code' AS rc
            FROM orbi_app.audit_events
            WHERE event_type = 'memory.projection_lifecycle.denied'
              AND details ->> 'capability_id' = %s
            LIMIT 1
            """,
            (str(cap_fga.capability_id),),
        ).fetchone()
    assert deny_row is not None and deny_row["rc"] == "PG_PLATFORM_OPERATOR_DENIED"

    # 3. PG-only operator rejected by OpenFGA.
    cap_pg = issuer.issue(
        operator_user_id=op_pg_only,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(cap_pg, projection_name=pname, backend_type="IN_MEMORY_TEST")

    # 4. Missing adapter & unhealthy adapter rejected BEFORE consuming capability!
    cap_noadapt = issuer.issue(
        operator_user_id=op_valid,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=p_unregistered_adapter,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_na:
        lifecycle.register_projection_target(
            cap_noadapt, projection_name=p_unregistered_adapter, backend_type="IN_MEMORY_TEST"
        )
    assert exc_na.value.code == "NO_ADAPTER_REGISTERED"

    adapter.set_healthy(False)
    cap_unhealthy = issuer.issue(
        operator_user_id=op_valid,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_uh:
        lifecycle.register_projection_target(
            cap_unhealthy, projection_name=pname, backend_type="IN_MEMORY_TEST"
        )
    assert exc_uh.value.code == "ADAPTER_UNHEALTHY"
    adapter.set_healthy(True)

    # 5. Valid registration succeeds (DISABLED, active_generation_id=0, serving_generation_id=None) with audit!
    target = lifecycle.register_projection_target(
        cap_unhealthy, projection_name=pname, backend_type="IN_MEMORY_TEST"
    )
    assert target.projection_name == pname
    assert target.status == "DISABLED"
    assert target.active_generation_id == 0
    assert target.serving_generation_id is None

    # 6. Capability replay rejected & fresh capability duplicate registration rejected without consuming!
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(
            cap_unhealthy, projection_name=pname, backend_type="IN_MEMORY_TEST"
        )
    cap_dup = issuer.issue(
        operator_user_id=op_valid,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_dup:
        lifecycle.register_projection_target(
            cap_dup, projection_name=pname, backend_type="IN_MEMORY_TEST"
        )
    assert exc_dup.value.code == "PROJECTION_ALREADY_REGISTERED"
    with stage5_env.db_pools.memory_connection() as conn:
        consumed_dup = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap_dup.capability_id,),
        ).fetchone()
    assert consumed_dup is None


def test_stage5_inc1_promote_drain_and_rollback_safety_against_sealed_and_decommissioned_gens(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_life_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    decomm: GraphProjectionDecommissionService = svc["decomm"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    cap_reg = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    lifecycle.register_projection_target(cap_reg, projection_name=pname, backend_type="IN_MEMORY_TEST")

    # Build genuine G1 and G2 in 100% global parity with PostgreSQL -> target ends in SHADOW at gen=2.
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-inc1-g1").cutover_completed
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-inc1-g2").cutover_completed

    # Promote SHADOW(gen=2) -> ACTIVE(gen=2)
    cap_prom = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="PROMOTE_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=2,
    )
    promoted = lifecycle.promote_projection_target(cap_prom, projection_name=pname, generation_id=2)
    assert promoted.status == "ACTIVE" and promoted.serving_generation_id == 2

    # Rollback to unsealed READY G1 -> SHADOW(serving=1) while active_generation_id stays monotonic at 2!
    cap_rb1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=1,
    )
    rolled = lifecycle.rollback_projection_target(
        cap_rb1, projection_name=pname, target_generation_id=1
    )
    assert rolled.status == "SHADOW"
    assert rolled.serving_generation_id == 1
    assert rolled.active_generation_id == 2

    # Drain target -> DRAINING, serving_generation_id = NULL
    cap_drn = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DRAIN_PROJECTION_TARGET",
        projection_name=pname,
    )
    drained = lifecycle.drain_projection_target(cap_drn, projection_name=pname)
    assert drained.status == "DRAINING" and drained.serving_generation_id is None

    # Purge G1 projected facts and decommission G1 via Stage 4 VERIFIED_EMPTY (seals adapter G1 + writes MOD-15 proof!)
    with adapter._lock:
        g1_units = [
            (stid, uid_g1)
            for (sp, sg, stid), st in list(adapter._state.items())
            if sp == pname and sg == 1
            for uid_g1 in set(st.unit_versions.keys())
        ]
    for stid, uid_g1 in g1_units:
        adapter.delete_unit_sources(
            projection_name=pname,
            generation_id=1,
            tenant_id=stid,
            memory_unit_id=uid_g1,
            source_version=100,
        )
    cap_dec1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    decomm.decommission_generation_verified_empty(cap_dec1, projection_name=pname, generation_id=1)

    # Attempt rollback to G2 while DRAINING -> MUST FAIL CLOSED (P0-2: never reactivate drained target)!
    cap_rb_draining = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=2,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_rd:
        lifecycle.rollback_projection_target(
            cap_rb_draining, projection_name=pname, target_generation_id=2
        )
    assert exc_rd.value.code == "INVALID_TARGET_STATUS_FOR_ROLLBACK"

    # Put target back in SHADOW(serving=2) to verify sealed G1 rejection & PG-only fallback (None).
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_projection_targets
            SET status = 'SHADOW', serving_generation_id = 2
            WHERE projection_name = %s
            """,
            (pname,),
        )

    # Attempt rollback to sealed/decommissioned G1 -> MUST FAIL CLOSED!
    cap_rb_sealed = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_rs:
        lifecycle.rollback_projection_target(
            cap_rb_sealed, projection_name=pname, target_generation_id=1
        )
    assert exc_rs.value.code == "CANNOT_ROLLBACK_TO_SEALED_GENERATION"

    # Rollback to PG-only (None) sets DRAINING / NULL!
    cap_rb_pg = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=None,
    )
    rb_pg = lifecycle.rollback_projection_target(
        cap_rb_pg, projection_name=pname, target_generation_id=None
    )
    assert rb_pg.status == "DRAINING" and rb_pg.serving_generation_id is None


# =====================================================================
# Increment 2: Resumable Rebuild, Barriers A/C, Fencing & Atomic Cutover
# =====================================================================


def test_stage5_inc2_monotonic_rebuild_serving_preservation_and_g_old_deletion_barrier(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5inc2a")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_rb1_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    decomm: GraphProjectionDecommissionService = svc["decomm"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    m1 = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Alice leads Project Aurora",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="project:aurora",
                entity_type="project",
                canonical_key="aurora",
                label="Aurora",
            )
        ],
    )

    # Register target and build Generation 1 -> READY / SHADOW -> promote to ACTIVE.
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b1.generation_id == 1
    res1 = rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-rb1")
    assert res1.cutover_completed and res1.status == "READY"
    t1_after = lifecycle.get_target(projection_name=pname)
    assert t1_after is not None and t1_after.status == "SHADOW" and t1_after.serving_generation_id == 1

    lifecycle.promote_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="PROMOTE_PROJECTION_TARGET",
            projection_name=pname,
            generation_id=1,
        ),
        projection_name=pname,
        generation_id=1,
    )

    # Start Generation 2 rebuild -> G1 MUST remain active_generation_id & serving_generation_id during REBUILDING!
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b2.generation_id == 2
    t_mid = lifecycle.get_target(projection_name=pname)
    assert t_mid is not None
    assert t_mid.status == "REBUILDING"
    assert t_mid.active_generation_id == 1  # P1-1: active_generation_id stays on G_old until cutover!
    assert t_mid.serving_generation_id == 1  # Old serving generation preserved!

    res2 = rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-rb2")
    assert res2.cutover_completed and res2.status == "READY"
    t2_after = lifecycle.get_target(projection_name=pname)
    assert (
        t2_after is not None
        and t2_after.status == "SHADOW"
        and t2_after.active_generation_id == 2
        and t2_after.serving_generation_id == 2
    )

    # Delete m1: MUST stay blocked on G1 even after G2 processes GRAPH_DELETE until G1 is decommissioned!
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))
    del_req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m1.memory_unit_id], execute_inline=False
    )
    worker.reconcile_once(projection_name=pname, generation_id=2)
    s_blocked = store.reconcile_pending_deletions(tenant_id=tid, ignore_backoff=True)
    assert s_blocked.completed == 0

    # Purge all projected facts in obsolete G1 across all tenants and decommission G1 via Stage 4 VERIFIED_EMPTY!
    with adapter._lock:
        g1_units = [
            (stid, uid_g1)
            for (sp, sg, stid), st in list(adapter._state.items())
            if sp == pname and sg == 1
            for uid_g1 in set(st.unit_versions.keys())
        ]
    for stid, uid_g1 in g1_units:
        adapter.delete_unit_sources(
            projection_name=pname,
            generation_id=1,
            tenant_id=stid,
            memory_unit_id=uid_g1,
            source_version=100,
        )
    worker.reconcile_once(projection_name=pname, generation_id=1)
    decomm.decommission_generation_verified_empty(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="DECOMMISSION_VERIFIED_EMPTY",
            projection_name=pname,
            generation_id=1,
        ),
        projection_name=pname,
        generation_id=1,
    )
    s_done = store.reconcile_pending_deletions(tenant_id=tid, ignore_backoff=True)
    assert s_done.completed == 1
    assert store.get_deletion_request(tenant_id=tid, deletion_request_id=del_req.deletion_request_id).status == DeletionState.COMPLETED  # type: ignore[union-attr]

    # Cancel G3 rebuild -> next rebuild MUST allocate strictly monotonic G4 (never reuse G3 or G1!).
    b3 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b3.generation_id == 3
    cancelled = rebuilder.cancel_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="CANCEL_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
        build_id=b3.build_id,
    )
    assert cancelled.status == "CANCELLED"
    t_after_cancel = lifecycle.get_target(projection_name=pname)
    assert t_after_cancel is not None and t_after_cancel.status == "SHADOW" and t_after_cancel.serving_generation_id == 2

    b4 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b4.generation_id == 4


def test_stage5_inc2_crash_resume_50pct_snapshot_stale_worker_and_concurrent_mutations(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Crash at 50% snapshot under concurrent CREATE/attach/RETIRE/DELETE + expired lease + stale worker fencing."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5inc2b")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_crash_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    # Seed 8 active units (chunk size=2 -> 4 chunks)
    units = []
    for i in range(8):
        units.append(
            store.create_memory_unit(
                tenant_id=tid,
                created_by_user_id=uid,
                content=f"Crash resume fact #{i}",
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id=f"topic:cr_{i}",
                        entity_type="topic",
                        canonical_key=f"cr_{i}",
                        label=f"CR-{i}",
                    )
                ],
            )
        )

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )

    # Worker 1 crashes immediately after 2 chunks (50% snapshot progress)!
    def _crash_at_50pct(_bid: UUID, chunks_done: int) -> None:
        if chunks_done >= 2:
            raise RuntimeError("Simulated SIGKILL at 50% snapshot")

    rebuilder._on_after_snapshot_chunk = _crash_at_50pct
    with pytest.raises(RuntimeError, match="Simulated SIGKILL"):
        rebuilder.run_build_to_completion(build_id=b.build_id, worker_id="w-crashed")
    rebuilder._on_after_snapshot_chunk = None

    mid = rebuilder.get_build(build_id=b.build_id)
    assert mid is not None
    assert mid.status == "SNAPSHOTTING"
    assert mid.units_scanned == 4
    assert mid.cursor_memory_unit_id is not None
    stale_token = mid.lease_token
    assert stale_token is not None

    # Concurrent mutations while build is crashed at 50%:
    # 1. Delete unit 0 (already snapshotted in chunk 1!)
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))
    store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[units[0].memory_unit_id], execute_inline=False
    )
    # 2. Retire unit 1 (already snapshotted!)
    store.retire_memory_unit_belief(
        auth_ctx=ctx, memory_unit_id=units[1].memory_unit_id
    )
    # 3. Attach new graph fact to unit 2
    store.attach_graph_facts(
        auth_ctx=ctx,
        memory_unit_id=units[2].memory_unit_id,
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:cr_attached",
                entity_type="topic",
                canonical_key="cr_attached",
                label="AttachedDuringRebuild",
            )
        ],
        graph_edges=[
            GraphEdgeInput(
                from_entity_id="topic:cr_2",
                predicate="links_to",
                to_entity_id="topic:cr_attached",
            )
        ],
    )
    # 4. Create brand-new unit 9
    store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Created during mid-rebuild crash",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:cr_new",
                entity_type="topic",
                canonical_key="cr_new",
                label="NewDuringRebuild",
            )
        ],
    )

    # Expire crashed worker's lease so Worker 2 can reclaim with fresh lease_token!
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_builds SET locked_until = clock_timestamp() - interval '5 seconds' WHERE build_id = %s",
            (b.build_id,),
        )
    reclaimed = rebuilder.claim_build_lease(build_id=b.build_id, worker_id="w-resumer")
    assert reclaimed is not None and reclaimed.lease_token != stale_token

    # Stale Worker 1 waking up with old lease_token MUST be rejected (cannot mutate newer lease!)
    stale_attempt = rebuilder._fenced_transition(
        build_id=b.build_id,
        lease_token=stale_token,
        worker_id="w-crashed",
        expected_status="SNAPSHOTTING",
        new_status="FAILED",
        last_error="stale overwrite",
    )
    assert stale_attempt is None

    # Worker 2 resumes from durable cursor -> completes Barrier C + Catch-Up + Verification + Cutover!
    res = rebuilder._drive_claimed_build(
        build=reclaimed,
        worker_id="w-resumer",
        post_cutover_status="SHADOW",
        lease_ttl_seconds=30.0,
        max_snapshot_chunks=None,
        correlation_id=uuid4(),
    )
    assert res.cutover_completed and res.status == "READY"

    # Prove 100% canonical digest parity with PostgreSQL and ZERO resurrected deleted/retired facts!
    pg_dig = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=tid)
    ad_dig = adapter.compute_generation_digest(projection_name=pname, generation_id=1, tenant_id=tid)
    assert ad_dig == pg_dig
    abs_deleted = adapter.verify_unit_sources_absent(
        projection_name=pname,
        generation_id=1,
        tenant_id=tid,
        memory_unit_ids=[units[0].memory_unit_id],
    )
    assert abs_deleted.absent is True


def test_stage5_inc2_f1_producer_vs_cutover_race_and_f2_epq_post_cutover_arrival(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Real multi-connection PG tests for F1 (producer paused after FOR SHARE) & F2 (EPQ arrival after cutover)."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5inc2f12")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_race_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Seed unit for F1/F2",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:f12_seed",
                entity_type="topic",
                canonical_key="f12_seed",
                label="F12Seed",
            )
        ],
    )

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )

    # F1: Pause producer AFTER L3.5 SHARED lock (and before outbox INSERT) right before Cutover TX!
    producer_holding_l35 = threading.Event()
    cutover_approaching = threading.Event()
    f1_triggered = False

    def _pause_producer_after_l35() -> None:
        producer_holding_l35.set()
        assert cutover_approaching.wait(timeout=10.0)
        time.sleep(0.08)  # Ensure Cutover TX is actively blocked on L3.5 EXCLUSIVE!

    def _before_cutover_f1(_bid: UUID) -> None:
        nonlocal f1_triggered
        if f1_triggered:
            return
        f1_triggered = True
        store._on_after_producer_advisory_lock = _pause_producer_after_l35

        def _run_f1_producer() -> None:
            store.create_memory_unit(
                tenant_id=tid,
                created_by_user_id=uid,
                content="F1 racing producer unit",
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="topic:f1_race",
                        entity_type="topic",
                        canonical_key="f1_race",
                        label="F1Race",
                    )
                ],
            )

        t_prod = threading.Thread(target=_run_f1_producer, daemon=True)
        t_prod.start()
        assert producer_holding_l35.wait(timeout=10.0)
        cutover_approaching.set()

    rebuilder._on_before_cutover_lock = _before_cutover_f1
    res = rebuilder.run_build_to_completion(build_id=b.build_id, worker_id="w-f1")
    store._on_after_producer_advisory_lock = None
    rebuilder._on_before_cutover_lock = None

    # Cutover MUST have observed the racing producer's outbox row (cutover_attempts >= 2),
    # micro-drained it in CATCHING_UP, and achieved 100% digest parity!
    assert res.cutover_completed and res.status == "READY"
    assert res.cutover_attempts >= 2
    pg_dig = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=tid)
    ad_dig = adapter.compute_generation_digest(projection_name=pname, generation_id=1, tenant_id=tid)
    assert ad_dig == pg_dig

    # F2: Start G2 rebuild; hold Cutover L3.5 EXCL + L4 FOR UPDATE briefly while a new producer arrives ->
    #     producer blocks until cutover commits SHADOW(serving=2), wakes via EPQ, and emits into gen=2!
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    f2_producer_done = threading.Event()
    f2_unit_id: list[UUID] = []

    def _after_cutover_lock_f2(_bid: UUID) -> None:
        def _arriving_producer() -> None:
            u = store.create_memory_unit(
                tenant_id=tid,
                created_by_user_id=uid,
                content="F2 post-cutover EPQ unit",
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="topic:f2_epq",
                        entity_type="topic",
                        canonical_key="f2_epq",
                        label="F2EPQ",
                    )
                ],
            )
            f2_unit_id.append(u.memory_unit_id)
            f2_producer_done.set()

        threading.Thread(target=_arriving_producer, daemon=True).start()
        time.sleep(0.08)  # Let producer block on L3.5 SHARED while Cutover commits SHADOW(gen=2)!

    rebuilder._on_after_cutover_lock = _after_cutover_lock_f2
    res2 = rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-f2")
    rebuilder._on_after_cutover_lock = None
    assert res2.cutover_completed and res2.status == "READY"
    assert f2_producer_done.wait(timeout=10.0) and len(f2_unit_id) == 1

    # Verify F2 producer saw post-cutover SHADOW(active=2, serving=2) via EPQ and emitted ONLY into gen=2!
    with stage5_env.db_pools.memory_connection() as conn:
        gens = conn.execute(
            """
            SELECT generation_id
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s AND memory_unit_id = %s AND target_projection_name = %s
            """,
            (tid, f2_unit_id[0], pname),
        ).fetchall()
    assert [int(r["generation_id"]) for r in gens] == [2]


def test_stage5_inc2_f3_out_of_order_event_seq_barrier_c_and_dlq_cutover_block(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """F3: Uncommitted TX with lower event_seq commits after snapshot -> Barrier C catches it; DLQ blocks cutover."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5inc2f3")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_f3_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    # Seed 3 units (chunk size=2 -> 2 chunks) so chunk 1 has has_more=True and t_late starts BEFORE Barrier C!
    u_seed = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Seed F3 unit 0",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:f3_seed_0",
                entity_type="topic",
                canonical_key="f3_seed_0",
                label="F3Seed0",
            )
        ],
    )
    for idx in (1, 2):
        store.create_memory_unit(
            tenant_id=tid,
            created_by_user_id=uid,
            content=f"Seed F3 unit {idx}",
            graph_entities=[
                GraphEntityAssertionInput(
                    entity_id=f"topic:f3_seed_{idx}",
                    entity_type="topic",
                    canonical_key=f"f3_seed_{idx}",
                    label=f"F3Seed{idx}",
                )
            ],
        )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )

    # Open an uncommitted TX AFTER Barrier A starts (so it has an active xid while snapshot runs)
    # that inserts a new entity + GRAPH_UPSERT(gen=1) and commits 150ms after snapshot finishes!
    tx_inserted = threading.Event()
    snap_chunk_done = threading.Event()
    u_late_id = uuid4()

    def _hold_uncommitted_low_seq_tx() -> None:
        with stage5_env.db_pools.memory_connection() as c_late:
            c_late.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    content, content_hash, source_provenance, trust_tier, valid_from, source_version
                )
                VALUES (%s, %s, %s, %s, 'Late F3 unit', 'h_f3_late', 'user:f3', 'user_explicit', now(), 1)
                """,
                (u_late_id, tid, uid, format_ref("user", uid)),
            )
            c_late.execute(
                """
                INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                VALUES (%s, 'topic:f3_late', 'topic', 'f3_late')
                """,
                (tid,),
            )
            c_late.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions (
                    assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes
                )
                VALUES (%s, %s, 'topic:f3_late', %s, 'F3Late', '{}'::jsonb)
                """,
                (uuid4(), tid, u_late_id),
            )
            c_late.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                    target_projection_name, generation_id, source_version, payload, status
                )
                VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PENDING')
                """,
                (uuid4(), tid, u_late_id, pname),
            )
            tx_inserted.set()
            assert snap_chunk_done.wait(timeout=10.0)
            time.sleep(0.08)  # Commit AFTER snapshot cursor completes -> Barrier C MUST wait for this!

    # Advance past Barrier A first so Barrier A finishes cleanly, then open late TX during SNAPSHOTTING!
    b_claimed = rebuilder.claim_build_lease(build_id=b.build_id, worker_id="w-f3")
    assert b_claimed is not None
    # Start late TX on first snapshot chunk!
    t_late = threading.Thread(target=_hold_uncommitted_low_seq_tx, daemon=True)

    def _on_chunk(_bid: UUID, chunks_done: int) -> None:
        if chunks_done == 1 and not t_late.is_alive() and not tx_inserted.is_set():
            # Start uncommitted TX AFTER chunk 1 (while chunk 2 still runs, strictly BEFORE barrier_c_xmax!).
            t_late.start()
            assert tx_inserted.wait(timeout=10.0)
        elif chunks_done >= 2:
            # Snapshot is now complete and barrier_c_xmax captured; let t_late commit after 80ms so Barrier C waits!
            snap_chunk_done.set()

    # Run Barrier A + SNAPSHOTTING + Barrier C + CATCHING_UP + VERIFYING + Cutover!
    rebuilder._on_after_snapshot_chunk = _on_chunk
    res = rebuilder._drive_claimed_build(
        build=b_claimed,
        worker_id="w-f3",
        post_cutover_status="SHADOW",
        lease_ttl_seconds=30.0,
        max_snapshot_chunks=None,
        correlation_id=uuid4(),
    )
    rebuilder._on_after_snapshot_chunk = None
    t_late.join(timeout=10.0)
    assert res.cutover_completed and res.status == "READY"
    pg_dig = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=tid)
    ad_dig = adapter.compute_generation_digest(projection_name=pname, generation_id=1, tenant_id=tid)
    assert ad_dig == pg_dig

    # DLQ cutover block: start G2, inject DEAD_LETTERED event -> cutover MUST fail closed CUTOVER_BLOCKED_BY_DLQ!
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, attempt_count
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 2, 1, '{}'::jsonb, 'DEAD_LETTERED', 5)
            """,
            (uuid4(), tid, u_seed.memory_unit_id, pname),
        )
    with pytest.raises(MemoryProjectionRebuildError) as exc_dlq:
        rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-dlq")
    assert exc_dlq.value.code == "CUTOVER_BLOCKED_BY_DLQ"
    assert rebuilder.get_build(build_id=b2.build_id).status != "READY"  # type: ignore[union-attr]


def test_stage5_inc2_multiconnection_deadlock_acceptance_suite(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Concurrent producers, sync workers, deletions, rebuild & cutover on real PG: ZERO SQLSTATE 40P01."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5dl")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_dl_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-dl-init").cutover_completed

    # Start G2 rebuild and hammer PG concurrently from 4 independent threads!
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )

    deadlocks: list[BaseException] = []
    stop_flag = threading.Event()
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))

    def _producer_loop() -> None:
        try:
            for idx in range(6):
                u = store.create_memory_unit(
                    tenant_id=tid,
                    created_by_user_id=uid,
                    content=f"Concurrent deadlock test unit {idx}",
                    graph_entities=[
                        GraphEntityAssertionInput(
                            entity_id=f"topic:dl_{idx}",
                            entity_type="topic",
                            canonical_key=f"dl_{idx}",
                            label=f"DL-{idx}",
                        )
                    ],
                )
                if idx % 3 == 0:
                    store.initiate_durable_deletion(
                        auth_ctx=ctx, target_memory_unit_ids=[u.memory_unit_id], execute_inline=False
                    )
        except psycopg.errors.DeadlockDetected as dl:
            deadlocks.append(dl)

    def _worker_loop() -> None:
        try:
            while not stop_flag.is_set():
                worker.reconcile_once(projection_name=pname, worker_id="w-dl-sync", ignore_backoff=True)
                time.sleep(0.01)
        except psycopg.errors.DeadlockDetected as dl:
            deadlocks.append(dl)

    def _deletion_loop() -> None:
        try:
            while not stop_flag.is_set():
                store.reconcile_pending_deletions(tenant_id=tid, worker_id="w-dl-del", ignore_backoff=True)
                time.sleep(0.01)
        except psycopg.errors.DeadlockDetected as dl:
            deadlocks.append(dl)

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_prod = pool.submit(_producer_loop)
        f_work = pool.submit(_worker_loop)
        f_del = pool.submit(_deletion_loop)
        f_prod.result(timeout=20.0)
        try:
            rb_res = rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-dl-rb")
        except psycopg.errors.DeadlockDetected as dl:
            deadlocks.append(dl)
            rb_res = None
        stop_flag.set()
        f_work.result(timeout=20.0)
        f_del.result(timeout=20.0)

    assert deadlocks == [], f"DeadlockDetected (SQLSTATE 40P01) observed: {deadlocks}"
    assert rb_res is not None and rb_res.cutover_completed and rb_res.status == "READY"


# =====================================================================
# Increment 3: Bounded Drift Auditing, Shadow Queries & Container Wiring
# =====================================================================


def test_stage5_inc3_drift_auditor_tombstone_leak_digest_mismatch_and_zero_authoritative_mutation(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5drift")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_drift_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    audit: AuditService = svc["audit"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    auditor = ProjectionDriftAuditor(
        stage5_env.db_pools,
        store=store,
        audit_service=audit,
        adapters={pname: adapter},
    )

    m_keep = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Active unit for drift parity",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:drift_keep",
                entity_type="topic",
                canonical_key="drift_keep",
                label="DriftKeep",
            )
        ],
    )
    m_del = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Unit deleted before target registration",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:drift_del",
                entity_type="topic",
                canonical_key="drift_del",
                label="DriftDel",
            )
        ],
    )
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))
    done_del = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m_del.memory_unit_id], execute_inline=True
    )
    assert done_del.status == DeletionState.COMPLETED

    # Register & rebuild G1 -> SHADOW(serving=1).
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-dr1").cutover_completed

    # 1. Clean baseline audit -> CLEAN, total_drift_count=0!
    rep_clean = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_clean is not None
    assert rep_clean.classification == "CLEAN"
    assert rep_clean.total_drift_count == 0
    assert rep_clean.rebuilds_triggered == 0
    assert rep_clean.authoritative_mutations == 0

    # 2. Inject residual tombstone leak directly into derived adapter (m_del is COMPLETED in PG!).
    adapter.upsert_unit_projection(
        projection_name=pname,
        generation_id=1,
        snapshot=ProjectedUnitSnapshot(
            tenant_id=tid,
            memory_unit_id=m_del.memory_unit_id,
            source_version=1,
            deletion_state="ACTIVE",
            is_retired=False,
            entities=(
                ProjectedEntityAssertion(
                    entity_id="topic:drift_del",
                    entity_type="topic",
                    canonical_key="drift_del",
                    memory_unit_id=m_del.memory_unit_id,
                    label="DriftDel",
                ),
            ),
        ),
    )
    rep_leak = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_leak is not None
    assert rep_leak.classification == "TOMBSTONE_LEAK"
    assert rep_leak.tombstone_leaks_detected == 1
    assert rep_leak.graph_delete_repairs_enqueued == 1
    assert rep_leak.rebuilds_triggered == 0
    assert rep_leak.authoritative_mutations == 0

    # Idempotency: re-running audit BEFORE worker processes repair does NOT duplicate GRAPH_DELETE!
    rep_leak_2 = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_leak_2 is not None and rep_leak_2.graph_delete_repairs_enqueued == 0

    with stage5_env.db_pools.app_connection() as conn:
        crit_audit = conn.execute(
            """
            SELECT 1 FROM orbi_app.audit_events
            WHERE tenant_id = %s AND event_type = 'memory.projection.tombstone_drift'
            LIMIT 1
            """,
            (tid,),
        ).fetchone()
    assert crit_audit is not None

    # Sync worker processes enqueued GRAPH_DELETE -> next audit returns CLEAN!
    worker.reconcile_once(projection_name=pname, generation_id=1)
    rep_repaired = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_repaired is not None and rep_repaired.classification == "CLEAN" and rep_repaired.total_drift_count == 0

    # 3. Inject structural digest mismatch (remove active m_keep from adapter only) -> DIGEST_MISMATCH!
    adapter.retire_unit_projection(
        projection_name=pname,
        generation_id=1,
        tenant_id=tid,
        memory_unit_id=m_keep.memory_unit_id,
        source_version=99,
    )
    rep_mm = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_mm is not None
    assert rep_mm.classification == "DIGEST_MISMATCH"
    assert tid in rep_mm.digest_mismatch_tenants
    assert rep_mm.total_drift_count >= 1
    # Authoritative PG unit untouched & target records last_drift_count >= 1!
    t_after = lifecycle.get_target(projection_name=pname)
    assert t_after is not None and t_after.last_drift_count >= 1 and t_after.last_verified_at is not None
    pg_dig = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=tid)
    assert pg_dig.unit_count == 1


def test_stage5_inc3_shadow_query_default_off_parity_timeout_isolation_and_leak_alert(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5shad")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_shad_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    audit: AuditService = svc["audit"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    # 0. Verify OrbiSettings defaults are strictly OFF in PG-only mode!
    default_settings = OrbiSettings()
    assert default_settings.memory_graph_shadow_read_enabled is False
    assert default_settings.memory_graph_shadow_read_sample_rate == 0.0
    assert default_settings.memory_graph_drift_audit_enabled is False

    m_live = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Bob collaborates on Project Zephyr",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="person:bob_s5",
                entity_type="person",
                canonical_key="bob_s5",
                label="Bob",
            ),
            GraphEntityAssertionInput(
                entity_id="project:zephyr",
                entity_type="project",
                canonical_key="zephyr",
                label="Zephyr",
            ),
        ],
        graph_edges=[
            GraphEdgeInput(
                from_entity_id="person:bob_s5",
                predicate="works_on",
                to_entity_id="project:zephyr",
            )
        ],
    )
    m_del = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Deleted Zephyr secret",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="project:zephyr_deleted",
                entity_type="project",
                canonical_key="zephyr_deleted",
                label="ZephyrDeleted",
            )
        ],
    )
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))
    assert (
        store.initiate_durable_deletion(
            auth_ctx=ctx, target_memory_unit_ids=[m_del.memory_unit_id], execute_inline=True
        ).status
        == DeletionState.COMPLETED
    )

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-sh1").cutover_completed

    # 1. Default OFF adapter runs ZERO shadow calls!
    shadow_off = ShadowGraphQueryAdapter(
        primary=store.graph_query_port,
        shadow_resolver=lambda: (pname, 1, adapter.query_view(projection_name=pname, generation_id=1)),
    )
    try:
        assert shadow_off.enabled is False
        seeds_off = shadow_off.find_seed_entities(tenant_id=tid, terms=("Zephyr",))
        assert any(s.entity_id == "project:zephyr" for s in seeds_off)
        assert shadow_off.stats["total_shadow_runs"] == 0
    finally:
        shadow_off.close()

    # 2. Enabled shadow adapter achieves 100% seed + traversal + Phase-B authorized parity!
    shadow_on = ShadowGraphQueryAdapter(
        primary=store.graph_query_port,
        shadow_resolver=lambda: (pname, 1, adapter.query_view(projection_name=pname, generation_id=1)),
        pools=stage5_env.db_pools,
        audit_service=audit,
        enabled=True,
        sample_rate=1.0,
        timeout_ms=250.0,
    )
    try:
        seeds = shadow_on.find_seed_entities(tenant_id=tid, terms=("Zephyr",))
        assert {s.entity_id for s in seeds} == {"project:zephyr"}
        assert shadow_on.last_comparison is not None and shadow_on.last_comparison.exact_id_parity is True

        sub = shadow_on.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("project:zephyr",), max_hops=1),
        )
        assert {e.entity_id for e in sub.entities} == {"project:zephyr", "person:bob_s5"}
        assert shadow_on.last_comparison is not None and shadow_on.last_comparison.exact_id_parity is True

        auth_parity = shadow_on.compare_authorized_parity(
            auth_ctx=ctx,
            authz_gate=store.authz_gate,
            terms=("Zephyr",),
            max_hops=1,
        )
        assert auth_parity["shadow_available"] is True
        assert auth_parity["authorized_seed_parity"] is True
        assert auth_parity["authorized_entity_parity"] is True
        assert auth_parity["authorized_edge_parity"] is True

        # 3. Shadow tombstone leak: inject COMPLETED unit into shadow adapter -> primary NEVER returns it,
        #    CRITICAL shadow_tombstone_leak_detected audit emitted + GRAPH_DELETE enqueued!
        adapter.upsert_unit_projection(
            projection_name=pname,
            generation_id=1,
            snapshot=ProjectedUnitSnapshot(
                tenant_id=tid,
                memory_unit_id=m_del.memory_unit_id,
                source_version=1,
                deletion_state="ACTIVE",
                is_retired=False,
                entities=(
                    ProjectedEntityAssertion(
                        entity_id="project:zephyr_deleted",
                        entity_type="project",
                        canonical_key="zephyr_deleted",
                        memory_unit_id=m_del.memory_unit_id,
                        label="ZephyrDeleted",
                    ),
                ),
            ),
        )
        seeds_leak = shadow_on.find_seed_entities(tenant_id=tid, terms=("Zephyr",))
        assert {s.entity_id for s in seeds_leak} == {"project:zephyr"}  # Primary unaffected!
        assert shadow_on.stats["total_tombstone_leaks"] >= 1
        with stage5_env.db_pools.app_connection() as conn:
            leak_audit = conn.execute(
                """
                SELECT 1 FROM orbi_app.audit_events
                WHERE tenant_id = %s AND event_type = 'memory.projection.shadow_tombstone_leak_detected'
                LIMIT 1
                """,
                (tid,),
            ).fetchone()
        assert leak_audit is not None
    finally:
        shadow_on.close()

    # 4. Shadow timeout & exception isolation: primary PostgreSQL response returns fast & intact!
    class _SlowOrCrashingShadowPort:
        def __init__(self, *, mode: str) -> None:
            self._mode = mode

        def find_seed_entities(self, **kwargs: Any) -> tuple[Any, ...]:
            if self._mode == "timeout":
                time.sleep(0.35)
                return ()
            raise RuntimeError("Shadow backend crashed")

        def traverse_subgraph(self, **kwargs: Any) -> Any:
            if self._mode == "timeout":
                time.sleep(0.35)
                return None
            raise RuntimeError("Shadow backend crashed")

    shadow_timeout = ShadowGraphQueryAdapter(
        primary=store.graph_query_port,
        shadow_resolver=lambda: (pname, 1, _SlowOrCrashingShadowPort(mode="timeout")),  # type: ignore[arg-type]
        enabled=True,
        sample_rate=1.0,
        timeout_ms=50.0,
    )
    try:
        t0 = time.monotonic()
        res_to = shadow_timeout.find_seed_entities(tenant_id=tid, terms=("Zephyr",))
        elapsed = time.monotonic() - t0
        assert {s.entity_id for s in res_to} == {"project:zephyr"}
        assert elapsed < 0.30
        assert shadow_timeout.stats["total_timeouts"] == 1
    finally:
        shadow_timeout.close()

    shadow_err = ShadowGraphQueryAdapter(
        primary=store.graph_query_port,
        shadow_resolver=lambda: (pname, 1, _SlowOrCrashingShadowPort(mode="error")),  # type: ignore[arg-type]
        enabled=True,
        sample_rate=1.0,
        timeout_ms=200.0,
    )
    try:
        res_err = shadow_err.find_seed_entities(tenant_id=tid, terms=("Zephyr",))
        assert {s.entity_id for s in res_err} == {"project:zephyr"}
        assert shadow_err.stats["total_errors"] == 1
    finally:
        shadow_err.close()


# =====================================================================
# Stage 5 Forensic Remediation Regression Tests (P0-1 .. P2-2)
# =====================================================================


def test_stage5_remediation_p0_1_reject_tenant_scoped_and_prove_multitenant_global_rebuild(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P0-1: Reject tenant_id != None without consuming capability; global rebuild achieves T1 & T2 parity."""
    t1, (u1,) = stage5_env.seed_tenant_users(slug_prefix="s5p01a")
    t2, (u2,) = stage5_env.seed_tenant_users(slug_prefix="s5p01b")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p01_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u1,
        content="Tenant 1 owns Project Sol",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="project:sol",
                entity_type="project",
                canonical_key="sol",
                label="Sol",
            )
        ],
    )
    store.create_memory_unit(
        tenant_id=t2,
        created_by_user_id=u2,
        content="Tenant 2 owns Project Luna",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="project:luna",
                entity_type="project",
                canonical_key="luna",
                label="Luna",
            )
        ],
    )

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )

    cap_rb = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="START_PROJECTION_REBUILD",
        projection_name=pname,
    )
    with pytest.raises(MemoryProjectionRebuildError) as exc_ts:
        rebuilder.start_projection_rebuild(cap_rb, projection_name=pname, tenant_id=t1)
    assert exc_ts.value.code == "TENANT_SCOPED_REBUILD_UNSUPPORTED"
    assert exc_ts.value.retryable is False

    # Capability must NOT be consumed and target/build state must be unchanged!
    t_before = lifecycle.get_target(projection_name=pname)
    assert t_before is not None and t_before.status == "DISABLED" and t_before.active_generation_id == 0
    assert rebuilder.list_active_builds(projection_name=pname) == ()
    with stage5_env.db_pools.memory_connection() as conn:
        consumed = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap_rb.capability_id,),
        ).fetchone()
    assert consumed is None

    # Reuse the same unconsumed capability for a global rebuild (tenant_id=None).
    build = rebuilder.start_projection_rebuild(cap_rb, projection_name=pname, tenant_id=None)
    assert build.tenant_id is None and build.generation_id == 1
    res = rebuilder.run_build_to_completion(build_id=build.build_id, worker_id="w-p01")
    assert res.cutover_completed and res.status == "READY"

    # Prove BOTH T1 and T2 (and global) achieve exact canonical digest parity!
    for check_tid in (t1, t2, None):
        pg_d = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=check_tid)
        ad_d = adapter.compute_generation_digest(
            projection_name=pname, generation_id=1, tenant_id=check_tid
        )
        assert ad_d == pg_d
    assert (
        adapter.compute_generation_digest(projection_name=pname, generation_id=1, tenant_id=t1).unit_count
        == 1
    )
    assert (
        adapter.compute_generation_digest(projection_name=pname, generation_id=1, tenant_id=t2).unit_count
        == 1
    )


def test_stage5_remediation_p0_2_fail_closed_rollback_divergence_and_draining_disabled(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P0-2: Rollback fails closed on missed writes, retirements, deletions, DRAINING, and DISABLED."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p02")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p02_{uuid4().hex[:6]}")
    p_disabled = stage5_env.track_projection(f"proj_s5_p02_dis_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter, p_disabled: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))

    m_base = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Rollback base fact",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:rb_base",
                entity_type="topic",
                canonical_key="rb_base",
                label="RBBase",
            )
        ],
    )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=p_disabled,
        ),
        projection_name=p_disabled,
        backend_type="IN_MEMORY_TEST",
    )

    # Reject rollback to specific generation on DISABLED target without consuming capability!
    cap_dis = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=p_disabled,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_dis:
        lifecycle.rollback_projection_target(cap_dis, projection_name=p_disabled, target_generation_id=1)
    assert exc_dis.value.code == "INVALID_TARGET_STATUS_FOR_ROLLBACK"

    # Build G1 -> promote ACTIVE -> build G2 (SHADOW at gen=2).
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p02-1").cutover_completed
    lifecycle.promote_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="PROMOTE_PROJECTION_TARGET",
            projection_name=pname,
            generation_id=1,
        ),
        projection_name=pname,
        generation_id=1,
    )
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b2.build_id, worker_id="w-p02-2").cutover_completed

    # Subcase A: Missed WRITE on G1 (new unit only emitted to G2) -> rollback to G1 MUST FAIL CLOSED!
    m_new = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="New fact written after G2 cutover",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:rb_new",
                entity_type="topic",
                canonical_key="rb_new",
                label="RBNew",
            )
        ],
    )
    worker.reconcile_once(projection_name=pname, generation_id=2)
    cap_rb_write = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="ROLLBACK_PROJECTION_TARGET",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_w:
        lifecycle.rollback_projection_target(cap_rb_write, projection_name=pname, target_generation_id=1)
    assert exc_w.value.code == "ROLLBACK_GENERATION_DIVERGED"
    assert lifecycle.get_target(projection_name=pname).serving_generation_id == 2  # type: ignore[union-attr]

    # Build G3 (both G2 and G3 contain m_base and m_new).
    b3 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b3.build_id, worker_id="w-p02-3").cutover_completed

    # Subcase B: Missed RETIREMENT on G2 (retire m_new on G3 only) -> rollback to G2 MUST FAIL CLOSED!
    store.retire_memory_unit_belief(auth_ctx=ctx, memory_unit_id=m_new.memory_unit_id)
    worker.reconcile_once(projection_name=pname, generation_id=3)
    with pytest.raises(MemoryProjectionLifecycleError) as exc_ret:
        lifecycle.rollback_projection_target(
            issuer.issue(
                operator_user_id=plat_op,
                allowed_action="ROLLBACK_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=2,
            ),
            projection_name=pname,
            target_generation_id=2,
        )
    assert exc_ret.value.code == "ROLLBACK_GENERATION_DIVERGED"

    # Build G4 (G3 and G4 both match); then Subcase C: Missed DELETION on G3 (delete m_base on G4 only)!
    b4 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b4.build_id, worker_id="w-p02-4").cutover_completed
    store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m_base.memory_unit_id], execute_inline=False
    )
    worker.reconcile_once(projection_name=pname, generation_id=4)
    with pytest.raises(MemoryProjectionLifecycleError) as exc_del:
        lifecycle.rollback_projection_target(
            issuer.issue(
                operator_user_id=plat_op,
                allowed_action="ROLLBACK_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=3,
            ),
            projection_name=pname,
            target_generation_id=3,
        )
    assert exc_del.value.code == "ROLLBACK_GENERATION_DIVERGED"

    # Subcase D: Drain target -> rollback to G4 MUST FAIL CLOSED (INVALID_TARGET_STATUS_FOR_ROLLBACK)!
    lifecycle.drain_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="DRAIN_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    with pytest.raises(MemoryProjectionLifecycleError) as exc_drn:
        lifecycle.rollback_projection_target(
            issuer.issue(
                operator_user_id=plat_op,
                allowed_action="ROLLBACK_PROJECTION_TARGET",
                projection_name=pname,
                generation_id=4,
            ),
            projection_name=pname,
            target_generation_id=4,
        )
    assert exc_drn.value.code == "INVALID_TARGET_STATUS_FOR_ROLLBACK"


def test_stage5_remediation_p1_1_cancel_fanout_repromote_decomm_and_failed_build_recovery(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P1-1: active_generation_id stays on G1 during REBUILDING; cancel stops G2 fanout, allows G1 promote & G2 decomm; FAILED restores target status."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p11")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p11_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    decomm: GraphProjectionDecommissionService = svc["decomm"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))

    m0 = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="P1-1 seed unit",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p11_seed",
                entity_type="topic",
                canonical_key="p11_seed",
                label="P11Seed",
            )
        ],
    )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p11-1").cutover_completed
    lifecycle.promote_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="PROMOTE_PROJECTION_TARGET",
            projection_name=pname,
            generation_id=1,
        ),
        projection_name=pname,
        generation_id=1,
    )

    # Start G2 rebuild -> active_generation_id and serving_generation_id MUST stay 1!
    b2 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b2.generation_id == 2
    t_mid = lifecycle.get_target(projection_name=pname)
    assert t_mid is not None and t_mid.status == "REBUILDING"
    assert t_mid.active_generation_id == 1 and t_mid.serving_generation_id == 1

    # Write during REBUILDING -> producers fan out to BOTH G1 (serving) AND G2 (in-progress build)!
    m_during = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Written during G2 rebuild",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p11_during",
                entity_type="topic",
                canonical_key="p11_during",
                label="P11During",
            )
        ],
    )
    with stage5_env.db_pools.memory_connection() as conn:
        gens_during = [
            int(r["generation_id"])
            for r in conn.execute(
                """
                SELECT generation_id FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s AND target_projection_name = %s
                ORDER BY generation_id ASC
                """,
                (tid, m_during.memory_unit_id, pname),
            ).fetchall()
        ]
    assert gens_during == [1, 2]

    # Cancel G2 -> target returns to SHADOW(active=1, serving=1) and fan-out to G2 STOPS!
    cancelled = rebuilder.cancel_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="CANCEL_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
        build_id=b2.build_id,
    )
    assert cancelled.status == "CANCELLED"
    t_after_cancel = lifecycle.get_target(projection_name=pname)
    assert (
        t_after_cancel is not None
        and t_after_cancel.status == "SHADOW"
        and t_after_cancel.active_generation_id == 1
        and t_after_cancel.serving_generation_id == 1
    )

    m_after_cancel = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Written after G2 cancel",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p11_after_cancel",
                entity_type="topic",
                canonical_key="p11_after_cancel",
                label="P11AfterCancel",
            )
        ],
    )
    with stage5_env.db_pools.memory_connection() as conn:
        gens_after = [
            int(r["generation_id"])
            for r in conn.execute(
                """
                SELECT generation_id FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s AND target_projection_name = %s
                ORDER BY generation_id ASC
                """,
                (tid, m_after_cancel.memory_unit_id, pname),
            ).fetchall()
        ]
    assert gens_after == [1]  # ZERO fan-out to cancelled G2!

    # Old serving G1 can be promoted back to ACTIVE!
    promoted = lifecycle.promote_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="PROMOTE_PROJECTION_TARGET",
            projection_name=pname,
            generation_id=1,
        ),
        projection_name=pname,
        generation_id=1,
    )
    assert promoted.status == "ACTIVE" and promoted.serving_generation_id == 1

    # Drain any G2 outbox row, purge G2 in adapter, and decommission cancelled G2 WHILE G1 serves ACTIVE!
    worker.reconcile_once(projection_name=pname, generation_id=2)
    adapter.delete_unit_sources(
        projection_name=pname,
        generation_id=2,
        tenant_id=tid,
        memory_unit_id=m_during.memory_unit_id,
        source_version=10,
    )
    decomm_res = decomm.decommission_generation_verified_empty(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="DECOMMISSION_VERIFIED_EMPTY",
            projection_name=pname,
            generation_id=2,
        ),
        projection_name=pname,
        generation_id=2,
    )
    assert decomm_res.decommission_proof == "VERIFIED_EMPTY"
    assert lifecycle.get_target(projection_name=pname).status == "ACTIVE"  # type: ignore[union-attr]

    # Verify 5-source deletion barrier recognizes cancelled+decommissioned G2 cleanly!
    worker.reconcile_once(projection_name=pname, generation_id=1)
    del_req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m0.memory_unit_id], execute_inline=False
    )
    worker.reconcile_once(projection_name=pname, generation_id=1)
    s_done = store.reconcile_pending_deletions(tenant_id=tid, ignore_backoff=True)
    assert s_done.completed == 1
    assert (
        store.get_deletion_request(tenant_id=tid, deletion_request_id=del_req.deletion_request_id).status  # type: ignore[union-attr]
        == DeletionState.COMPLETED
    )

    # Failed build recovery: start G3 (monotonic!), seal G3 on adapter -> build FAILED & target restored to SHADOW(1)!
    b3 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b3.generation_id == 3
    adapter.seal_generation(projection_name=pname, generation_id=3)
    with pytest.raises(MemoryProjectionRebuildError) as exc_seal:
        rebuilder.run_build_to_completion(build_id=b3.build_id, worker_id="w-p11-3")
    assert exc_seal.value.code == "GENERATION_SEALED"
    assert rebuilder.get_build(build_id=b3.build_id).status == "FAILED"  # type: ignore[union-attr]
    t_after_fail = lifecycle.get_target(projection_name=pname)
    assert (
        t_after_fail is not None
        and t_after_fail.status == "SHADOW"
        and t_after_fail.active_generation_id == 1
        and t_after_fail.serving_generation_id == 1
    )


def test_stage5_remediation_p1_2_break_glass_entire_projection_blocks_rebuild_and_preserves_proof(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P1-2: Rebuild on ENTIRE_PROJECTION_DESTROYED target fails closed and keeps original break-glass proof valid."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p12")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p12_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    decomm: GraphProjectionDecommissionService = svc["decomm"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))

    m1 = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="Break-glass permanence unit",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p12_bg",
                entity_type="topic",
                canonical_key="p12_bg",
                label="P12BG",
            )
        ],
    )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p12").cutover_completed
    lifecycle.drain_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="DRAIN_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    decomm.decommission_entire_projection_break_glass(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
            projection_name=pname,
        ),
        projection_name=pname,
        reason="Cluster destroyed during incident ticket INC-5012",
    )

    cap_rb = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="START_PROJECTION_REBUILD",
        projection_name=pname,
    )
    with pytest.raises(MemoryProjectionRebuildError) as exc_bg:
        rebuilder.start_projection_rebuild(cap_rb, projection_name=pname)
    assert exc_bg.value.code == "PROJECTION_DESTROYED_BY_BREAK_GLASS"
    assert exc_bg.value.retryable is False

    # Capability was NOT consumed & target remains DISABLED with intact proof!
    t_after = lifecycle.get_target(projection_name=pname)
    assert (
        t_after is not None
        and t_after.status == "DISABLED"
        and t_after.decommission_proof == "OPERATOR_ATTESTED_DESTROYED"
    )
    with stage5_env.db_pools.memory_connection() as conn:
        consumed = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap_rb.capability_id,),
        ).fetchone()
    assert consumed is None

    # Subsequent deletion still recognizes the original ENTIRE_PROJECTION_DESTROYED break-glass proof!
    done_del = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m1.memory_unit_id], execute_inline=True
    )
    assert done_del.status == DeletionState.COMPLETED


def test_stage5_remediation_p1_3_catchup_incomplete_stays_in_catching_up_without_burning_cutover(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P1-3: Exhausting drain rounds with held outbox lease keeps build in CATCHING_UP with cutover_attempts=0."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p13")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p13_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    worker: GraphProjectionSyncWorker = svc["worker"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    rebuilder = ProjectionRebuildCoordinator(
        stage5_env.db_pools,
        store=store,
        worker=worker,
        authz_service=svc["authz"],
        audit_service=svc["audit"],
        adapters={pname: adapter},
        hmac_secret=_TEST_STAGE5_HMAC_SECRET,
        snapshot_batch_size=10,
        catchup_batch_size=1,
        max_catchup_drain_rounds=2,
        barrier_timeout_seconds=10.0,
        barrier_poll_interval_seconds=0.02,
    )

    m1 = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="P1-3 unit",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p13_u",
                entity_type="topic",
                canonical_key="p13_u",
                label="P13U",
            )
        ],
    )
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )

    # Inject an actively leased PROCESSING outbox row that outlasts max_catchup_drain_rounds=2!
    held_event_id = uuid4()
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload,
                status, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb,
                'PROCESSING', 'other-worker', %s, clock_timestamp() + interval '60 seconds'
            )
            """,
            (held_event_id, tid, m1.memory_unit_id, pname, uuid4()),
        )

    with pytest.raises(MemoryProjectionRebuildError) as exc_inc:
        rebuilder.run_build_to_completion(build_id=b.build_id, worker_id="w-p13")
    assert exc_inc.value.code == "CATCHUP_INCOMPLETE"
    assert exc_inc.value.retryable is True

    mid = rebuilder.get_build(build_id=b.build_id)
    assert mid is not None
    assert mid.status == "CATCHING_UP"
    assert mid.cutover_attempts == 0
    assert mid.lease_token is None

    # Once the held event finishes, retry completes cleanly!
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET status = 'PROCESSED', locked_until = NULL WHERE event_id = %s",
            (held_event_id,),
        )
    res_done = rebuilder.run_build_to_completion(build_id=b.build_id, worker_id="w-p13-retry")
    assert res_done.cutover_completed and res_done.status == "READY"


def test_stage5_remediation_p1_4_adversarial_absence_reports_fail_closed_drift_and_rebuild(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P1-4: Malformed/inconsistent/mismatched ProjectionAbsenceReport fails closed in both drift and rebuild."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p14")
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)
    pname = stage5_env.track_projection(f"proj_s5_p14_{uuid4().hex[:6]}")
    base_adapter = InMemoryDerivedGraphAdapter()

    class _AdversarialAbsenceAdapter:
        def __init__(self, inner: InMemoryDerivedGraphAdapter) -> None:
            self._inner = inner
            self.mode: str = "normal"

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def verify_unit_sources_absent(
            self,
            *,
            projection_name: str,
            generation_id: int,
            tenant_id: UUID,
            memory_unit_ids: Any,
            required_tombstone_versions: Any = None,
            timeout_seconds: float | None = None,
        ) -> ProjectionAbsenceReport:
            ids = tuple(memory_unit_ids)
            if self.mode == "absent_false_empty_units":
                return ProjectionAbsenceReport(
                    projection_name=projection_name,
                    generation_id=generation_id,
                    tenant_id=tenant_id,
                    checked_memory_unit_ids=ids,
                    absent=False,
                    remaining_unit_ids=(),
                    remaining_assertion_count=1,
                    remaining_edge_source_count=0,
                )
            if self.mode == "wrong_generation":
                return ProjectionAbsenceReport(
                    projection_name=projection_name,
                    generation_id=generation_id + 99,
                    tenant_id=tenant_id,
                    checked_memory_unit_ids=ids,
                    absent=True,
                )
            if self.mode == "incomplete_coverage":
                return ProjectionAbsenceReport(
                    projection_name=projection_name,
                    generation_id=generation_id,
                    tenant_id=tenant_id,
                    checked_memory_unit_ids=(),
                    absent=True,
                )
            return self._inner.verify_unit_sources_absent(
                projection_name=projection_name,
                generation_id=generation_id,
                tenant_id=tenant_id,
                memory_unit_ids=ids,
                required_tombstone_versions=required_tombstone_versions,
                timeout_seconds=timeout_seconds,
            )

    adv_adapter = _AdversarialAbsenceAdapter(base_adapter)
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adv_adapter},  # type: ignore[dict-item]
        openfga_platform_operators=(plat_op,),
    )
    store: MemoryFoundationStore = svc["store"]
    audit: AuditService = svc["audit"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]
    ctx = MemoryAuthContext(tenant_id=tid, actor_user_id=uid, actor_principal=format_ref("user", uid))

    # Create and delete a unit BEFORE target registration so a COMPLETED tombstone exists.
    m_del = store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="P1-4 tombstoned unit",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p14_del",
                entity_type="topic",
                canonical_key="p14_del",
                label="P14Del",
            )
        ],
    )
    assert (
        store.initiate_durable_deletion(
            auth_ctx=ctx, target_memory_unit_ids=[m_del.memory_unit_id], execute_inline=True
        ).status
        == DeletionState.COMPLETED
    )

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )

    # 1. Rebuild verification MUST fail closed on mismatched/incomplete/inconsistent absence reports!
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    adv_adapter.mode = "wrong_generation"
    with pytest.raises(MemoryProjectionRebuildError) as exc_wg:
        rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p14-wg")
    assert exc_wg.value.code == "ADAPTER_INVALID_RESPONSE"
    assert rebuilder.get_build(build_id=b1.build_id).status != "READY"  # type: ignore[union-attr]

    adv_adapter.mode = "incomplete_coverage"
    with pytest.raises(MemoryProjectionRebuildError) as exc_ic:
        rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p14-ic")
    assert exc_ic.value.code == "ADAPTER_INVALID_RESPONSE"

    # Let normal rebuild finish so we can test ProjectionDriftAuditor on the serving generation!
    adv_adapter.mode = "normal"
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p14-ok").cutover_completed

    auditor = ProjectionDriftAuditor(
        stage5_env.db_pools,
        store=store,
        audit_service=audit,
        adapters={pname: adv_adapter},  # type: ignore[arg-type]
    )

    # 2. Drift auditor: absent=False with empty remaining_unit_ids MUST NEVER report CLEAN or invent unit IDs!
    adv_adapter.mode = "absent_false_empty_units"
    rep_empty = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_empty is not None
    assert rep_empty.classification == "TOMBSTONE_LEAK"
    assert rep_empty.unverified_absence_batches == 1
    assert rep_empty.total_drift_count >= 1
    assert rep_empty.graph_delete_repairs_enqueued == 0  # Zero invented unit IDs!
    assert lifecycle.get_target(projection_name=pname).last_drift_count >= 1  # type: ignore[union-attr]

    # 3. Drift auditor: wrong generation_id -> ADAPTER_INVALID_RESPONSE, non-zero drift, zero invented repairs!
    adv_adapter.mode = "wrong_generation"
    rep_wg = auditor.audit_target(projection_name=pname, tenant_id=tid)
    assert rep_wg is not None
    assert rep_wg.classification == "ADAPTER_INVALID_RESPONSE"
    assert rep_wg.unverified_absence_batches == 1
    assert rep_wg.total_drift_count >= 1
    assert rep_wg.graph_delete_repairs_enqueued == 0


def test_stage5_remediation_p2_1_shadow_concurrency_saturation_shedding(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P2-1: Saturated shadow executor immediately sheds extra samples without queuing or delaying primary."""
    tid, (uid,) = stage5_env.seed_tenant_users(slug_prefix="s5p21")
    pname = stage5_env.track_projection(f"proj_s5_p21_{uuid4().hex[:6]}")
    svc = stage5_env.make_services(m0_settings, adapters={})
    store: MemoryFoundationStore = svc["store"]

    store.create_memory_unit(
        tenant_id=tid,
        created_by_user_id=uid,
        content="P2-1 shadow shedding fact",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:p21_shed",
                entity_type="topic",
                canonical_key="p21_shed",
                label="P21Shed",
            )
        ],
    )

    entered = threading.Event()
    release = threading.Event()
    call_count = 0
    count_lock = threading.Lock()

    class _BlockingShadowPort:
        def find_seed_entities(self, **kwargs: Any) -> tuple[Any, ...]:
            nonlocal call_count
            with count_lock:
                call_count += 1
            entered.set()
            release.wait(timeout=5.0)
            return store.graph_query_port.find_seed_entities(**kwargs)

        def traverse_subgraph(self, **kwargs: Any) -> Any:
            nonlocal call_count
            with count_lock:
                call_count += 1
            entered.set()
            release.wait(timeout=5.0)
            return store.graph_query_port.traverse_subgraph(**kwargs)

    shadow = ShadowGraphQueryAdapter(
        primary=store.graph_query_port,
        shadow_resolver=lambda: (pname, 1, _BlockingShadowPort()),  # type: ignore[arg-type]
        enabled=True,
        sample_rate=1.0,
        timeout_ms=150.0,
        max_concurrency=1,
    )
    try:
        # Call 1 occupies the single shadow slot and times out while worker remains blocked on `release`.
        res1 = shadow.find_seed_entities(tenant_id=tid, terms=("P21Shed",))
        assert {s.entity_id for s in res1} == {"topic:p21_shed"}
        assert entered.wait(timeout=2.0)
        assert shadow.stats["total_timeouts"] == 1

        # Calls 2..6 while saturated MUST shed immediately without waiting for timeout_ms or queuing!
        t0 = time.monotonic()
        for _ in range(3):
            r_seed = shadow.find_seed_entities(tenant_id=tid, terms=("P21Shed",))
            assert {s.entity_id for s in r_seed} == {"topic:p21_shed"}
        for _ in range(2):
            r_sub = shadow.traverse_subgraph(
                tenant_id=tid,
                query=GraphTraversalQuery(seed_entity_ids=("topic:p21_shed",), max_hops=1),
            )
            assert {e.entity_id for e in r_sub.entities} == {"topic:p21_shed"}
        elapsed = time.monotonic() - t0
        assert elapsed < 0.14  # Strictly faster than even a single 150ms shadow timeout!
        assert shadow.stats["total_shed"] == 5
        assert call_count == 1  # Zero extra calls queued!

        # Release blocked thread -> capacity is reliably restored for subsequent shadow calls!
        release.set()
        deadline = time.monotonic() + 2.0
        recovered = False
        while time.monotonic() < deadline:
            shadow.find_seed_entities(tenant_id=tid, terms=("P21Shed",))
            if shadow.stats["total_parity_matches"] >= 1:
                recovered = True
                break
            time.sleep(0.02)
        assert recovered is True
    finally:
        release.set()
        shadow.close()


def test_stage5_remediation_p2_2_pre_tx_pg_operator_drift_fairness_and_cutover_guards(
    stage5_env: _Stage5TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """P2-2: (a) PG operator checked before adapter probes; (b) rotating drift scans; (c) decomm-op monotonic gen, BIGINT overflow, REBUILDING cutover guard."""
    t1, (u1,) = stage5_env.seed_tenant_users(slug_prefix="s5p22a")
    t2, (u2,) = stage5_env.seed_tenant_users(slug_prefix="s5p22b")
    t3, (u3,) = stage5_env.seed_tenant_users(slug_prefix="s5p22c")
    op_fga_only = stage5_env.seed_platform_operator(grant_pg=False)
    plat_op = stage5_env.seed_platform_operator(grant_pg=True)

    pname = stage5_env.track_projection(f"proj_s5_p22_{uuid4().hex[:6]}")
    p_ovf = stage5_env.track_projection(f"proj_s5_p22_ovf_{uuid4().hex[:6]}")
    adapter = InMemoryDerivedGraphAdapter()
    svc = stage5_env.make_services(
        m0_settings,
        adapters={pname: adapter, p_ovf: adapter},
        openfga_platform_operators=(op_fga_only, plat_op),
    )
    store: MemoryFoundationStore = svc["store"]
    audit: AuditService = svc["audit"]
    lifecycle: ProjectionLifecycleService = svc["lifecycle"]
    rebuilder: ProjectionRebuildCoordinator = svc["rebuilder"]
    issuer: GlobalProjectionOperatorCapabilityIssuer = svc["issuer"]

    # (a) OpenFGA-only operator rejected BEFORE external adapter healthcheck probe!
    before_hc = adapter.operation_count("healthcheck")
    cap_fga = issuer.issue(
        operator_user_id=op_fga_only,
        allowed_action="REGISTER_PROJECTION_TARGET",
        projection_name=pname,
    )
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(cap_fga, projection_name=pname, backend_type="IN_MEMORY_TEST")
    assert adapter.operation_count("healthcheck") == before_hc  # Zero adapter probe!

    # Also verify nonexistent adapter name does NOT leak NO_ADAPTER_REGISTERED to PG-revoked operator!
    p_ghost = stage5_env.track_projection(f"proj_s5_p22_ghost_{uuid4().hex[:6]}")
    with pytest.raises(MemoryAuthorizationError):
        lifecycle.register_projection_target(
            issuer.issue(
                operator_user_id=op_fga_only,
                allowed_action="REGISTER_PROJECTION_TARGET",
                projection_name=p_ghost,
            ),
            projection_name=p_ghost,
            backend_type="IN_MEMORY_TEST",
        )

    # (b) Drift fairness: seed 3 tenants & 5 COMPLETED tombstones; rotating batch_size=2 tombstones / 1 tenant visits ALL!
    created_tombs: set[UUID] = set()
    for idx, (tid_i, uid_i) in enumerate(((t1, u1), (t2, u2), (t3, u3))):
        store.create_memory_unit(
            tenant_id=tid_i,
            created_by_user_id=uid_i,
            content=f"P2-2 active tenant {idx}",
            graph_entities=[
                GraphEntityAssertionInput(
                    entity_id=f"topic:p22_act_{idx}",
                    entity_type="topic",
                    canonical_key=f"p22_act_{idx}",
                    label=f"P22Act{idx}",
                )
            ],
        )
    ctx1 = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    for i in range(5):
        m_t = store.create_memory_unit(
            tenant_id=t1,
            created_by_user_id=u1,
            content=f"P2-2 tombstone {i}",
            graph_entities=[
                GraphEntityAssertionInput(
                    entity_id=f"topic:p22_tomb_{i}",
                    entity_type="topic",
                    canonical_key=f"p22_tomb_{i}",
                    label=f"P22Tomb{i}",
                )
            ],
        )
        assert (
            store.initiate_durable_deletion(
                auth_ctx=ctx1, target_memory_unit_ids=[m_t.memory_unit_id], execute_inline=True
            ).status
            == DeletionState.COMPLETED
        )
        created_tombs.add(m_t.memory_unit_id)

    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=pname,
        ),
        projection_name=pname,
        backend_type="IN_MEMORY_TEST",
    )
    b1 = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert rebuilder.run_build_to_completion(build_id=b1.build_id, worker_id="w-p22-1").cutover_completed

    seen_tombs: set[UUID] = set()
    tomb_batches: list[set[UUID]] = []
    seen_tenants: set[UUID] = set()
    tenant_batches: list[set[UUID]] = []

    class _RecordingAdapter:
        def __init__(self, inner: InMemoryDerivedGraphAdapter) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def verify_unit_sources_absent(self, **kwargs: Any) -> ProjectionAbsenceReport:
            batch_ids = set(kwargs["memory_unit_ids"])
            seen_tombs.update(batch_ids)
            tomb_batches.append(batch_ids)
            return self._inner.verify_unit_sources_absent(**kwargs)

        def compute_generation_digest(self, **kwargs: Any) -> Any:
            if kwargs.get("tenant_id") is not None:
                seen_tenants.add(kwargs["tenant_id"])
            return self._inner.compute_generation_digest(**kwargs)

    rec_adapter = _RecordingAdapter(adapter)
    # 1. Verify rotating tombstone keyset pagination over t1's 5 tombstones with batch_size=2 (3 passes cover all 5!).
    auditor_tomb = ProjectionDriftAuditor(
        stage5_env.db_pools,
        store=store,
        audit_service=audit,
        adapters={pname: rec_adapter},  # type: ignore[arg-type]
        tombstone_batch_size=2,
        tenant_batch_size=1,
    )
    for _ in range(3):
        auditor_tomb.audit_target(projection_name=pname, tenant_id=t1)
    assert created_tombs == seen_tombs
    assert [len(b) for b in tomb_batches] == [2, 2, 1]

    # 2. Verify rotating tenant keyset pagination across ALL tenants in PG without starving later tenants!
    with stage5_env.db_pools.memory_connection() as conn:
        total_tenants = int(
            conn.execute("SELECT COUNT(DISTINCT tenant_id) AS cnt FROM orbi_memory.memory_units").fetchone()["cnt"]  # type: ignore[index]
        )
    batch_sz = max(1, (total_tenants + 2) // 3)
    auditor_tenant = ProjectionDriftAuditor(
        stage5_env.db_pools,
        store=store,
        audit_service=audit,
        adapters={pname: rec_adapter},  # type: ignore[arg-type]
        tombstone_batch_size=50,
        tenant_batch_size=batch_sz,
    )
    for _ in range(4):
        rep_rot = auditor_tenant.audit_target(projection_name=pname)
        assert rep_rot is not None
        tenant_batches.append(set(seen_tenants))
        if {t1, t2, t3}.issubset(seen_tenants):
            break
    assert {t1, t2, t3}.issubset(seen_tenants)

    # (c.1) Decommission op history with higher generation_id=7 -> next rebuild allocates generation_id=8!
    t_row = lifecycle.get_target(projection_name=pname)
    assert t_row is not None
    cap_hist_id = uuid4()
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_global_operator_consumed_capabilities (
                capability_id, allowed_action, projection_name, generation_id,
                operator_user_id, issued_at, expires_at
            )
            VALUES (%s, 'DECOMMISSION_VERIFIED_EMPTY', %s, 7, %s, clock_timestamp() - interval '10s', clock_timestamp() + interval '50s')
            """,
            (cap_hist_id, pname, plat_op),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_decommission_ops (
                decommission_op_id, projection_name, generation_id, action, status,
                initiated_by_user_id, initiated_by_principal, capability_id,
                correlation_id, target_created_at_snapshot
            )
            VALUES (%s, %s, 7, 'DECOMMISSION_VERIFIED_EMPTY', 'COMMITTED', %s, %s, %s, %s, %s)
            """,
            (uuid4(), pname, plat_op, format_ref("user", plat_op), cap_hist_id, uuid4(), t_row.created_at),
        )
    b_next = rebuilder.start_projection_rebuild(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="START_PROJECTION_REBUILD",
            projection_name=pname,
        ),
        projection_name=pname,
    )
    assert b_next.generation_id == 8

    # (c.2) Atomic cutover requires target status == REBUILDING!
    claimed_n = rebuilder.claim_build_lease(build_id=b_next.build_id, worker_id="w-p22-cut")
    assert claimed_n is not None and claimed_n.lease_token is not None
    with stage5_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_builds SET status = 'VERIFYING' WHERE build_id = %s",
            (b_next.build_id,),
        )
        conn.execute(
            "UPDATE orbi_memory.memory_projection_targets SET status = 'SHADOW' WHERE projection_name = %s",
            (pname,),
        )
    with pytest.raises(MemoryProjectionRebuildError) as exc_not_rb:
        rebuilder._atomic_cutover_tx(
            build_id=b_next.build_id,
            projection_name=pname,
            generation_id=8,
            lease_token=claimed_n.lease_token,
            worker_id="w-p22-cut",
            post_cutover_status="SHADOW",
            correlation_id=uuid4(),
            lease_ttl_seconds=30.0,
        )
    assert exc_not_rb.value.code == "TARGET_NOT_REBUILDING"

    # (c.3) BIGINT generation overflow fails closed cleanly!
    lifecycle.register_projection_target(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="REGISTER_PROJECTION_TARGET",
            projection_name=p_ovf,
        ),
        projection_name=p_ovf,
        backend_type="IN_MEMORY_TEST",
    )
    audit.record_event(
        correlation_id=uuid4(),
        tenant_id=None,
        event_type="memory.projection.cutover",
        actor=format_ref("user", plat_op),
        outcome="SUCCESS",
        details={
            "projection_name": p_ovf,
            "generation_id": "9223372036854775807",
        },
    )
    with pytest.raises(MemoryProjectionRebuildError) as exc_ovf:
        rebuilder.start_projection_rebuild(
            issuer.issue(
                operator_user_id=plat_op,
                allowed_action="START_PROJECTION_REBUILD",
                projection_name=p_ovf,
            ),
            projection_name=p_ovf,
        )
    assert exc_ovf.value.code == "GENERATION_ID_OVERFLOW"
    assert exc_ovf.value.retryable is False



