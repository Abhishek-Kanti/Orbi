"""M6.7 Stage 3 acceptance, conformance, fault-injection, and real PG concurrency test suite.

Covers every requirement in the approved M6.7 Stage 3 v9 specification:
- DerivedGraphProjectionSyncPort 6-invariant atomicity contract & InMemoryDerivedGraphAdapter conformance.
- PostgreSQL zero-plaintext authoritative snapshot, keyset pagination, and canonical digest parity.
- Multi-hop Phase B authorization over derived graph views (blocking unauthorized intermediate bridges).
- Scoped (target_projection_name, generation_id) outbox claiming, P1/P2 sweeps, and stale-lease fencing.
- Dual DRAINING/DISABLED producer & worker policy (UPSERT/RETIRE stopped/cancelled; GRAPH_DELETE continues).
- Full-lineage deletion, multi-target barriers, late-overlapping & periodic deletion-receipt reconciliation,
  crash recovery, and terminal receipt immutability.
- Capability-gated GraphProjectionRecoveryOperatorService isolated from MemoryFoundationStore:
  HMAC-SHA256 verification, OpenFGA tenant#admin + PG OWNER defense-in-depth, single-use L8 consumption
  with retention protection, non-disclosure, Option A unchanged receipt state on replay, 3-case NULL-gen
  repair with non-lifecycle audit namespace, diagnostic sanitization & unexpected-exception stripping.
- Real multi-connection PostgreSQL concurrency tests:
  - Capability expiry while waiting on L2 / L7 locks & L8 unique-key contention -> rollback -> second clock_timestamp().
  - Concurrent duplicate capability consumption where Connection A commits.
  - App/DB clock disagreement proving PostgreSQL clock_timestamp() governs acceptance.
  - Stage A -> Stage B drift across generation_id, routing fields, source_version, event_seq, memory_unit_id,
    tenant_id, and concurrent referencing deletion-request creation.
  - Exceptional E_phase2 (L7->L6) interleaving against receipt reconciler, worker, replay, and repair with zero deadlocks.
"""

from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    CAPABILITY_CONSUMER_NAME,
    DeadLetteredGraphProjectionEvent,
    DeletionState,
    DerivedGraphProjectionSyncPort,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphProjectionAdapterError,
    GraphProjectionAdapterUnavailableError,
    GraphProjectionErrorCategory,
    GraphProjectionRecoveryOperatorService,
    GraphProjectionSyncWorker,
    GraphTraversalQuery,
    InMemoryDerivedGraphAdapter,
    LeaseBudgetExceededError,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryDeletionDerivedTargetPendingError,
    MemoryDeletionError,
    MemoryFoundationStore,
    MemoryNotFoundError,
    MemoryProjectionRepairError,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionOperatorCapabilityIssuer,
    StubEmbeddingAdapter,
    VisibilityScope,
    authorize_and_reconstruct_graph,
    format_projection_error,
    sanitize_projection_diagnostic_text,
    validate_and_sanitize_operator_reason,
)
from orbi.modules.mod15_audit import AuditService

_TEST_OPERATOR_HMAC_SECRET = "stage3-test-operator-hmac-secret-0123456789abcdef"


class _Stage3TestEnv:
    """Hermetic helper tracking tenants, OpenFGA clients, targets, and synthetic audits."""

    def __init__(self, db_pools: DatabasePools) -> None:
        self.db_pools = db_pools
        self.tenant_ids: list[UUID] = []
        self.tenant_user_roles: list[tuple[UUID, UUID, str]] = []
        self.projection_names: set[str] = set()
        self.synthetic_audit_ids: set[UUID] = set()
        self.clients: list[OpenFGAClient] = []

    def seed_tenant_users(
        self,
        *,
        slug_prefix: str = "m67s3",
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

    def make_store(
        self,
        m0_settings: OrbiSettings,
        *,
        grant_openfga_admins: bool = True,
        adapters: dict[str, InMemoryDerivedGraphAdapter] | None = None,
    ) -> tuple[OpenFGAClient, AuthorizationService, AuditService, MemoryFoundationStore]:
        audit = AuditService(self.db_pools)
        client = OpenFGAClient(
            m0_settings.openfga_api_url,
            timeout_seconds=m0_settings.openfga_timeout_seconds,
        )
        self.clients.append(client)
        authz = AuthorizationService(
            self.db_pools,
            client,
            store_name=f"orbi-m67-s3-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="system:m67_s3_test")
        if self.tenant_user_roles:
            writes: list[TupleKey] = []
            for tid, uid, role in self.tenant_user_roles:
                rel = "admin" if (role.upper() == "OWNER" and grant_openfga_admins) else "member"
                writes.append(
                    TupleKey(
                        user=format_ref("user", uid),
                        relation=rel,
                        object=format_ref("tenant", tid),
                    )
                )
            authz.update_policy_tuples(writes=writes)
        store = MemoryFoundationStore(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=StubEmbeddingAdapter(),
            derived_projection_adapters=adapters,
        )
        return client, authz, audit, store

    def register_target(
        self,
        *,
        projection_name: str,
        status: str = "ACTIVE",
        active_generation_id: int = 1,
        serving_generation_id: int | None = 1,
        decommissioned_at: datetime | None = None,
        decommission_proof: str | None = None,
        decommission_reason: str | None = None,
        last_verified_at: datetime | None = None,
    ) -> str:
        self.projection_names.add(projection_name)
        with self.db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_targets (
                    projection_name, projection_kind, backend_type, status,
                    active_generation_id, serving_generation_id,
                    decommissioned_at, decommission_proof, decommission_reason,
                    last_verified_at, last_drift_count
                )
                VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', %s, %s, %s, %s, %s, %s, %s, 0)
                """,
                (
                    projection_name,
                    status,
                    active_generation_id,
                    serving_generation_id,
                    decommissioned_at,
                    decommission_proof,
                    decommission_reason,
                    last_verified_at,
                ),
            )
        return projection_name

    def db_now(self) -> datetime:
        with self.db_pools.memory_connection() as conn:
            row = conn.execute("SELECT clock_timestamp() AS ts").fetchone()
            assert row is not None
            return row["ts"]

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
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_builds WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))
        if self.synthetic_audit_ids or self.projection_names:
            with self.db_pools.app_connection() as conn:
                conn.execute("SET LOCAL session_replication_role = 'replica'")
                if self.synthetic_audit_ids:
                    conn.execute(
                        "DELETE FROM orbi_app.audit_events WHERE audit_event_id = ANY(%s)",
                        (list(self.synthetic_audit_ids),),
                    )
                if self.projection_names:
                    conn.execute(
                        """
                        DELETE FROM orbi_app.audit_events
                        WHERE event_type LIKE 'memory.projection.%%'
                          AND details ->> 'projection_name' = ANY(%s)
                        """,
                        (list(self.projection_names),),
                    )


@pytest.fixture()
def stage3_env(db_pools: DatabasePools) -> Any:
    env = _Stage3TestEnv(db_pools)
    try:
        yield env
    finally:
        env.cleanup()


def _create_unit_with_graph(
    store: MemoryFoundationStore,
    auth_ctx: MemoryAuthContext,
    *,
    content: str,
    entities: tuple[GraphEntityAssertionInput, ...],
    edges: tuple[GraphEdgeInput, ...] = (),
    visibility: VisibilityScope = VisibilityScope.PRIVATE_USER,
    sharing_basis: str | None = None,
) -> Any:
    return store.create_memory_unit(
        tenant_id=auth_ctx.tenant_id,
        created_by_user_id=auth_ctx.actor_user_id,
        content=content,
        summary=f"Summary: {content[:32]}",
        proposed_visibility=visibility,
        explicit_user_confirmation=(visibility == VisibilityScope.SHARED_TENANT or bool(sharing_basis)),
        graph_entities=entities,
        graph_edges=edges,
    )


# ===========================================================================
# GROUP 1: Adapter 6-Invariant Atomicity, PG Snapshot/Keyset/Digest, Multi-Hop Authz
# ===========================================================================


def test_inmemory_adapter_six_invariants_and_isolation() -> None:
    adapter = InMemoryDerivedGraphAdapter()
    assert isinstance(adapter, DerivedGraphProjectionSyncPort)
    assert adapter.is_production_adapter is False

    t1, t2 = uuid4(), uuid4()
    u1, u2 = uuid4(), uuid4()
    edge_id = uuid4()

    snap_u1_v2 = ProjectedUnitSnapshot(
        tenant_id=t1,
        memory_unit_id=u1,
        source_version=2,
        deletion_state="ACTIVE",
        is_retired=False,
        entities=(
            ProjectedEntityAssertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="alice",
                memory_unit_id=u1,
                label="Alice",
                asserted_entity_type="person",
                asserted_canonical_key="alice",
            ),
            ProjectedEntityAssertion(
                entity_id="org:acme",
                entity_type="organization",
                canonical_key="acme",
                memory_unit_id=u1,
                label="Acme",
                asserted_entity_type="organization",
                asserted_canonical_key="acme",
            ),
        ),
        edges=(
            ProjectedEdgeSource(
                edge_id=edge_id,
                from_entity_id="person:alice",
                predicate="works_at",
                to_entity_id="org:acme",
                memory_unit_id=u1,
                attributes={"role": "eng"},
            ),
        ),
    )
    res1 = adapter.upsert_unit_projection(projection_name="p1", generation_id=1, snapshot=snap_u1_v2)
    assert res1.applied is True and res1.applied_version == 2

    # Invariant 1: Stale version v1 rejected without mutating v2 facts.
    snap_u1_v1 = replace(snap_u1_v2, source_version=1, entities=(), edges=())
    res_stale = adapter.upsert_unit_projection(
        projection_name="p1", generation_id=1, snapshot=snap_u1_v1
    )
    assert res_stale.applied is False and res_stale.stale_rejected is True and res_stale.applied_version == 2
    assert adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_ids=[u1]
    ).absent is False

    # Invariant 4: Multi-source shared edge/entity preservation when u2 also asserts the same edge.
    snap_u2_v1 = ProjectedUnitSnapshot(
        tenant_id=t1,
        memory_unit_id=u2,
        source_version=1,
        deletion_state="ACTIVE",
        is_retired=False,
        entities=(
            ProjectedEntityAssertion(
                entity_id="person:alice",
                entity_type="person",
                canonical_key="alice",
                memory_unit_id=u2,
                label="Alice (u2)",
                asserted_entity_type="person",
                asserted_canonical_key="alice",
            ),
        ),
        edges=(
            ProjectedEdgeSource(
                edge_id=edge_id,
                from_entity_id="person:alice",
                predicate="works_at",
                to_entity_id="org:acme",
                memory_unit_id=u2,
            ),
        ),
    )
    adapter.upsert_unit_projection(projection_name="p1", generation_id=1, snapshot=snap_u2_v1)

    # Invariant 5: Strict tenant & generation isolation.
    assert adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=2, tenant_id=t1, memory_unit_ids=[u1, u2]
    ).absent is True
    assert adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t2, memory_unit_ids=[u1, u2]
    ).absent is True

    # Delete u1 at v_del=3: u1 purged, u2 preserved on shared entity & edge!
    del_u1 = adapter.delete_unit_sources(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_id=u1, source_version=3
    )
    assert del_u1.applied is True and del_u1.applied_version == 3
    assert adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_ids=[u1]
    ).absent is True
    # Complete-lineage check for [u1, u2] MUST still report absent=False because u2 remains!
    rep_both = adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_ids=[u1, u2]
    )
    assert rep_both.absent is False and rep_both.remaining_unit_ids == (u2,)

    # Invariant 2: Permanent tombstone fence blocks resurrection of u1 even at higher version v4!
    snap_u1_v4 = replace(snap_u1_v2, source_version=4)
    res_resurrect = adapter.upsert_unit_projection(
        projection_name="p1", generation_id=1, snapshot=snap_u1_v4
    )
    assert res_resurrect.applied is False and res_resurrect.tombstoned_rejected is True
    assert adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_ids=[u1]
    ).absent is True

    # Deleting u2 now cleans up orphaned edge and entities completely.
    adapter.delete_unit_sources(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_id=u2, source_version=2
    )
    rep_after = adapter.verify_unit_sources_absent(
        projection_name="p1", generation_id=1, tenant_id=t1, memory_unit_ids=[u1, u2]
    )
    assert rep_after.absent is True and rep_after.remaining_assertion_count == 0
    digest = adapter.compute_generation_digest(projection_name="p1", generation_id=1, tenant_id=t1)
    assert digest.unit_count == 0 and digest.assertion_count == 0 and digest.edge_source_count == 0


def test_pg_snapshot_keyset_digest_parity_and_zero_plaintext(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, [u1_owner] = stage3_env.seed_tenant_users(slug_prefix="s3snap1", roles=("OWNER",))
    _, _, _, store = stage3_env.make_store(m0_settings)
    ctx = MemoryAuthContext(
        tenant_id=t1, actor_user_id=u1_owner, actor_principal=format_ref("user", u1_owner)
    )

    m_active_1 = _create_unit_with_graph(
        store,
        ctx,
        content="SECRET_PLAINTEXT_ALPHA_999",
        entities=(
            GraphEntityAssertionInput("person:a", "person", "a", label="Person A", attributes={"score": 0.9}),
            GraphEntityAssertionInput("city:nyc", "location", "nyc", label="NYC"),
        ),
        edges=(GraphEdgeInput("person:a", "lives_in", "city:nyc", attributes={"since": 2024}),),
    )
    m_active_2 = _create_unit_with_graph(
        store,
        ctx,
        content="SECRET_PLAINTEXT_BETA_888",
        entities=(GraphEntityAssertionInput("person:b", "person", "b", label="Person B"),),
    )
    m_retired = _create_unit_with_graph(
        store,
        ctx,
        content="SECRET_PLAINTEXT_RETIRED_777",
        entities=(GraphEntityAssertionInput("person:old", "person", "old", label="Old"),),
    )
    store.retire_memory_unit_belief(auth_ctx=ctx, memory_unit_id=m_retired.memory_unit_id)

    # Verify zero-plaintext snapshot contract
    snap1 = store.graph_fact_store.load_unit_projection_snapshot(
        tenant_id=t1, memory_unit_id=m_active_1.memory_unit_id
    )
    assert snap1 is not None
    assert not hasattr(snap1, "content") and not hasattr(snap1, "summary")
    assert "SECRET_PLAINTEXT_ALPHA_999" not in repr(snap1)
    assert len(snap1.entities) == 2 and len(snap1.edges) == 1

    # Retired unit snapshot returns empty entities/edges
    snap_ret = store.graph_fact_store.load_unit_projection_snapshot(
        tenant_id=t1, memory_unit_id=m_retired.memory_unit_id
    )
    assert snap_ret is not None and snap_ret.is_retired is True
    assert snap_ret.entities == () and snap_ret.edges == ()

    # Deterministic keyset pagination with page size 1
    seen_ids: list[UUID] = []
    cur_t: UUID | None = None
    cur_u: UUID | None = None
    adapter = InMemoryDerivedGraphAdapter()
    while True:
        page = store.graph_fact_store.load_projection_unit_keyset_page(
            limit=1, tenant_id=t1, after_tenant_id=cur_t, after_memory_unit_id=cur_u, active_only=True
        )
        for snap in page.units:
            seen_ids.append(snap.memory_unit_id)
            adapter.upsert_unit_projection(projection_name="pg_parity", generation_id=1, snapshot=snap)
        if not page.has_more:
            break
        cur_t = page.next_cursor_tenant_id
        cur_u = page.next_cursor_memory_unit_id

    assert set(seen_ids) == {m_active_1.memory_unit_id, m_active_2.memory_unit_id}
    assert len(seen_ids) == 2

    # Exact canonical digest parity between PG authoritative store and InMemoryDerivedGraphAdapter!
    pg_digest = store.graph_fact_store.compute_authoritative_projection_digest(tenant_id=t1)
    mem_digest = adapter.compute_generation_digest(
        projection_name="pg_parity", generation_id=1, tenant_id=t1
    )
    assert pg_digest == mem_digest
    assert pg_digest.unit_count == 2
    assert pg_digest.assertion_count == 3
    assert pg_digest.edge_source_count == 1


def test_derived_projection_multihop_authz_blocks_unauthorized_intermediate_node(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id, member_id] = stage3_env.seed_tenant_users(
        slug_prefix="s3mhop", roles=("OWNER", "MEMBER")
    )
    _, _, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_mhop_{uuid4().hex[:6]}", status="ACTIVE")
    adapter = InMemoryDerivedGraphAdapter()
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pname: adapter}, audit_service=audit
    )
    store._derived_projection_adapters[pname] = adapter

    owner_ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    member_ctx = MemoryAuthContext(tid, member_id, format_ref("user", member_id))

    # Shared A, Private B (owner only!), Shared C, with private bridge edges A->B and B->C.
    _create_unit_with_graph(
        store,
        owner_ctx,
        content="Shared node A",
        visibility=VisibilityScope.SHARED_TENANT,
        sharing_basis="explicit_user_confirmation",
        entities=(GraphEntityAssertionInput("node:a", "topic", "node_a", label="Node A"),),
    )
    _create_unit_with_graph(
        store,
        owner_ctx,
        content="Shared node C",
        visibility=VisibilityScope.SHARED_TENANT,
        sharing_basis="explicit_user_confirmation",
        entities=(GraphEntityAssertionInput("node:c", "topic", "node_c", label="Node C"),),
    )
    _create_unit_with_graph(
        store,
        owner_ctx,
        content="Private secret bridge B connecting A to C",
        visibility=VisibilityScope.PRIVATE_USER,
        entities=(GraphEntityAssertionInput("node:b", "topic", "secret_b", label="Secret B"),),
        edges=(
            GraphEdgeInput("node:a", "linked_to", "node:b"),
            GraphEdgeInput("node:b", "linked_to", "node:c"),
        ),
    )
    worker.reconcile_once(worker_id="w-mhop")

    qview = adapter.query_view(projection_name=pname, generation_id=1)
    raw_sub = qview.traverse_subgraph(
        tenant_id=tid, query=GraphTraversalQuery(seed_entity_ids=("node:a",), max_hops=2)
    )
    # Raw derived graph has A, B, C and both edges; Phase B authorization MUST block B and C for member!
    assert {e.entity_id for e in raw_sub.entities} == {"node:a", "node:b", "node:c"}

    member_res = authorize_and_reconstruct_graph(
        subgraph=raw_sub,
        authz_gate=store._authz_gate,
        auth_ctx=member_ctx,
        max_hops=2,
    )
    assert {e.entity_id for e in member_res.entities} == {"node:a"}
    assert len(member_res.edges) == 0
    assert len(member_res.paths) == 0

    owner_res = authorize_and_reconstruct_graph(
        subgraph=raw_sub,
        authz_gate=store._authz_gate,
        auth_ctx=owner_ctx,
        max_hops=2,
    )
    assert {e.entity_id for e in owner_res.entities} == {"node:a", "node:b", "node:c"}
    assert len(owner_res.edges) == 2


# ===========================================================================
# GROUP 2: Scoped Claims/Sweeps, Dual DRAINING Policy, Stale Fencing, Container
# ===========================================================================


def test_scoped_claims_sweeps_and_concurrent_same_unit_serialization(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3scope", roles=("OWNER",))
    _, _, audit, store = stage3_env.make_store(m0_settings)
    p1 = stage3_env.register_target(projection_name=f"s3_p1_{uuid4().hex[:6]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    p2 = stage3_env.register_target(projection_name=f"s3_p2_{uuid4().hex[:6]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))

    unit = _create_unit_with_graph(
        store,
        ctx,
        content="Scoped claim unit",
        entities=(GraphEntityAssertionInput("ent:x", "topic", "x", label="X"),),
    )
    # Add a second event for (p1, G1) on same unit + an event for (p1, G2).
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 2, '{}'::jsonb, 'PENDING'),
                   (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 2, 1, '{}'::jsonb, 'PENDING')
            """,
            (uuid4(), tid, unit.memory_unit_id, p1, uuid4(), tid, unit.memory_unit_id, p1),
        )

    # Real 2-thread PostgreSQL concurrent claim race for (p1, G1): at most ONE active lease for (unit, p1, G1)!
    barrier = threading.Barrier(2)

    def _claim(worker_name: str) -> list[dict[str, Any]]:
        barrier.wait(timeout=5.0)
        return store._claim_outbox_batch_tx(
            target_consumer="GRAPH_PROJECTION",
            legacy_op_type="GRAPH_UPSERT",
            worker_id=worker_name,
            batch_size=5,
            lease_ttl_seconds=30.0,
            max_attempts=5,
            ignore_backoff=True,
            tenant_id=tid,
            target_projection_name=p1,
            generation_id=1,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_claim, "w1")
        f2 = pool.submit(_claim, "w2")
        c1, c2 = f1.result(timeout=10.0), f2.result(timeout=10.0)

    assert len(c1) + len(c2) == 1

    # Meanwhile, (p1, G2) and (p2, G1) CAN be claimed independently for the exact same unit!
    c_g2 = store._claim_outbox_batch_tx(
        target_consumer="GRAPH_PROJECTION",
        legacy_op_type="GRAPH_UPSERT",
        worker_id="w-g2",
        batch_size=5,
        lease_ttl_seconds=30.0,
        max_attempts=5,
        ignore_backoff=True,
        tenant_id=tid,
        target_projection_name=p1,
        generation_id=2,
    )
    c_p2 = store._claim_outbox_batch_tx(
        target_consumer="GRAPH_PROJECTION",
        legacy_op_type="GRAPH_UPSERT",
        worker_id="w-p2",
        batch_size=5,
        lease_ttl_seconds=30.0,
        max_attempts=5,
        ignore_backoff=True,
        tenant_id=tid,
        target_projection_name=p2,
        generation_id=1,
    )
    assert len(c_g2) == 1 and len(c_p2) == 1

    # Verify P1 (cancel_requested) beats P2 (exhausted attempts) scoped to (p1, G1).
    p1_ev_id = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                cancel_requested, payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 3, 5, TRUE, '{}'::jsonb, 'PENDING')
            """,
            (p1_ev_id, tid, unit.memory_unit_id, p1),
        )
    sc, sd = store._sweep_cancelled_and_exhausted_outbox_rows(
        target_consumer="GRAPH_PROJECTION",
        legacy_op_type="GRAPH_UPSERT",
        max_attempts=5,
        batch_size=10,
        actor="system:test",
        correlation_id=uuid4(),
        tenant_id=tid,
        target_projection_name=p1,
        generation_id=1,
    )
    assert sc == 1 and sd == 0
    with stage3_env.db_pools.memory_connection() as conn:
        st = conn.execute(
            "SELECT status FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (p1_ev_id,),
        ).fetchone()
    assert st is not None and st["status"] == "CANCELLED"


def test_dual_draining_and_disabled_producer_and_worker_policy(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3drain", roles=("OWNER",))
    _, _, audit, store = stage3_env.make_store(m0_settings)
    p_active = stage3_env.register_target(projection_name=f"s3_act_{uuid4().hex[:6]}", status="ACTIVE")
    p_draining = stage3_env.register_target(projection_name=f"s3_drn_{uuid4().hex[:6]}", status="DRAINING")
    p_disabled = stage3_env.register_target(
        projection_name=f"s3_dis_{uuid4().hex[:6]}", status="DISABLED", serving_generation_id=None
    )
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))

    # 1. Producers emit GRAPH_UPSERT only for ACTIVE (NOT DRAINING or DISABLED).
    unit = _create_unit_with_graph(
        store,
        ctx,
        content="Dual draining test",
        entities=(GraphEntityAssertionInput("ent:d", "topic", "d", label="D"),),
    )
    with stage3_env.db_pools.memory_connection() as conn:
        projs = [
            r["target_projection_name"]
            for r in conn.execute(
                """
                SELECT target_projection_name
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s AND target_consumer = 'GRAPH_PROJECTION'
                """,
                (tid, unit.memory_unit_id),
            ).fetchall()
        ]
    assert projs == [p_active]

    # 2. Switch p_active -> DRAINING BEFORE worker processes its queued GRAPH_UPSERT;
    #    worker MUST CANCEL the queued GRAPH_UPSERT without calling the adapter!
    adapter_act = InMemoryDerivedGraphAdapter()
    adapter_drn = InMemoryDerivedGraphAdapter()
    adapter_dis = InMemoryDerivedGraphAdapter()
    # Stage 4 Investigation A + G.5: permanently seal DISABLED target before live absence verification
    # so no delayed pre-disable write can resurrect facts after COMPLETED.
    adapter_dis.seal_generation(projection_name=p_disabled, generation_id=1)
    store._derived_projection_adapters.update(
        {p_active: adapter_act, p_draining: adapter_drn, p_disabled: adapter_dis}
    )
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools,
        store=store,
        adapters={p_active: adapter_act, p_draining: adapter_drn, p_disabled: adapter_dis},
        audit_service=audit,
    )
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_targets SET status = 'DRAINING' WHERE projection_name = %s",
            (p_active,),
        )
    summary = worker.reconcile_once(worker_id="w-drain", reconcile_receipts=False)
    assert summary.cancelled_draining_or_deleted == 1
    assert adapter_act.operation_count("upsert_unit_projection") == 0

    # 3. GRAPH_DELETE MUST still be emitted for DRAINING targets and processed by worker -> VERIFIED_ABSENT!
    req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[unit.memory_unit_id], execute_inline=False
    )
    with stage3_env.db_pools.memory_connection() as conn:
        gd_projs = {
            r["target_projection_name"]
            for r in conn.execute(
                """
                SELECT target_projection_name
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'GRAPH_DELETE'
                """,
                (tid, unit.memory_unit_id),
            ).fetchall()
        }
    assert {p_active, p_draining}.issubset(gd_projs)

    res_del = worker.reconcile_once(worker_id="w-drain-del", reconcile_receipts=True)
    assert res_del.processed >= 2
    assert adapter_act.operation_count("delete_unit_sources") == 1
    assert adapter_drn.operation_count("delete_unit_sources") == 1

    # All 3 targets (including DISABLED verified absent via reconciler!) reach VERIFIED_ABSENT -> COMPLETED!
    with stage3_env.db_pools.memory_connection() as conn:
        rec_statuses = {
            r["projection_name"]: r["status"]
            for r in conn.execute(
                """
                SELECT projection_name, status
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                """,
                (req.deletion_request_id,),
            ).fetchall()
        }
    assert rec_statuses == {
        p_active: "VERIFIED_ABSENT",
        p_draining: "VERIFIED_ABSENT",
        p_disabled: "VERIFIED_ABSENT",
    }
    del_sum = store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid)
    assert del_sum.completed == 1


def test_worker_stale_lease_fencing_lease_budget_and_container_wiring(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3stale", roles=("OWNER",))
    _, _, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_stl_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))

    unit = _create_unit_with_graph(
        store,
        ctx,
        content="Stale lease unit",
        entities=(GraphEntityAssertionInput("ent:stl", "topic", "stl", label="Stl"),),
    )

    # 1. Lease budget exceeded BEFORE adapter I/O -> never invokes adapter!
    now_clock = [100.0]

    def _advance_clock(_claimed: Any) -> None:
        now_clock[0] += 50.0  # past 30s lease TTL

    adapter_budget = InMemoryDerivedGraphAdapter()
    worker_budget = GraphProjectionSyncWorker(
        stage3_env.db_pools,
        store=store,
        adapters={pname: adapter_budget},
        audit_service=audit,
        lease_ttl_seconds=30.0,
        monotonic_clock=lambda: now_clock[0],
        on_before_adapter_io=_advance_clock,
    )
    sum_b = worker_budget.reconcile_once(worker_id="w-budget", ignore_backoff=True, reconcile_receipts=False)
    assert sum_b.retried == 1
    assert adapter_budget.operation_count("upsert_unit_projection") == 0

    # 2. Stale worker fencing: Worker 1 pauses after adapter I/O; lease expires; Worker 2 reclaims & completes;
    #    Worker 1 returns "stale_lease" and cannot overwrite PROCESSED row.
    adapter_fence = InMemoryDerivedGraphAdapter()

    def _steal_lease(claimed: Any) -> None:
        with stage3_env.db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET locked_until = now() - interval '5 seconds'
                WHERE event_id = %s
                """,
                (claimed["event_id"],),
            )
        w2 = GraphProjectionSyncWorker(
            stage3_env.db_pools,
            store=store,
            adapters={pname: adapter_fence},
            audit_service=audit,
        )
        s2 = w2.reconcile_once(worker_id="w2-stealer", ignore_backoff=True, reconcile_receipts=False)
        assert s2.processed == 1

    w1 = GraphProjectionSyncWorker(
        stage3_env.db_pools,
        store=store,
        adapters={pname: adapter_fence},
        audit_service=audit,
        on_after_adapter_io=_steal_lease,
    )
    s1 = w1.reconcile_once(worker_id="w1-stale", ignore_backoff=True, reconcile_receipts=False)
    assert s1.stale_lease == 1 and s1.processed == 0

    # 3. Container wiring check: no auto-wired non-production adapter by default; works when explicitly injected.
    settings_mem = m0_settings.model_copy(
        update={"memory_tools_enabled": True, "enable_background_workers": False, "telegram_enabled": False}
    )
    c_default = OrbiRuntimeContainer(settings_mem)
    c_injected = OrbiRuntimeContainer(settings_mem, graph_projection_adapters={pname: adapter_fence})
    assert c_default._injected_graph_projection_adapters is None
    assert c_injected._injected_graph_projection_adapters == {pname: adapter_fence}


# ===========================================================================
# GROUP 3: Multi-Target Barrier, Late-Overlap Receipt Reconciliation, Option A Replay
# ===========================================================================


def test_late_overlapping_deletion_receipt_reconciliation_and_crash_recovery(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3late", roles=("OWNER",))
    _, _, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_late_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    adapter = InMemoryDerivedGraphAdapter()
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pname: adapter}, audit_service=audit
    )
    store._derived_projection_adapters[pname] = adapter

    # Create U1, then supersede U1 -> U2 (verified lineage U2 -> superseded U1).
    u1 = _create_unit_with_graph(
        store,
        ctx,
        content="Initial belief U1",
        entities=(GraphEntityAssertionInput("ent:u1", "topic", "u1", label="U1"),),
    )
    u2 = _create_unit_with_graph(
        store,
        ctx,
        content="Updated belief U2",
        entities=(GraphEntityAssertionInput("ent:u2", "topic", "u2", label="U2"),),
    )
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_units
            SET recorded_to = now(), superseded_by = %s
            WHERE tenant_id = %s AND memory_unit_id = %s
            """,
            (u2.memory_unit_id, tid, u1.memory_unit_id),
        )

    worker.reconcile_once(worker_id="w-seed")

    # Step 1: R1 deletes U1 -> GRAPH_DELETE(U1) PROCESSED -> R1 reaches VERIFIED_ABSENT & COMPLETED!
    r1 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id], execute_inline=False)
    worker.reconcile_once(worker_id="w-r1")
    d1 = store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid)
    assert d1.completed == 1
    assert store.get_deletion_request(tenant_id=tid, deletion_request_id=r1.deletion_request_id).status == DeletionState.COMPLETED

    # Step 2: Later R2 targets U2 (and also explicitly includes U1); U1's GRAPH_DELETE is ALREADY PROCESSED!
    r2 = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[u2.memory_unit_id, u1.memory_unit_id], execute_inline=False
    )

    # Simulate crash between Phase 2 adapter verification and Phase 3 receipt TX on first attempt!
    crash_once = [True]

    def _crash_before_receipt(_req_id: UUID, _pn: str, _gen: int) -> None:
        if crash_once[0]:
            crash_once[0] = False
            raise RuntimeError("Simulated crash before Phase 3 receipt TX")

    crashing_worker = GraphProjectionSyncWorker(
        stage3_env.db_pools,
        store=store,
        adapters={pname: adapter},
        audit_service=audit,
        on_before_receipt_tx=_crash_before_receipt,
    )
    with pytest.raises(RuntimeError, match="Simulated crash"):
        crashing_worker.reconcile_once(worker_id="w-crash")

    # Receipt is still PENDING after crash, while GRAPH_DELETE(U2) is already PROCESSED!
    with stage3_env.db_pools.memory_connection() as conn:
        st_mid = conn.execute(
            """
            SELECT status FROM orbi_memory.memory_deletion_target_states
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r2.deletion_request_id, pname),
        ).fetchone()
    assert st_mid is not None and st_mid["status"] == "PENDING"

    # Recovery sweep (periodic reconcile_deletion_receipts) finishes R2 -> VERIFIED_ABSENT -> COMPLETED!
    rec_sum = worker.reconcile_deletion_receipts(tenant_id=tid, projection_name=pname, generation_id=1)
    assert rec_sum.verified_absent == 1

    # Repeated sweep preserves terminal VERIFIED_ABSENT (never regresses even if adapter fails!).
    adapter.set_healthy(False)
    outcome_repeat = worker.reconcile_deletion_receipt_for_request(
        tenant_id=tid,
        deletion_request_id=r2.deletion_request_id,
        projection_name=pname,
        generation_id=1,
    )
    assert outcome_repeat == "already_terminal"
    adapter.set_healthy(True)

    d2 = store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid)
    assert d2.completed == 1


def test_dead_lettered_graph_delete_option_a_replay_and_full_recovery(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3dlq", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_dlq_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    adapter = InMemoryDerivedGraphAdapter()
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pname: adapter}, audit_service=audit, max_attempts=2
    )
    store._derived_projection_adapters[pname] = adapter
    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    unit = _create_unit_with_graph(
        store,
        ctx,
        content="DLQ replay unit",
        entities=(GraphEntityAssertionInput("ent:dlq", "topic", "dlq", label="DLQ"),),
    )
    worker.reconcile_once(worker_id="w-up")
    req = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[unit.memory_unit_id], execute_inline=False)

    # Inject persistent outage -> GRAPH_DELETE hits DEAD_LETTERED after 2 attempts.
    adapter.set_healthy(False)
    worker.reconcile_once(worker_id="w-fail1", ignore_backoff=True, max_attempts=2)
    worker.reconcile_once(worker_id="w-fail2", ignore_backoff=True, max_attempts=2)

    with stage3_env.db_pools.memory_connection() as conn:
        rec_row = conn.execute(
            """
            SELECT status FROM orbi_memory.memory_deletion_target_states
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (req.deletion_request_id, pname),
        ).fetchone()
    assert rec_row is not None and rec_row["status"] == "FAILED_REQUIRES_RECONCILIATION"

    # Deletion MUST remain blocked while GRAPH_DELETE is DEAD_LETTERED.
    assert store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed == 0

    # Inspect DLQ via LIST_DLQ capability
    list_cap = issuer.issue(tenant_id=tid, operator_user_id=owner_id, allowed_action="LIST_DLQ")
    dlq_events = recovery.list_dead_lettered_events(capability=list_cap, projection_name=pname)
    assert len(dlq_events) == 1
    ev_dto = dlq_events[0]
    assert isinstance(ev_dto, DeadLetteredGraphProjectionEvent)
    assert ev_dto.error_category == GraphProjectionErrorCategory.ADAPTER_UNAVAILABLE.value
    assert not hasattr(ev_dto, "payload")

    # Replay via REPLAY_DLQ capability -> Option A: receipt MUST stay FAILED_REQUIRES_RECONCILIATION!
    replay_cap = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_dto.event_id,
        allowed_projection_name=pname,
    )
    rep = recovery.replay_dead_lettered_event(
        capability=replay_cap, event_id=ev_dto.event_id, reason="Backend restored after maintenance"
    )
    assert rep.status == "PENDING" and rep.attempt_count == 0
    with stage3_env.db_pools.memory_connection() as conn:
        rec_after_replay = conn.execute(
            """
            SELECT status FROM orbi_memory.memory_deletion_target_states
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (req.deletion_request_id, pname),
        ).fetchone()
    assert rec_after_replay is not None and rec_after_replay["status"] == "FAILED_REQUIRES_RECONCILIATION"

    # Adapter recovers -> worker executes replayed GRAPH_DELETE -> reconciler marks VERIFIED_ABSENT -> COMPLETED!
    adapter.set_healthy(True)
    worker.reconcile_once(worker_id="w-recover", ignore_backoff=True)
    with stage3_env.db_pools.memory_connection() as conn:
        rec_final = conn.execute(
            """
            SELECT status, verified_absent_at FROM orbi_memory.memory_deletion_target_states
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (req.deletion_request_id, pname),
        ).fetchone()
    assert rec_final is not None and rec_final["status"] == "VERIFIED_ABSENT"
    assert rec_final["verified_absent_at"] is not None

    d_fin = store.reconcile_pending_deletions(
        ignore_backoff=True, include_failed_reconciliation=True, tenant_id=tid
    )
    assert d_fin.completed == 1


# ===========================================================================
# GROUP 4: Capability Authz, Clock Semantics, L8 Contention, Sanitization
# ===========================================================================


def test_operator_isolation_authz_single_use_retention_and_non_disclosure(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, [owner1, member1] = stage3_env.seed_tenant_users(slug_prefix="s3sec1", roles=("OWNER", "MEMBER"))
    t2, [owner2] = stage3_env.seed_tenant_users(slug_prefix="s3sec2", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_sec_{uuid4().hex[:6]}", status="ACTIVE")

    # 1. Verify MemoryFoundationStore exposes ZERO DLQ operator methods!
    for forbidden in (
        "list_dead_lettered_graph_projection_events",
        "replay_dead_lettered_graph_projection_event",
        "repair_dead_lettered_graph_delete_generation",
        "list_dead_lettered_events",
        "replay_dead_lettered_event",
    ):
        assert not hasattr(store, forbidden)

    ctx1 = MemoryAuthContext(t1, owner1, format_ref("user", owner1))
    u1 = _create_unit_with_graph(
        store, ctx1, content="Tenant 1 secret", entities=(GraphEntityAssertionInput("e:1", "topic", "1", label="1"),)
    )
    ev_id = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status, last_error
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED', 'err')
            """,
            (ev_id, t1, u1.memory_unit_id, pname),
        )

    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    # 2. Forged signature rejected fail-closed
    good_cap = issuer.issue(
        tenant_id=t1, operator_user_id=owner1, allowed_action="REPLAY_DLQ", target_event_id=ev_id
    )
    forged_cap = replace(good_cap, signature="0" * 64)
    with pytest.raises(MemoryAuthorizationError):
        recovery.replay_dead_lettered_event(capability=forged_cap, event_id=ev_id, reason="Valid reason")

    # 3. Wrong action / wrong event_id / TTL > 60s rejected
    list_cap = issuer.issue(tenant_id=t1, operator_user_id=owner1, allowed_action="LIST_DLQ")
    with pytest.raises(MemoryAuthorizationError):
        recovery.replay_dead_lettered_event(capability=list_cap, event_id=ev_id, reason="Valid reason")
    with pytest.raises(ValueError):
        issuer.issue(
            tenant_id=t1, operator_user_id=owner1, allowed_action="REPLAY_DLQ", target_event_id=ev_id, ttl_seconds=61.0
        )

    # 4. Non-OWNER / non-admin MEMBER rejected fail-closed
    member_cap = issuer.issue(
        tenant_id=t1, operator_user_id=member1, allowed_action="REPLAY_DLQ", target_event_id=ev_id
    )
    with pytest.raises(MemoryAuthorizationError):
        recovery.replay_dead_lettered_event(capability=member_cap, event_id=ev_id, reason="Valid reason")

    # 5. Cross-tenant non-disclosure: Tenant 2 OWNER probing Tenant 1's ev_id gets exact same MemoryNotFoundError!
    cross_cap = issuer.issue(
        tenant_id=t2, operator_user_id=owner2, allowed_action="REPLAY_DLQ", target_event_id=ev_id
    )
    missing_id = uuid4()
    missing_cap = issuer.issue(
        tenant_id=t2, operator_user_id=owner2, allowed_action="REPLAY_DLQ", target_event_id=missing_id
    )
    with pytest.raises(MemoryNotFoundError) as exc_cross:
        recovery.replay_dead_lettered_event(capability=cross_cap, event_id=ev_id, reason="Valid reason")
    with pytest.raises(MemoryNotFoundError) as exc_missing:
        recovery.replay_dead_lettered_event(capability=missing_cap, event_id=missing_id, reason="Valid reason")
    assert str(exc_cross.value).replace(str(ev_id), "<ID>") == str(exc_missing.value).replace(str(missing_id), "<ID>")

    # 6. Single-use consumption + retention protection under prune_terminal_outbox_events(retention_days=0)
    res = recovery.replay_dead_lettered_event(
        capability=good_cap, event_id=ev_id, reason="Authorized single-use replay"
    )
    assert res.status == "PENDING"
    store.prune_terminal_outbox_events(retention_days=0, tenant_id=t1)
    with stage3_env.db_pools.memory_connection() as conn:
        cap_row = conn.execute(
            """
            SELECT result_payload
            FROM orbi_memory.memory_sync_processed_events
            WHERE consumer_name = %s AND idempotency_key = %s
            """,
            (CAPABILITY_CONSUMER_NAME, str(good_cap.capability_id)),
        ).fetchone()
    assert cap_row is not None and "expires_at" in cap_row["result_payload"]

    # Put event back in DEAD_LETTERED and attempt to reuse the SAME good_cap -> MUST fail closed!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute("UPDATE orbi_memory.memory_sync_outbox SET status = 'DEAD_LETTERED' WHERE event_id = %s", (ev_id,))
    with pytest.raises(MemoryAuthorizationError, match="already been consumed"):
        recovery.replay_dead_lettered_event(
            capability=good_cap, event_id=ev_id, reason="Attempted replay of consumed cap"
        )


def test_capability_clock_semantics_skew_app_db_disagreement_and_lock_wait_expiry(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3clk", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_clk_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    u1 = _create_unit_with_graph(
        store, ctx, content="Clock test unit", entities=(GraphEntityAssertionInput("e:c", "topic", "c", label="C"),)
    )

    ev_id = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (ev_id, tid, u1.memory_unit_id, pname),
        )

    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    # 1. Future-issued beyond 5s skew tolerance -> REJECT
    db_now = stage3_env.db_now()
    future_cap = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_id,
        issued_at=db_now + timedelta(seconds=7),
        ttl_seconds=30.0,
    )
    with pytest.raises(MemoryAuthorizationError):
        recovery.replay_dead_lettered_event(capability=future_cap, event_id=ev_id, reason="Future cap rejected")

    # 2. App/DB clock disagreement: even if issuer's app clock is skewed ahead, DB clock_timestamp() governs!
    skewed_valid_cap = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_id,
        issued_at=stage3_env.db_now() + timedelta(seconds=3),  # within 5s tolerance!
        ttl_seconds=30.0,
    )
    res_skew = recovery.replay_dead_lettered_event(
        capability=skewed_valid_cap, event_id=ev_id, reason="Valid within 5s skew"
    )
    assert res_skew.status == "PENDING"

    # Reset event to DEAD_LETTERED for lock-wait expiry test!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute("UPDATE orbi_memory.memory_sync_outbox SET status = 'DEAD_LETTERED' WHERE event_id = %s", (ev_id,))

    # 3. Real 2-connection PostgreSQL test: capability expires while waiting on L2 (memory_units) lock!
    lock_acquired = threading.Event()
    release_lock = threading.Event()

    def _hold_l2_lock() -> None:
        with psycopg.connect(m0_settings.psycopg_database_url) as c1:
            with c1.transaction():
                c1.execute(
                    "SELECT memory_unit_id FROM orbi_memory.memory_units WHERE tenant_id = %s AND memory_unit_id = %s FOR UPDATE",
                    (tid, u1.memory_unit_id),
                ).fetchone()
                lock_acquired.set()
                release_lock.wait(timeout=10.0)

    short_cap = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_id,
        issued_at=stage3_env.db_now(),
        ttl_seconds=1.2,
    )
    t_hold = threading.Thread(target=_hold_l2_lock, daemon=True)
    t_hold.start()
    assert lock_acquired.wait(timeout=5.0)

    replay_err: list[BaseException] = []

    def _run_replay() -> None:
        try:
            recovery.replay_dead_lettered_event(
                capability=short_cap, event_id=ev_id, reason="Wait on L2 until expired"
            )
        except BaseException as exc:
            replay_err.append(exc)

    t_rep = threading.Thread(target=_run_replay, daemon=True)
    t_rep.start()
    # Hold L2 lock past short_cap expiry (1.2s) so transaction starts BEFORE expiry, unblocks AFTER expiry!
    time.sleep(1.6)
    release_lock.set()
    t_hold.join(timeout=5.0)
    t_rep.join(timeout=5.0)

    assert len(replay_err) == 1 and isinstance(replay_err[0], MemoryAuthorizationError)
    # Atomic rollback check: zero L8 consumption row and outbox remains DEAD_LETTERED!
    with stage3_env.db_pools.memory_connection() as conn:
        cap_cnt = conn.execute(
            "SELECT count(*) AS cnt FROM orbi_memory.memory_sync_processed_events WHERE idempotency_key = %s",
            (str(short_cap.capability_id),),
        ).fetchone()
        ob_st = conn.execute(
            "SELECT status FROM orbi_memory.memory_sync_outbox WHERE event_id = %s", (ev_id,)
        ).fetchone()
    assert cap_cnt is not None and int(cap_cnt["cnt"]) == 0
    assert ob_st is not None and ob_st["status"] == "DEAD_LETTERED"


def test_l8_unique_key_contention_expiry_rollback_and_commit_conflict(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3l8", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_l8_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    u1 = _create_unit_with_graph(
        store, ctx, content="L8 contention unit", entities=(GraphEntityAssertionInput("e:l8", "topic", "l8", label="L8"),)
    )
    ev_id = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (ev_id, tid, u1.memory_unit_id, pname),
        )

    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)

    # Case A: Conn A inserts same L8 key & holds open -> Conn B passes 1st clock check & blocks on L8 INSERT
    #         -> capability expires -> Conn A ROLLS BACK -> Conn B's L8 INSERT succeeds -> 2nd clock_timestamp()
    #         REJECTS & rolls back L8 row, L7 mutation, and MOD-15 audit!
    cap_rb = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_id,
        issued_at=stage3_env.db_now(),
        ttl_seconds=1.5,
    )
    a_inserted = threading.Event()
    b_before_l8 = threading.Event()
    release_a = threading.Event()

    def _conn_a_rollback() -> None:
        with psycopg.connect(m0_settings.psycopg_database_url) as ca:
            try:
                with ca.transaction():
                    ca.execute(
                        """
                        INSERT INTO orbi_memory.memory_sync_processed_events (
                            consumer_name, idempotency_key, tenant_id, processed_at, result_payload
                        )
                        VALUES (%s, %s, %s, clock_timestamp(), '{}'::jsonb)
                        """,
                        (CAPABILITY_CONSUMER_NAME, str(cap_rb.capability_id), tid),
                    )
                    a_inserted.set()
                    release_a.wait(timeout=10.0)
                    raise RuntimeError("intentional rollback of Conn A")
            except RuntimeError:
                pass

    recovery_b = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_before_l8_consume=lambda _att, _c: b_before_l8.set(),
    )

    t_a = threading.Thread(target=_conn_a_rollback, daemon=True)
    t_a.start()
    assert a_inserted.wait(timeout=5.0)

    b_err: list[BaseException] = []

    def _conn_b_replay() -> None:
        try:
            recovery_b.replay_dead_lettered_event(
                capability=cap_rb, event_id=ev_id, reason="L8 expiry contention test"
            )
        except BaseException as exc:
            b_err.append(exc)

    t_b = threading.Thread(target=_conn_b_replay, daemon=True)
    t_b.start()
    assert b_before_l8.wait(timeout=5.0)
    # Wait past cap_rb.expires_at while B is blocked on A's L8 INSERT, then roll back A!
    time.sleep(1.8)
    release_a.set()
    t_a.join(timeout=5.0)
    t_b.join(timeout=5.0)

    assert len(b_err) == 1 and isinstance(b_err[0], MemoryAuthorizationError)
    assert "replay_post_l8" in str(b_err[0])
    with stage3_env.db_pools.memory_connection() as conn:
        cap_cnt = conn.execute(
            "SELECT count(*) AS cnt FROM orbi_memory.memory_sync_processed_events WHERE idempotency_key = %s",
            (str(cap_rb.capability_id),),
        ).fetchone()
        ob_st = conn.execute(
            "SELECT status FROM orbi_memory.memory_sync_outbox WHERE event_id = %s", (ev_id,)
        ).fetchone()
    with stage3_env.db_pools.app_connection() as conn:
        aud_cnt = conn.execute(
            """
            SELECT count(*) AS cnt FROM orbi_app.audit_events
            WHERE event_type = 'memory.dlq.graph_projection_replayed'
              AND details ->> 'capability_id' = %s
            """,
            (str(cap_rb.capability_id),),
        ).fetchone()
    assert cap_cnt is not None and int(cap_cnt["cnt"]) == 0
    assert ob_st is not None and ob_st["status"] == "DEAD_LETTERED"
    assert aud_cnt is not None and int(aud_cnt["cnt"]) == 0

    # Case B: Conn A consumes same capability & COMMITS -> Conn B unblocks and gets rejected as already consumed!
    cap_cm = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_id,
        issued_at=stage3_env.db_now(),
        ttl_seconds=30.0,
    )
    a2_inserted = threading.Event()
    b2_before_l8 = threading.Event()
    release_a2 = threading.Event()

    def _conn_a_commit() -> None:
        with psycopg.connect(m0_settings.psycopg_database_url) as ca:
            with ca.transaction():
                ca.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_processed_events (
                        consumer_name, idempotency_key, tenant_id, processed_at, result_payload
                    )
                    VALUES (%s, %s, %s, clock_timestamp(), '{}'::jsonb)
                    """,
                    (CAPABILITY_CONSUMER_NAME, str(cap_cm.capability_id), tid),
                )
                a2_inserted.set()
                release_a2.wait(timeout=10.0)

    recovery_b2 = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_before_l8_consume=lambda _att, _c: b2_before_l8.set(),
    )
    t_a2 = threading.Thread(target=_conn_a_commit, daemon=True)
    t_a2.start()
    assert a2_inserted.wait(timeout=5.0)
    b2_err: list[BaseException] = []
    t_b2 = threading.Thread(
        target=lambda: _capture_exc(
            b2_err,
            lambda: recovery_b2.replay_dead_lettered_event(
                capability=cap_cm, event_id=ev_id, reason="Duplicate commit race"
            ),
        ),
        daemon=True,
    )
    t_b2.start()
    assert b2_before_l8.wait(timeout=5.0)
    time.sleep(0.2)
    release_a2.set()
    t_a2.join(timeout=5.0)
    t_b2.join(timeout=5.0)
    assert len(b2_err) == 1 and isinstance(b2_err[0], MemoryAuthorizationError)
    assert "already been consumed" in str(b2_err[0])


def _capture_exc(bucket: list[BaseException], fn: Any) -> None:
    try:
        fn()
    except BaseException as exc:
        bucket.append(exc)


def test_diagnostic_sanitization_unclassified_stripping_and_reason_validation() -> None:
    # 1. Domain exception redacts credentials, JWTs, headers, payload fragments, BiDi/control chars, and caps length.
    noisy_domain = GraphProjectionAdapterError(
        "Failed \x00\u202e with Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abc123456789 "
        "sk-proj-secretkey999999999999 postgresql://admin:superpass@db:5432/orbi "
        '{"content": "PRIVATE_USER_DIARY_SECRET"} Authorization: Basic dXNlcjpwYXNz ' + ("A" * 500),
        category=GraphProjectionErrorCategory.ADAPTER_UNAVAILABLE.value,
    )
    cat, formatted = format_projection_error(noisy_domain)
    assert cat == GraphProjectionErrorCategory.ADAPTER_UNAVAILABLE
    assert len(formatted) <= 256
    for secret in ("eyJhbGciOiJIUzI1NiJ9", "sk-proj-secretkey", "superpass", "PRIVATE_USER_DIARY_SECRET", "\x00", "\u202e"):
        assert secret not in formatted

    # 2. Unclassified unexpected exception omits raw str(exc) COMPLETELY!
    unexpected = RuntimeError("SELECT * FROM secrets WHERE text = 'UNSTRUCTURED_PRIVATE_PROSE_12345'")
    cat_u, formatted_u = format_projection_error(unexpected)
    assert cat_u == GraphProjectionErrorCategory.INTERNAL_ERROR
    assert formatted_u == "[INTERNAL_ERROR] RuntimeError"
    assert "UNSTRUCTURED_PRIVATE_PROSE_12345" not in formatted_u

    # 3. Operator reason validation fails closed on blank, too short, too long, or secret-bearing inputs.
    assert validate_and_sanitize_operator_reason("  Restored\tadapter\nconnectivity ") == "Restored adapter connectivity"
    for bad_reason in (
        "",
        "  ",
        "ok",
        "x" * 257,
        "Replay with Bearer my_secret_token_1234567890",
        "Key sk-proj-abcdefghijklmnop123456",
        "Token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig123456789",
    ):
        with pytest.raises(ValueError):
            validate_and_sanitize_operator_reason(bad_reason)


# ===========================================================================
# GROUP 5: 3-Case NULL-Gen Repair, Stage A->B 9-Field Drift, Multi-Conn Lock Interleaving
# ===========================================================================


def test_null_generation_repair_three_cases_and_non_lifecycle_audit(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3rep", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_rep_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    adapter = InMemoryDerivedGraphAdapter()
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pname: adapter}, audit_service=audit
    )
    store._derived_projection_adapters[pname] = adapter
    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    unit = _create_unit_with_graph(
        store, ctx, content="Repair unit", entities=(GraphEntityAssertionInput("e:r", "topic", "r", label="R"),)
    )
    worker.reconcile_once(worker_id="w-up")
    req = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[unit.memory_unit_id], execute_inline=False)

    # Corrupt the GRAPH_DELETE row to DEAD_LETTERED with generation_id = NULL.
    with stage3_env.db_pools.memory_connection() as conn:
        row = conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'DEAD_LETTERED', generation_id = NULL, attempt_count = 5,
                payload = payload - 'generation_id'
            WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'GRAPH_DELETE'
            RETURNING event_id, source_version
            """,
            (tid, unit.memory_unit_id),
        ).fetchone()
    assert row is not None
    ev_id: UUID = row["event_id"]

    # Case 2 (Ambiguity): Bump target active_generation_id to 2 so G1 and G2 are BOTH unsatisfied -> MUST FAIL CLOSED!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_targets SET active_generation_id = 2 WHERE projection_name = %s",
            (pname,),
        )
    cap_ambig = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPAIR_DLQ_GENERATION", target_event_id=ev_id
    )
    with pytest.raises(MemoryProjectionRepairError, match="Ambiguous"):
        recovery.repair_dead_lettered_delete_generation(
            capability=cap_ambig, event_id=ev_id, reason="Should fail on multi-gen ambiguity"
        )

    # Restore single generation G1, test Case 2 payload conflict -> MUST FAIL CLOSED!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_targets SET active_generation_id = 1 WHERE projection_name = %s",
            (pname,),
        )
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET payload = payload || '{\"generation_id\": 99}'::jsonb WHERE event_id = %s",
            (ev_id,),
        )
    cap_conflict = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPAIR_DLQ_GENERATION", target_event_id=ev_id
    )
    with pytest.raises(MemoryProjectionRepairError, match="conflicts"):
        recovery.repair_dead_lettered_delete_generation(
            capability=cap_conflict, event_id=ev_id, reason="Payload conflict fails closed"
        )

    # Verify both Case-2 denial audits record the exact resolved projection_name, actor, and denial metadata.
    with stage3_env.db_pools.app_connection() as conn:
        denial_audits = conn.execute(
            """
            SELECT actor, outcome, details
            FROM orbi_app.audit_events
            WHERE tenant_id = %s
              AND event_type = 'memory.dlq.graph_projection_operation_denied'
              AND details ->> 'event_id' = %s
            ORDER BY created_at ASC, audit_event_id ASC
            """,
            (tid, str(ev_id)),
        ).fetchall()
    assert len(denial_audits) == 2
    expected_actor = format_ref("user", owner_id)
    for row_audit, expected_cap in zip(denial_audits, (cap_ambig, cap_conflict), strict=True):
        assert row_audit["actor"] == expected_actor
        assert row_audit["outcome"] == "DENIED"
        details = row_audit["details"]
        assert details["action"] == "REPAIR_DLQ_GENERATION"
        assert details["denial_code"] == "REPAIR_PROOF_FAILED"
        assert details["projection_name"] == pname
        assert details["event_id"] == str(ev_id)
        assert details["capability_id"] == str(expected_cap.capability_id)

    # Remove conflicting payload key -> Case 1 happy path: deterministic singleton G1 repair!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET payload = payload - 'generation_id' WHERE event_id = %s",
            (ev_id,),
        )
    cap_ok = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPAIR_DLQ_GENERATION", target_event_id=ev_id
    )
    repaired = recovery.repair_dead_lettered_delete_generation(
        capability=cap_ok, event_id=ev_id, reason="Deterministic single-generation G1 repair"
    )
    assert repaired.repaired_generation_id == 1 and repaired.status == "DEAD_LETTERED"

    # Confirm non-lifecycle audit namespace did NOT pollute Source-4 memory.projection.% inventory!
    with stage3_env.db_pools.app_connection() as conn:
        bad_audits = conn.execute(
            "SELECT count(*) AS cnt FROM orbi_app.audit_events WHERE event_type LIKE 'memory.projection.dlq%'"
        ).fetchone()
    assert bad_audits is not None and int(bad_audits["cnt"]) == 0

    # Now replay -> worker -> reconciler -> VERIFIED_ABSENT -> deletion COMPLETED!
    cap_replay = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPLAY_DLQ", target_event_id=ev_id
    )
    recovery.replay_dead_lettered_event(
        capability=cap_replay, event_id=ev_id, reason="Replay after deterministic generation repair"
    )
    worker.reconcile_once(worker_id="w-after-repair", ignore_backoff=True)
    assert store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed == 1


def test_stage_a_to_stage_b_identity_routing_and_membership_drift_real_pg(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3drift", roles=("OWNER",))
    tid2, [_owner2] = stage3_env.seed_tenant_users(slug_prefix="s3drift2", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    p1 = stage3_env.register_target(projection_name=f"s3_dr1_{uuid4().hex[:6]}", status="ACTIVE")
    p2 = stage3_env.register_target(projection_name=f"s3_dr2_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    u1 = _create_unit_with_graph(
        store, ctx, content="Drift unit 1", entities=(GraphEntityAssertionInput("e:d1", "topic", "d1", label="D1"),)
    )
    u2 = _create_unit_with_graph(
        store, ctx, content="Drift unit 2", entities=(GraphEntityAssertionInput("e:d2", "topic", "d2", label="D2"),)
    )
    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)

    def _seed_dlq(*, gen_id: int | None = 1, op_type: str = "GRAPH_UPSERT", proj: str = p1, unit_id: UUID = u1.memory_unit_id, ver: int = 1) -> UUID:
        eid = uuid4()
        with stage3_env.db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                    target_projection_name, generation_id, source_version, attempt_count,
                    payload, status
                )
                VALUES (%s, %s, %s, %s, 'GRAPH_PROJECTION', %s, %s, %s, 5, '{}'::jsonb, 'DEAD_LETTERED')
                """,
                (eid, tid, unit_id, op_type, proj, gen_id, ver),
            )
        return eid

    # 1. Generation drift during replay (G1 -> G2 between Stage A and Stage B): rolls back Attempt 1, retries Attempt 2 cleanly!
    ev_gen = _seed_dlq(gen_id=1)
    attempts_seen: list[int] = []

    def _mutate_gen_on_att1(attempt: int, _snap: Any) -> None:
        attempts_seen.append(attempt)
        if attempt == 1:
            with psycopg.connect(m0_settings.psycopg_database_url) as c2:
                with c2.transaction():
                    c2.execute(
                        "UPDATE orbi_memory.memory_sync_outbox SET generation_id = 2 WHERE event_id = %s",
                        (ev_gen,),
                    )

    rec_gen = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=_mutate_gen_on_att1,
    )
    cap_gen = issuer.issue(tenant_id=tid, operator_user_id=owner_id, allowed_action="REPLAY_DLQ", target_event_id=ev_gen)
    res_gen = rec_gen.replay_dead_lettered_event(capability=cap_gen, event_id=ev_gen, reason="Generation drift retry")
    assert attempts_seen == [1, 2]
    assert res_gen.generation_id == 2  # Authoritatively revalidated G2 on Attempt 2; never mutated stale G1!

    # 2. Generation drift during repair (NULL -> G1 between Stage A and Stage B): fails closed with MemoryProjectionRepairError!
    ev_rep_drift = _seed_dlq(gen_id=None, op_type="GRAPH_DELETE")

    def _populate_gen_on_att1(attempt: int, _snap: Any) -> None:
        if attempt == 1:
            with psycopg.connect(m0_settings.psycopg_database_url) as c2:
                with c2.transaction():
                    c2.execute(
                        "UPDATE orbi_memory.memory_sync_outbox SET generation_id = 1 WHERE event_id = %s",
                        (ev_rep_drift,),
                    )

    rec_rep = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=_populate_gen_on_att1,
    )
    cap_rd = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPAIR_DLQ_GENERATION", target_event_id=ev_rep_drift
    )
    with pytest.raises(MemoryProjectionRepairError, match="non-NULL"):
        rec_rep.repair_dead_lettered_delete_generation(
            capability=cap_rd, event_id=ev_rep_drift, reason="Repair drift rejected"
        )

    # 3. Routing-field drift: target_projection_name changed outside allowed_projection_name -> uniform MemoryNotFoundError!
    ev_route = _seed_dlq(gen_id=1, proj=p1)
    rec_route = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=lambda att, _s: _exec_sql(
            m0_settings.psycopg_database_url,
            "UPDATE orbi_memory.memory_sync_outbox SET target_projection_name = %s WHERE event_id = %s",
            (p2, ev_route),
        )
        if att == 1
        else None,
    )
    cap_route = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_route,
        allowed_projection_name=p1,
    )
    with pytest.raises(MemoryNotFoundError):
        rec_route.replay_dead_lettered_event(capability=cap_route, event_id=ev_route, reason="Routing drift non-disclosure")

    # 4. Source-version + event_seq + memory_unit_id drift -> rollback & retry on Attempt 2!
    ev_id_drift = _seed_dlq(gen_id=1, unit_id=u1.memory_unit_id, ver=1)
    id_attempts: list[int] = []

    def _mutate_identity_fields(attempt: int, _snap: Any) -> None:
        id_attempts.append(attempt)
        if attempt == 1:
            _exec_sql(
                m0_settings.psycopg_database_url,
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET source_version = 2,
                    memory_unit_id = %s,
                    event_seq = event_seq + 100000
                WHERE event_id = %s
                """,
                (u2.memory_unit_id, ev_id_drift),
            )

    rec_id = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=_mutate_identity_fields,
    )
    cap_id = issuer.issue(tenant_id=tid, operator_user_id=owner_id, allowed_action="REPLAY_DLQ", target_event_id=ev_id_drift)
    res_id = rec_id.replay_dead_lettered_event(capability=cap_id, event_id=ev_id_drift, reason="Identity drift revalidation")
    assert id_attempts == [1, 2]
    assert res_id.memory_unit_id == u2.memory_unit_id and res_id.source_version == 2

    # 5. Concurrent referencing deletion-request membership drift during Repair -> bounded retry locks [R1, R2] ascending!
    # Use a fresh unit u3 and fresh projection p3 so synthetic events from sub-tests 1..4 do not interfere.
    p3 = stage3_env.register_target(projection_name=f"s3_dr3_{uuid4().hex[:6]}", status="ACTIVE")
    u3 = _create_unit_with_graph(
        store, ctx, content="Drift unit 3", entities=(GraphEntityAssertionInput("e:d3", "topic", "d3", label="D3"),)
    )
    req1 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[u3.memory_unit_id], execute_inline=False)
    with stage3_env.db_pools.memory_connection() as conn:
        ev_mem_row = conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'DEAD_LETTERED', generation_id = NULL, attempt_count = 5,
                payload = payload - 'generation_id'
            WHERE tenant_id = %s AND memory_unit_id = %s AND target_projection_name = %s AND op_type = 'GRAPH_DELETE'
            RETURNING event_id
            """,
            (tid, u3.memory_unit_id, p3),
        ).fetchone()
    assert ev_mem_row is not None
    ev_mem: UUID = ev_mem_row["event_id"]

    mem_attempts: list[int] = []

    def _create_overlapping_r2_on_att1(attempt: int, _snap: Any) -> None:
        mem_attempts.append(attempt)
        if attempt == 1:
            store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u3.memory_unit_id, u2.memory_unit_id])

    rec_mem = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=_create_overlapping_r2_on_att1,
    )
    cap_mem = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPAIR_DLQ_GENERATION", target_event_id=ev_mem
    )
    rep_mem = rec_mem.repair_dead_lettered_delete_generation(
        capability=cap_mem, event_id=ev_mem, reason="Membership drift bounded retry"
    )
    assert mem_attempts == [1, 2]
    assert len(rep_mem.referencing_deletion_request_ids) == 2
    assert req1.deletion_request_id in rep_mem.referencing_deletion_request_ids
    assert rep_mem.repaired_generation_id == 1


def _exec_sql(dsn: str, sql: str, params: tuple[Any, ...]) -> None:
    with psycopg.connect(dsn) as c:
        with c.transaction():
            c.execute(sql, params)


def test_multi_connection_e_phase2_reconciler_worker_replay_zero_deadlocks(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Real multi-connection PostgreSQL interleaving of E_phase2 (L7->L6), Receipt Reconciler, Worker, and Replay."""
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3dead", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pname = stage3_env.register_target(projection_name=f"s3_dl_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    adapter = InMemoryDerivedGraphAdapter()
    worker = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pname: adapter}, audit_service=audit
    )
    store._derived_projection_adapters[pname] = adapter
    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    u1 = _create_unit_with_graph(
        store, ctx, content="Deadlock test U1", entities=(GraphEntityAssertionInput("e:dl1", "topic", "dl1", label="DL1"),)
    )
    u2 = _create_unit_with_graph(
        store, ctx, content="Deadlock test U2", entities=(GraphEntityAssertionInput("e:dl2", "topic", "dl2", label="DL2"),)
    )
    worker.reconcile_once(worker_id="w-init")

    r1 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id])
    r2 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id, u2.memory_unit_id])

    # Run E_phase2(R1), E_phase2(R2), Receipt Reconciler(R1), and Worker concurrently across real PG connections!
    barrier = threading.Barrier(4)
    errors: list[BaseException] = []

    def _run(fn: Any) -> None:
        try:
            barrier.wait(timeout=5.0)
            fn()
        except BaseException as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [
            pool.submit(
                _run,
                lambda: store.advance_deletion_to_pending_propagation(
                    tenant_id=tid, deletion_request_id=r1.deletion_request_id
                ),
            ),
            pool.submit(
                _run,
                lambda: store.advance_deletion_to_pending_propagation(
                    tenant_id=tid, deletion_request_id=r2.deletion_request_id
                ),
            ),
            pool.submit(
                _run,
                lambda: worker.reconcile_deletion_receipt_for_request(
                    tenant_id=tid,
                    deletion_request_id=r1.deletion_request_id,
                    projection_name=pname,
                    generation_id=1,
                ),
            ),
            pool.submit(_run, lambda: worker.reconcile_once(worker_id="w-conc", ignore_backoff=True)),
        ]
        for f in futs:
            f.result(timeout=15.0)

    # Zero DeadlockDetected (40P01) or unexpected errors!
    assert errors == []

    # Final passes converge both overlapping deletion requests cleanly to COMPLETED!
    # (r1 and r2 may share target_ids[0], so per-unit batch claiming completes one per pass.)
    worker.reconcile_once(worker_id="w-final", ignore_backoff=True)
    completed_total = 0
    for _ in range(3):
        completed_total += store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed
    assert completed_total == 2
    assert store.get_deletion_request(tenant_id=tid, deletion_request_id=r1.deletion_request_id).status == DeletionState.COMPLETED
    assert store.get_deletion_request(tenant_id=tid, deletion_request_id=r2.deletion_request_id).status == DeletionState.COMPLETED


def test_stage3_additional_edge_cases_multitarget_l7_wait_case3_and_drift_variants(
    stage3_env: _Stage3TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Covers multi-target partial barrier, L7 lock-wait expiry, Case 3 NULL-gen boundary, and extra drift variants."""
    tid, [owner_id] = stage3_env.seed_tenant_users(slug_prefix="s3edge", roles=("OWNER",))
    tid2, [owner2] = stage3_env.seed_tenant_users(slug_prefix="s3edge2", roles=("OWNER",))
    _, authz, audit, store = stage3_env.make_store(m0_settings)
    pa = stage3_env.register_target(projection_name=f"s3_ea_{uuid4().hex[:6]}", status="ACTIVE")
    pb = stage3_env.register_target(projection_name=f"s3_eb_{uuid4().hex[:6]}", status="ACTIVE")
    ctx = MemoryAuthContext(tid, owner_id, format_ref("user", owner_id))
    ctx2 = MemoryAuthContext(tid2, owner2, format_ref("user", owner2))

    adapter_a = InMemoryDerivedGraphAdapter()
    adapter_b = InMemoryDerivedGraphAdapter()
    worker_a_only = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pa: adapter_a}, audit_service=audit
    )
    worker_both = GraphProjectionSyncWorker(
        stage3_env.db_pools, store=store, adapters={pa: adapter_a, pb: adapter_b}, audit_service=audit
    )
    store._derived_projection_adapters.update({pa: adapter_a, pb: adapter_b})
    issuer = ProjectionOperatorCapabilityIssuer(operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET)
    recovery = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
    )

    # 1. Multi-target barrier: pa reaches VERIFIED_ABSENT while pb is still PENDING -> deletion stays blocked!
    u1 = _create_unit_with_graph(
        store, ctx, content="Multi-target unit", entities=(GraphEntityAssertionInput("e:mt", "topic", "mt", label="MT"),)
    )
    worker_both.reconcile_once(worker_id="w-mt-up")
    req = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id], execute_inline=False)
    worker_a_only.reconcile_once(worker_id="w-mt-a")
    assert store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed == 0
    # Once pb also processes GRAPH_DELETE and verifies absent -> deletion completes!
    worker_both.reconcile_once(worker_id="w-mt-both")
    assert store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed == 1

    # 2. L7 (memory_sync_outbox) lock-wait expiry -> rejected by post-lock clock_timestamp() with atomic rollback!
    u2 = _create_unit_with_graph(
        store, ctx, content="L7 lock wait unit", entities=(GraphEntityAssertionInput("e:l7", "topic", "l7", label="L7"),)
    )
    u2_t2 = _create_unit_with_graph(
        store, ctx2, content="T2 unit", entities=(GraphEntityAssertionInput("e:t2", "topic", "t2", label="T2"),)
    )
    ev_l7 = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (ev_l7, tid, u2.memory_unit_id, pa),
        )
    l7_locked = threading.Event()
    release_l7 = threading.Event()

    def _hold_l7() -> None:
        with psycopg.connect(m0_settings.psycopg_database_url) as c1:
            with c1.transaction():
                c1.execute(
                    "SELECT event_id FROM orbi_memory.memory_sync_outbox WHERE event_id = %s FOR UPDATE",
                    (ev_l7,),
                ).fetchone()
                l7_locked.set()
                release_l7.wait(timeout=10.0)

    cap_l7 = issuer.issue(
        tenant_id=tid,
        operator_user_id=owner_id,
        allowed_action="REPLAY_DLQ",
        target_event_id=ev_l7,
        issued_at=stage3_env.db_now(),
        ttl_seconds=1.2,
    )
    t_hold = threading.Thread(target=_hold_l7, daemon=True)
    t_hold.start()
    assert l7_locked.wait(timeout=5.0)
    l7_errs: list[BaseException] = []
    t_rep = threading.Thread(
        target=lambda: _capture_exc(
            l7_errs,
            lambda: recovery.replay_dead_lettered_event(
                capability=cap_l7, event_id=ev_l7, reason="Wait on L7 lock until expired"
            ),
        ),
        daemon=True,
    )
    t_rep.start()
    time.sleep(1.6)
    release_l7.set()
    t_hold.join(timeout=5.0)
    t_rep.join(timeout=5.0)
    assert len(l7_errs) == 1 and isinstance(l7_errs[0], MemoryAuthorizationError)
    with stage3_env.db_pools.memory_connection() as conn:
        assert int(
            conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_sync_processed_events WHERE idempotency_key = %s",
                (str(cap_l7.capability_id),),
            ).fetchone()["cnt"]
        ) == 0

    # 3. Routing drift: target_consumer changed from GRAPH_PROJECTION -> ACL between Stage A & B -> uniform MemoryNotFoundError!
    ev_cons = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (ev_cons, tid, u2.memory_unit_id, pa),
        )
    rec_cons = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=lambda att, _s: _exec_sql(
            m0_settings.psycopg_database_url,
            "UPDATE orbi_memory.memory_sync_outbox SET target_consumer = 'ACL', target_projection_name = NULL WHERE event_id = %s",
            (ev_cons,),
        )
        if att == 1
        else None,
    )
    cap_cons = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPLAY_DLQ", target_event_id=ev_cons
    )
    with pytest.raises(MemoryNotFoundError):
        rec_cons.replay_dead_lettered_event(capability=cap_cons, event_id=ev_cons, reason="Consumer drift non-disclosure")

    # 4. Cross-tenant delete+reinsert of same event_id between Stage A & B -> uniform MemoryNotFoundError!
    ev_xt = uuid4()
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (ev_xt, tid, u2.memory_unit_id, pa),
        )
    def _replace_cross_tenant_on_att1(att: int, _s: Any) -> None:
        if att == 1:
            with psycopg.connect(m0_settings.psycopg_database_url) as c:
                with c.transaction():
                    c.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE event_id = %s", (ev_xt,))
                    c.execute(
                        """
                        INSERT INTO orbi_memory.memory_sync_outbox (
                            event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                            target_projection_name, generation_id, source_version, attempt_count,
                            payload, status
                        )
                        VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, 5, '{}'::jsonb, 'DEAD_LETTERED')
                        """,
                        (ev_xt, tid2, u2_t2.memory_unit_id, pa),
                    )

    rec_xt = GraphProjectionRecoveryOperatorService(
        stage3_env.db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
        operator_hmac_secret=_TEST_OPERATOR_HMAC_SECRET,
        on_after_stage_a=_replace_cross_tenant_on_att1,
    )
    cap_xt = issuer.issue(
        tenant_id=tid, operator_user_id=owner_id, allowed_action="REPLAY_DLQ", target_event_id=ev_xt
    )
    with pytest.raises(MemoryNotFoundError):
        rec_xt.replay_dead_lettered_event(capability=cap_xt, event_id=ev_xt, reason="Cross-tenant replacement")

    # 5. Case 3 Stage 3 boundary: even with valid Mechanism B VERIFIED_EMPTY proof on G1, a NULL-gen GRAPH_DELETE still blocks deletion!
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_projection_targets
            SET status = 'DISABLED', serving_generation_id = NULL,
                decommissioned_at = now(), decommission_proof = 'VERIFIED_EMPTY',
                last_verified_at = now(), last_drift_count = 0
            WHERE projection_name = ANY(%s)
            """,
            ([pa, pb],),
        )
    req_c3 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[u2.memory_unit_id], execute_inline=False)
    with stage3_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, attempt_count,
                payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, NULL, 2, 5, '{}'::jsonb, 'DEAD_LETTERED')
            """,
            (uuid4(), tid, u2.memory_unit_id, pa),
        )
    assert store.reconcile_pending_deletions(ignore_backoff=True, tenant_id=tid).completed == 0
    ref_c3 = store.get_deletion_request(tenant_id=tid, deletion_request_id=req_c3.deletion_request_id)
    assert ref_c3 is not None and ref_c3.status != DeletionState.COMPLETED

