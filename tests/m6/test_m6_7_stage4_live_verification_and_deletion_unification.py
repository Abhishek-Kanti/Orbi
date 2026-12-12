"""M6.7 Stage 4: Live Verification, Deletion Unification, Global Decommissioning & Crash Recovery Tests.

Covers:
- Migration 0015 constraints (platform_operators, global consumed capabilities, decommission_ops
  partial unique active index, deferral_count <= attempt_count, propagation_sla_deadline_at).
- Blocker 1: Legacy deletion API unification (mark_memory_pending_deletion &
  prune_graph_projections_and_complete_deletion) — zero bypass of lineage, v_del, ACL quiescence,
  or live derived-projection verification.
- Blocker 2: Edge-only endpoint dependency capture in collect_deletion_dependencies + retry cleanup
  and tenant/shared-entity isolation.
- Blocker 3 & Investigation A: Independent live adapter cross-check in _verify_zero_retrievability,
  Phase B -> Phase C concurrent generation race, permanent tombstone & seal_generation fencing
  proving zero post-finalization stale-writer resurrection.
- Blocker 4, G.1, G.2, Investigation B & Investigation C:
  - Explicit global platform-operator dual defense-in-depth (OpenFGA platform:global#projection_operator
    + PG orbi_app.platform_operators), strictly isolated from tenant OWNER / tenant#admin.
  - Real PG L3.5 lock-wait timestamp ordering (GREATEST(clock_timestamp(), max_evidence_ts + 1us))
    and dual clock_timestamp() L8 contention rollback.
  - Single-generation vs ENTIRE_PROJECTION_DESTROYED break-glass (NULL-gen blocker isolation,
    active-lease quiescence, VERIFIED_ABSENT preservation, DECOMMISSIONED_VERIFIED transition).
  - All 7 Investigation C crash-consistency & recovery tests across REQUESTED -> SEALING ->
    SEALED_NOT_EMPTY / SEALED_VERIFIED -> COMMITTED (+ FAILED_PRE_SEAL, SUPERSEDED_BY_BREAK_GLASS).
- High Risk 1–5 & G.3–G.5: Strict report validation, Case B1 VERIFIED_EMPTY MOD-15 audit & anti-reuse,
  bounded projection-lag deferral + SLA, Mechanism A DEAD_LETTERED/active-build rejection, and
  DISABLED target fail-closed rules.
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
    InMemoryDerivedGraphAdapter,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryDeletionDerivedTargetPendingError,
    MemoryFoundationStore,
    MemoryProjectionDecommissionError,
    MemoryProjectionLiveVerificationMismatchError,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionAbsenceReport,
    ProjectionEmptyReport,
    StubEmbeddingAdapter,
    VisibilityScope,
    validate_projection_absence_report,
    validate_projection_empty_report,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_TEST_GLOBAL_HMAC_SECRET = "stage4-global-platform-operator-secret-0123456789abcdef"


class _Stage4TestEnv:
    """Hermetic Stage 4 test fixture managing tenants, platform operators, targets, ops, and audits."""

    def __init__(self, db_pools: DatabasePools) -> None:
        self.db_pools = db_pools
        self.tenant_ids: list[UUID] = []
        self.tenant_user_roles: list[tuple[UUID, UUID, str]] = []
        self.platform_operator_user_ids: list[UUID] = []
        self.projection_names: set[str] = set()
        self.synthetic_audit_ids: set[UUID] = set()
        self.clients: list[OpenFGAClient] = []

    def seed_tenant_users(
        self,
        *,
        slug_prefix: str = "m67s4",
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
        role: str = "PROJECTION_OPERATOR",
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
                (uid, f"m67s4-platop-{uid.hex[:8]}", "Platform Operator"),
            )
            if grant_pg:
                conn.execute(
                    """
                    INSERT INTO orbi_app.platform_operators (user_id, role, status, granted_by, revoked_at)
                    VALUES (%s, %s, %s, 'system:stage4_test', %s)
                    ON CONFLICT (user_id) DO UPDATE
                    SET role = EXCLUDED.role,
                        status = EXCLUDED.status,
                        revoked_at = EXCLUDED.revoked_at
                    """,
                    (
                        uid,
                        role,
                        status,
                        datetime.now(timezone.utc) if status == "REVOKED" else None,
                    ),
                )
        return uid

    def make_services(
        self,
        m0_settings: OrbiSettings,
        *,
        adapters: dict[str, InMemoryDerivedGraphAdapter] | None = None,
        openfga_platform_operators: tuple[UUID, ...] = (),
        deletion_propagation_sla_seconds: float = 300.0,
        deletion_projection_deferral_max_backoff_seconds: float = 30.0,
    ) -> tuple[
        OpenFGAClient,
        AuthorizationService,
        AuditService,
        MemoryFoundationStore,
        GraphProjectionSyncWorker,
        GraphProjectionDecommissionService,
        GlobalProjectionOperatorCapabilityIssuer,
    ]:
        audit = AuditService(self.db_pools)
        client = OpenFGAClient(
            m0_settings.openfga_api_url,
            timeout_seconds=m0_settings.openfga_timeout_seconds,
        )
        self.clients.append(client)
        authz = AuthorizationService(
            self.db_pools,
            client,
            store_name=f"orbi-m67-s4-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="system:m67_s4_test")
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
            deletion_propagation_sla_seconds=deletion_propagation_sla_seconds,
            deletion_projection_deferral_max_backoff_seconds=deletion_projection_deferral_max_backoff_seconds,
        )
        worker = GraphProjectionSyncWorker(
            self.db_pools,
            store=store,
            adapters=adapter_map,
            audit_service=audit,
        )
        decomm_service = GraphProjectionDecommissionService(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            adapters=adapter_map,
            hmac_secret=_TEST_GLOBAL_HMAC_SECRET,
        )
        issuer = GlobalProjectionOperatorCapabilityIssuer(hmac_secret=_TEST_GLOBAL_HMAC_SECRET)
        return client, authz, audit, store, worker, decomm_service, issuer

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
        created_at: datetime | None = None,
    ) -> str:
        self.projection_names.add(projection_name)
        with self.db_pools.memory_connection() as conn:
            if created_at is not None:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_targets (
                        projection_name, projection_kind, backend_type, status,
                        active_generation_id, serving_generation_id,
                        decommissioned_at, decommission_proof, decommission_reason,
                        last_verified_at, last_drift_count, created_at, updated_at
                    )
                    VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', %s, %s, %s, %s, %s, %s, %s, 0, %s, %s)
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
                        created_at,
                        created_at,
                    ),
                )
            else:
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
                conn.execute("DELETE FROM orbi_memory.memory_projection_decommission_ops WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_builds WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))
        with self.db_pools.app_connection() as conn:
            if self.synthetic_audit_ids or self.projection_names:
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
                        WHERE (event_type LIKE 'memory.projection.%%' OR event_type LIKE 'memory.decommission.%%')
                          AND details ->> 'projection_name' = ANY(%s)
                        """,
                        (list(self.projection_names),),
                    )
            for uid in self.platform_operator_user_ids:
                conn.execute("DELETE FROM orbi_app.platform_operators WHERE user_id = %s", (uid,))


@pytest.fixture()
def stage4_env(db_pools: DatabasePools) -> Any:
    env = _Stage4TestEnv(db_pools)
    try:
        yield env
    finally:
        env.cleanup()


# =====================================================================
# 1. Pure Report Validator & Adapter Seal/Empty Conformance Tests
# =====================================================================


def test_stage4_strict_report_validators_reject_malformed_and_unfenced_reports() -> None:
    tid = uuid4()
    u1 = uuid4()
    valid_absence = ProjectionAbsenceReport(
        projection_name="graph_a",
        generation_id=2,
        tenant_id=tid,
        checked_memory_unit_ids=(u1,),
        absent=True,
        generation_sealed=False,
        verified_tombstone_versions=((u1, 3),),
        missing_tombstone_unit_ids=(),
        fenced_against_resurrection=True,
    )
    ok, err = validate_projection_absence_report(
        valid_absence,
        expected_projection_name="graph_a",
        expected_generation_id=2,
        expected_tenant_id=tid,
        expected_unit_ids=(u1,),
        required_tombstone_versions={u1: 3},
    )
    assert ok and err is None

    # Wrong projection / generation / tenant / non-zero remaining / missing tombstone / stale tombstone
    for bad in (
        replace(valid_absence, projection_name="other"),
        replace(valid_absence, generation_id=1),
        replace(valid_absence, tenant_id=uuid4()),
        replace(valid_absence, checked_memory_unit_ids=()),
        replace(valid_absence, remaining_assertion_count=1),
        replace(valid_absence, remaining_edge_source_count=1),
        replace(valid_absence, remaining_unit_ids=(u1,)),
        replace(valid_absence, fenced_against_resurrection=False),
        replace(valid_absence, verified_tombstone_versions=((u1, 2),)),
        replace(valid_absence, missing_tombstone_unit_ids=(u1,)),
    ):
        bad_ok, _ = validate_projection_absence_report(
            bad,
            expected_projection_name="graph_a",
            expected_generation_id=2,
            expected_tenant_id=tid,
            expected_unit_ids=(u1,),
            required_tombstone_versions={u1: 3},
        )
        assert not bad_ok

    # Sealed generation satisfies fence even without per-unit tombstone
    sealed_absence = replace(
        valid_absence,
        generation_sealed=True,
        verified_tombstone_versions=(),
        missing_tombstone_unit_ids=(),
        fenced_against_resurrection=True,
    )
    ok_sealed, _ = validate_projection_absence_report(
        sealed_absence,
        expected_projection_name="graph_a",
        expected_generation_id=2,
        expected_tenant_id=tid,
        expected_unit_ids=(u1,),
        required_tombstone_versions={u1: 3},
    )
    assert ok_sealed

    # Empty report validator rejects unsealed, wrong gen, or contradictory non-zero counts
    valid_empty = ProjectionEmptyReport(
        projection_name="graph_a",
        generation_id=2,
        generation_sealed=True,
        empty=True,
    )
    assert validate_projection_empty_report(
        valid_empty, expected_projection_name="graph_a", expected_generation_id=2
    ) == (True, None)
    for bad_empty in (
        replace(valid_empty, generation_sealed=False),
        replace(valid_empty, empty=False),
        replace(valid_empty, remaining_entity_count=1),
        replace(valid_empty, remaining_tenant_count=1),
        replace(valid_empty, projection_name="wrong"),
        replace(valid_empty, generation_id=3),
    ):
        ok_e, _ = validate_projection_empty_report(
            bad_empty, expected_projection_name="graph_a", expected_generation_id=2
        )
        assert not ok_e


# =====================================================================
# 2. Blocker 2: Edge-Only Endpoint Dependency Completeness & Isolation
# =====================================================================


def test_stage4_edge_only_endpoints_captured_and_pruned_across_retry_and_tenants(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u_t1,) = stage4_env.seed_tenant_users(slug_prefix="edgeep1")
    t2, (u_t2,) = stage4_env.seed_tenant_users(slug_prefix="edgeep2")
    _, _, _, store, _, _, _ = stage4_env.make_services(m0_settings)

    # Create U_shared in t1 asserting person:shared (will survive U_edge deletion)
    m_shared = store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u_t1,
        content="Shared entity fact in tenant 1",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="person:shared_ep",
                entity_type="person",
                canonical_key="shared_ep",
                label="Shared",
            )
        ],
    )
    # Create same entity_id in tenant 2 to prove strict cross-tenant isolation
    store.create_memory_unit(
        tenant_id=t2,
        created_by_user_id=u_t2,
        content="Isolated tenant 2 entity with same key",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="person:sole_edge_ep",
                entity_type="person",
                canonical_key="sole_edge_ep",
                label="Tenant2Sole",
            )
        ],
    )
    # Create U_edge in t1 with an edge (person:shared_ep -> person:sole_edge_ep)
    # and ZERO memory_entity_assertions for person:sole_edge_ep!
    m_edge = store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u_t1,
        content="Edge-only endpoint memory unit",
    )
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
            VALUES (%s, 'person:sole_edge_ep', 'person', 'sole_edge_ep')
            ON CONFLICT DO NOTHING
            """,
            (t1,),
        )
        edge_id = uuid4()
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_edges (edge_id, tenant_id, from_entity_id, predicate, to_entity_id)
            VALUES (%s, %s, 'person:shared_ep', 'mentors', 'person:sole_edge_ep')
            """,
            (edge_id, t1),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_edge_sources (edge_id, tenant_id, memory_unit_id, attributes)
            VALUES (%s, %s, %s, '{}'::jsonb)
            """,
            (edge_id, t1, m_edge.memory_unit_id),
        )

    ctx_t1 = MemoryAuthContext(
        tenant_id=t1,
        actor_user_id=u_t1,
        actor_principal=format_ref("user", u_t1),
    )
    req = store.create_deletion_request(
        auth_ctx=ctx_t1,
        target_memory_unit_ids=[m_edge.memory_unit_id],
    )
    # Manifest MUST capture BOTH edge endpoints even though U_edge had zero assertions!
    manifest_entities = set(req.deletion_dependency_manifest["graph_entity_ids"])
    assert "person:shared_ep" in manifest_entities
    assert "person:sole_edge_ep" in manifest_entities

    # Simulate partial crash where the edge & edge_source were already deleted before retry!
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            "DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s AND memory_unit_id = %s",
            (t1, m_edge.memory_unit_id),
        )
        conn.execute(
            "DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s AND edge_id = %s",
            (t1, edge_id),
        )

    # Complete durable deletion -> retry must still prune orphaned person:sole_edge_ep using manifest!
    req_adv, outbox_id = store.advance_deletion_to_pending_propagation(
        tenant_id=t1,
        deletion_request_id=req.deletion_request_id,
        actor=ctx_t1.actor_principal,
    )
    assert outbox_id is not None
    assert store.execute_deletion_outbox_event(tenant_id=t1, event_id=outbox_id) is True

    with stage4_env.db_pools.memory_connection() as conn:
        sole_t1 = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_entities WHERE tenant_id = %s AND entity_id = 'person:sole_edge_ep'",
            (t1,),
        ).fetchone()
        shared_t1 = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_entities WHERE tenant_id = %s AND entity_id = 'person:shared_ep'",
            (t1,),
        ).fetchone()
        sole_t2 = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_entities WHERE tenant_id = %s AND entity_id = 'person:sole_edge_ep'",
            (t2,),
        ).fetchone()
    assert sole_t1 is None  # Orphan edge-only endpoint pruned cleanly via manifest!
    assert shared_t1 is not None  # Shared entity preserved (still backed by m_shared)!
    assert sole_t2 is not None  # Tenant 2 entity strictly untouched!


# =====================================================================
# 3. Blocker 1, Blocker 3, Investigation A, High Risk 1-5 & G.3-G.5
# =====================================================================


def test_stage4_live_verification_stale_writer_non_resurrection_and_disabled_target_rules(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4live")
    pname_active = stage4_env.register_target(
        projection_name=f"proj_live_{uuid4().hex[:6]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    pname_disabled = stage4_env.register_target(
        projection_name=f"proj_dis_{uuid4().hex[:6]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter_active = InMemoryDerivedGraphAdapter()
    adapter_disabled = InMemoryDerivedGraphAdapter()
    _, _, _, store, worker, _, _ = stage4_env.make_services(
        m0_settings,
        adapters={pname_active: adapter_active, pname_disabled: adapter_disabled},
    )

    m = store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u1,
        content="Alice works on Project Hyperion",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="project:hyperion",
                entity_type="project",
                canonical_key="hyperion",
                label="Hyperion",
            )
        ],
    )
    # Sync initial UPSERT to active target; capture a stale pre-deletion snapshot for delayed stale worker!
    stale_snapshot = ProjectedUnitSnapshot(
        tenant_id=t1,
        memory_unit_id=m.memory_unit_id,
        source_version=1,
        deletion_state="ACTIVE",
        is_retired=False,
        entities=(
            ProjectedEntityAssertion(
                entity_id="project:hyperion",
                entity_type="project",
                canonical_key="hyperion",
                memory_unit_id=m.memory_unit_id,
                label="Hyperion",
            ),
        ),
    )
    worker.reconcile_once(projection_name=pname_active, generation_id=1)

    # Initiate deletion via legacy wrapper mark_memory_pending_deletion -> MUST route through coordinator!
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    del_req = store.mark_memory_pending_deletion(auth_ctx=ctx, memory_unit_id=m.memory_unit_id)
    assert del_req.status == DeletionState.PENDING_PROPAGATION

    # G.5: DISABLED target received NO GRAPH_DELETE outbox event!
    with stage4_env.db_pools.memory_connection() as conn:
        dis_gd = conn.execute(
            """
            SELECT count(*) AS cnt FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s AND memory_unit_id = %s
              AND target_projection_name = %s AND op_type = 'GRAPH_DELETE'
            """,
            (t1, m.memory_unit_id, pname_disabled),
        ).fetchone()
        assert dis_gd is not None and int(dis_gd["cnt"]) == 0

    # Blocker 1: Legacy prune_graph_projections_and_complete_deletion MUST fail closed while targets pending!
    with pytest.raises(MemoryDeletionDerivedTargetPendingError):
        store.prune_graph_projections_and_complete_deletion(
            tenant_id=t1, deletion_request_id=del_req.deletion_request_id
        )

    # Process GRAPH_DELETE on active target -> installs permanent tombstone on adapter_active!
    worker.reconcile_once(projection_name=pname_active, generation_id=1)

    # Investigation A + G.5: DISABLED target is NOT sealed and has NO tombstone -> reconciler MUST fail closed!
    rec_dis = worker.reconcile_deletion_receipt_for_request(
        tenant_id=t1,
        deletion_request_id=del_req.deletion_request_id,
        projection_name=pname_disabled,
        generation_id=1,
    )
    assert rec_dis == "still_present"

    # Once disabled generation is permanently sealed on adapter_disabled, absence IS fenced!
    adapter_disabled.seal_generation(projection_name=pname_disabled, generation_id=1)
    rec_dis_sealed = worker.reconcile_deletion_receipt_for_request(
        tenant_id=t1,
        deletion_request_id=del_req.deletion_request_id,
        projection_name=pname_disabled,
        generation_id=1,
    )
    assert rec_dis_sealed == "verified_absent"

    # Now legacy wrapper completes deletion through the authoritative coordinator!
    done = store.prune_graph_projections_and_complete_deletion(
        tenant_id=t1, deletion_request_id=del_req.deletion_request_id
    )
    assert done.status == DeletionState.COMPLETED
    assert done.pg_graph_done is True
    assert done.graph_recomputed_done is True

    # Investigation A Proof: Delayed stale worker arriving AFTER COMPLETED on BOTH targets is atomically rejected!
    res_active_stale = adapter_active.upsert_unit_projection(
        projection_name=pname_active, generation_id=1, snapshot=stale_snapshot
    )
    assert res_active_stale.applied is False and res_active_stale.tombstoned_rejected is True

    res_disabled_stale = adapter_disabled.upsert_unit_projection(
        projection_name=pname_disabled, generation_id=1, snapshot=stale_snapshot
    )
    assert res_disabled_stale.applied is False and res_disabled_stale.generation_sealed_rejected is True


def test_stage4_live_verification_mismatch_unregistered_adapter_and_phase_b_to_c_race(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4mm")
    pname = stage4_env.register_target(
        projection_name=f"proj_mm_{uuid4().hex[:6]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, authz, audit, store, worker, _, _ = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}
    )

    m = store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u1,
        content="Secret fact for live mismatch test",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:secret_mm",
                entity_type="topic",
                canonical_key="secret_mm",
                label="SecretMM",
            )
        ],
    )
    worker.reconcile_once(projection_name=pname, generation_id=1)

    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False
    )

    # Forge a premature VERIFIED_ABSENT receipt while adapter STILL holds the fact!
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'PROCESSED', processed_at = now()
            WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'GRAPH_DELETE'
            """,
            (t1, m.memory_unit_id),
        )
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'VERIFIED_ABSENT', verified_absent_at = now()
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (req.deletion_request_id, pname),
        )

    # Prune PG facts & OpenFGA first so Phase A passes and reaches Phase B live adapter cross-check!
    store._prune_graph_and_openfga_for_request(
        tenant_id=t1, deletion_request_id=req.deletion_request_id, actor=ctx.actor_principal, correlation_id=uuid4()
    )

    # Independent live cross-check MUST detect the residual fact and raise mismatch error + emit audit!
    with pytest.raises(MemoryProjectionLiveVerificationMismatchError):
        store._verify_zero_retrievability(
            tenant_id=t1,
            target_ids=[m.memory_unit_id],
            requested_by_user_id=u1,
            requested_by_principal=ctx.actor_principal,
            correlation_id=uuid4(),
            deletion_request_id=req.deletion_request_id,
        )
    with stage4_env.db_pools.app_connection() as conn:
        mm_audit = conn.execute(
            """
            SELECT 1 FROM orbi_app.audit_events
            WHERE tenant_id = %s AND event_type = 'memory.deletion.live_verification_mismatch'
            LIMIT 1
            """,
            (t1,),
        ).fetchone()
        assert mm_audit is not None

    # G.4: Store WITHOUT a registered adapter MUST fail closed even if adapter was purged!
    adapter.delete_unit_sources(
        projection_name=pname,
        generation_id=1,
        tenant_id=t1,
        memory_unit_id=m.memory_unit_id,
        source_version=10,
    )
    store_no_adapter = MemoryFoundationStore(
        stage4_env.db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
        derived_projection_adapters={},
    )
    store_no_adapter._prune_graph_and_openfga_for_request(
        tenant_id=t1, deletion_request_id=req.deletion_request_id, actor=ctx.actor_principal, correlation_id=uuid4()
    )
    with pytest.raises(MemoryDeletionDerivedTargetPendingError):
        store_no_adapter._verify_zero_retrievability(
            tenant_id=t1,
            target_ids=[m.memory_unit_id],
            requested_by_user_id=u1,
            requested_by_principal=ctx.actor_principal,
            correlation_id=uuid4(),
            deletion_request_id=req.deletion_request_id,
        )

    # Phase B -> Phase C race: register a NEW target P2 between Phase B live check and Phase C finalizer!
    pname2 = f"proj_race_{uuid4().hex[:6]}"
    stage4_env.projection_names.add(pname2)
    injected_once = False

    def _inject_new_target() -> None:
        nonlocal injected_once
        if injected_once:
            return
        injected_once = True
        with stage4_env.db_pools.memory_connection() as c2:
            c2.execute(
                """
                INSERT INTO orbi_memory.memory_projection_targets (
                    projection_name, projection_kind, backend_type, status,
                    active_generation_id, serving_generation_id
                )
                VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', 'ACTIVE', 1, 1)
                """,
                (pname2,),
            )

    store._on_after_live_verification_before_finalize = _inject_new_target
    reconcile_sum = store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True)
    assert reconcile_sum.completed == 0
    assert reconcile_sum.deferred_for_projection_lag == 1
    refreshed = store.get_deletion_request(tenant_id=t1, deletion_request_id=req.deletion_request_id)
    assert refreshed is not None and refreshed.status != DeletionState.COMPLETED


def test_stage4_g3_bounded_deferral_sla_and_hard_failure_exhaustion(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4sla")
    pname = stage4_env.register_target(
        projection_name=f"proj_sla_{uuid4().hex[:6]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, worker, _, _ = stage4_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        deletion_propagation_sla_seconds=60.0,
        deletion_projection_deferral_max_backoff_seconds=10.0,
    )

    m = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="SLA test unit")
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False
    )
    assert req.propagation_sla_deadline_at is not None

    # Run 7 deletion reconciliations while GRAPH_DELETE has NOT been processed (exceeds max_attempts=3!):
    # Expected lag MUST increment deferral_count (never decrement attempt_count, never DEAD_LETTER!).
    for _ in range(5):
        s = store.reconcile_pending_deletions(tenant_id=t1, max_attempts=3, ignore_backoff=True)
        assert s.deferred_for_projection_lag == 1
        assert s.failed_reconciliation == 0

    with stage4_env.db_pools.memory_connection() as conn:
        ob = conn.execute(
            """
            SELECT status, attempt_count, deferral_count
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s AND op_type = 'DELETE'
              AND payload ->> 'deletion_request_id' = %s
            """,
            (t1, str(req.deletion_request_id)),
        ).fetchone()
    assert ob is not None
    assert ob["status"] == "PENDING"
    assert int(ob["attempt_count"]) == 5
    assert int(ob["deferral_count"]) == 5
    # Within SLA -> request stays PENDING_PROPAGATION
    r_mid = store.get_deletion_request(tenant_id=t1, deletion_request_id=req.deletion_request_id)
    assert r_mid is not None and r_mid.status == DeletionState.PENDING_PROPAGATION

    # Expire SLA deadline in DB -> next deferral surfaces FAILED_REQUIRES_RECONCILIATION while keeping DELETE PENDING!
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_requests
            SET propagation_sla_deadline_at = clock_timestamp() - interval '10 seconds'
            WHERE deletion_request_id = %s
            """,
            (req.deletion_request_id,),
        )
    s_sla = store.reconcile_pending_deletions(tenant_id=t1, max_attempts=3, ignore_backoff=True)
    assert s_sla.deferred_for_projection_lag == 1
    r_sla = store.get_deletion_request(tenant_id=t1, deletion_request_id=req.deletion_request_id)
    assert r_sla is not None and r_sla.status == DeletionState.FAILED_REQUIRES_RECONCILIATION

    with stage4_env.db_pools.memory_connection() as conn:
        ob2 = conn.execute(
            """
            SELECT status, attempt_count, deferral_count
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s AND op_type = 'DELETE'
              AND payload ->> 'deletion_request_id' = %s
            """,
            (t1, str(req.deletion_request_id)),
        ).fetchone()
        sla_audit = conn.execute(
            """
            SELECT 1 FROM orbi_app.audit_events
            WHERE tenant_id = %s AND event_type = 'memory.deletion.projection_sla_exceeded'
            LIMIT 1
            """,
            (t1,),
        ).fetchone()
    assert ob2 is not None and ob2["status"] == "PENDING" and int(ob2["attempt_count"]) == 6 and int(ob2["deferral_count"]) == 6
    assert sla_audit is not None

    # Now projection catches up -> automatic reconcile_pending_deletions completes the deletion!
    worker.reconcile_once(projection_name=pname, generation_id=1)
    s_done = store.reconcile_pending_deletions(tenant_id=t1, max_attempts=3, ignore_backoff=True)
    assert s_done.completed == 1
    r_done = store.get_deletion_request(tenant_id=t1, deletion_request_id=req.deletion_request_id)
    assert r_done is not None and r_done.status == DeletionState.COMPLETED


def test_stage4_mechanism_a_and_case_b1_verified_empty_hardening(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4hard")
    pname = stage4_env.register_target(
        projection_name=f"proj_hard_{uuid4().hex[:6]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommissioned_at=datetime.now(timezone.utc),
        decommission_proof="VERIFIED_EMPTY",
        last_verified_at=datetime.now(timezone.utc),
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, _, _ = stage4_env.make_services(m0_settings, adapters={pname: adapter})

    # High Risk 2: Target row says VERIFIED_EMPTY + last_verified_at, but NO immutable MOD-15 audit -> MUST fail closed!
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT * FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        assert trow is not None
        assert not store._is_generation_decommissioned_with_valid_proof(
            conn,
            target_row=trow,
            projection_name=pname,
            generation_id=1,
        )

    # High Risk 4: Mechanism A MUST reject VERIFIED_ABSENT if DEAD_LETTERED GRAPH_DELETE or active build exists!
    m = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="Mech A test")
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False
    )
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_deletion_target_states (
                deletion_request_id, tenant_id, projection_name, generation_id,
                target_status_at_capture, status, verified_absent_at
            )
            VALUES (%s, %s, %s, 1, 'DISABLED', 'VERIFIED_ABSENT', now())
            ON CONFLICT (deletion_request_id, projection_name, generation_id)
            DO UPDATE SET status = 'VERIFIED_ABSENT', verified_absent_at = now()
            """,
            (req.deletion_request_id, t1, pname),
        )
        # Insert DEAD_LETTERED GRAPH_DELETE -> Mechanism A rejects!
        dlq_eid = uuid4()
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, attempt_count
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, 1, 2, '{}'::jsonb, 'DEAD_LETTERED', 5)
            """,
            (dlq_eid, t1, m.memory_unit_id, pname),
        )
        assert not store._is_deletion_generation_verified_absent(
            conn,
            deletion_request_id=req.deletion_request_id,
            tenant_id=t1,
            target_unit_ids=[m.memory_unit_id],
            projection_name=pname,
            generation_id=1,
        )
        # Remove DLQ row, insert active build -> Mechanism A still rejects!
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE event_id = %s", (dlq_eid,))
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_builds (
                build_id, projection_name, generation_id, tenant_id, status
            )
            VALUES (%s, %s, 1, %s, 'SNAPSHOTTING')
            """,
            (uuid4(), pname, t1),
        )
        assert not store._is_deletion_generation_verified_absent(
            conn,
            deletion_request_id=req.deletion_request_id,
            tenant_id=t1,
            target_unit_ids=[m.memory_unit_id],
            projection_name=pname,
            generation_id=1,
        )


# =====================================================================
# 4. G.1 Global Platform-Operator Auth & Investigation B Timestamp Ordering
# =====================================================================


def test_stage4_g1_global_platform_operator_isolation_and_dual_defense(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    _, (tenant_owner,) = stage4_env.seed_tenant_users(slug_prefix="s4auth", roles=("OWNER",))
    op_openfga_only = stage4_env.seed_platform_operator(grant_pg=False)
    op_pg_only = stage4_env.seed_platform_operator(grant_pg=True)
    op_revoked = stage4_env.seed_platform_operator(status="REVOKED", grant_pg=True)
    op_valid = stage4_env.seed_platform_operator(status="ACTIVE", grant_pg=True)

    pname = stage4_env.register_target(
        projection_name=f"proj_auth_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(op_openfga_only, op_revoked, op_valid),
    )

    # 1. Tenant OWNER + tenant#admin MUST NEVER gain global decommission authority!
    cap_owner = issuer.issue(
        operator_user_id=tenant_owner,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(
            cap_owner, projection_name=pname, generation_id=1
        )

    # 2. OpenFGA-only (missing PG platform_operators) -> DENIED!
    cap_fga_only = issuer.issue(
        operator_user_id=op_openfga_only,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(
            cap_fga_only, projection_name=pname, generation_id=1
        )

    # 3. PG-only (missing OpenFGA platform:global#projection_operator) -> DENIED!
    cap_pg_only = issuer.issue(
        operator_user_id=op_pg_only,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(
            cap_pg_only, projection_name=pname, generation_id=1
        )

    # 4. Revoked platform operator -> DENIED!
    cap_revoked = issuer.issue(
        operator_user_id=op_revoked,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(
            cap_revoked, projection_name=pname, generation_id=1
        )

    # 5. Valid dual-authorized platform operator -> SUCCEEDS!
    cap_ok = issuer.issue(
        operator_user_id=op_valid,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    res = decomm.decommission_generation_verified_empty(
        cap_ok, projection_name=pname, generation_id=1, reason="Decommissioning drained generation"
    )
    assert res.decommission_proof == "VERIFIED_EMPTY"


def test_stage4_investigation_b_real_pg_decommission_timestamp_ordering_under_l35_lock_wait(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Real multi-connection PG test proving audit_ts strictly dominates concurrent lock-wait evidence."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4ts")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_ts_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    m = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="Timestamp ordering unit")
    # Seed a PROCESSED outbox row whose updated_at will be bumped AFTER Conn A starts!
    ob_eid = uuid4()
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', clock_timestamp())
            """,
            (ob_eid, t1, m.memory_unit_id, pname),
        )

    holder_locked = threading.Event()
    decomm_entered_wait = threading.Event()
    conn_b_updated_at: list[datetime] = []

    def _conn_b_hold_l35_shared_and_update() -> None:
        with stage4_env.db_pools.memory_connection() as c_b:
            c_b.execute("SELECT pg_advisory_xact_lock_shared(1067, 1)")
            holder_locked.set()
            assert decomm_entered_wait.wait(timeout=10.0)
            time.sleep(0.05)  # Ensure T1 > T0 (Conn A transaction_timestamp)
            row = c_b.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET updated_at = clock_timestamp(), processed_at = clock_timestamp()
                WHERE event_id = %s
                RETURNING updated_at
                """,
                (ob_eid,),
            ).fetchone()
            assert row is not None
            conn_b_updated_at.append(row["updated_at"])
            time.sleep(0.03)

    t_b = threading.Thread(target=_conn_b_hold_l35_shared_and_update, daemon=True)
    t_b.start()
    assert holder_locked.wait(timeout=10.0)

    def _before_l35() -> None:
        decomm_entered_wait.set()

    decomm._on_before_l35_lock = _before_l35
    cap = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_GENERATION",
        projection_name=pname,
        generation_id=1,
    )
    res = decomm.decommission_generation_break_glass(
        cap, projection_name=pname, generation_id=1, reason="Lock-wait timestamp ordering proof"
    )
    t_b.join(timeout=10.0)
    assert len(conn_b_updated_at) == 1
    assert res.audit_created_at > conn_b_updated_at[0]

    # Verify anti-reuse guards ACCEPT the proof under real PostgreSQL!
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT * FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        assert trow is not None
        assert store._is_generation_decommissioned_with_valid_proof(
            conn, target_row=trow, projection_name=pname, generation_id=1
        )

        # Now insert post-decommission outbox row -> proof MUST immediately become invalid!
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status,
                created_at, updated_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 2, '{}'::jsonb, 'PROCESSED',
                    clock_timestamp() + interval '1 second', clock_timestamp() + interval '1 second')
            """,
            (uuid4(), t1, m.memory_unit_id, pname),
        )
        assert not store._is_generation_decommissioned_with_valid_proof(
            conn, target_row=trow, projection_name=pname, generation_id=1
        )


def test_stage4_dual_clock_l8_contention_rejects_expired_global_capability(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Real multi-connection PG test: Conn A holds L8 PK past expiry then rolls back -> Conn B rejected by 2nd clock check."""
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_l8_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings, openfga_platform_operators=(plat_op,)
    )
    db_now = stage4_env.db_now()
    cap = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_GENERATION",
        projection_name=pname,
        generation_id=1,
        ttl_seconds=2,
        issued_at=db_now,
    )

    conn_a_inserted = threading.Event()
    conn_b_before_l8 = threading.Event()

    def _conn_a_hold_and_rollback() -> None:
        with stage4_env.db_pools.memory_connection() as c_a:
            c_a.execute(
                """
                INSERT INTO orbi_memory.memory_global_operator_consumed_capabilities (
                    capability_id, allowed_action, projection_name, generation_id,
                    operator_user_id, issued_at, expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    cap.capability_id,
                    cap.allowed_action,
                    cap.projection_name,
                    cap.generation_id,
                    cap.operator_user_id,
                    cap.issued_at,
                    cap.expires_at,
                ),
            )
            conn_a_inserted.set()
            assert conn_b_before_l8.wait(timeout=10.0)
            time.sleep(2.4)  # Let capability expire while Conn B blocks on L8 PK conflict!
            c_a.rollback()

    t_a = threading.Thread(target=_conn_a_hold_and_rollback, daemon=True)
    t_a.start()
    assert conn_a_inserted.wait(timeout=10.0)

    decomm._on_before_l8_insert = lambda: conn_b_before_l8.set()
    with pytest.raises(MemoryAuthorizationError, match="expired during L8 wait"):
        decomm.decommission_generation_break_glass(
            cap, projection_name=pname, generation_id=1, reason="L8 second clock test"
        )
    t_a.join(timeout=10.0)

    # Atomic rollback verified: zero consumed capability, target untouched, zero success audit!
    with stage4_env.db_pools.memory_connection() as conn:
        consumed = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap.capability_id,),
        ).fetchone()
        trow = conn.execute(
            "SELECT status, decommission_proof FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
    assert consumed is None
    assert trow is not None and trow["status"] == "DRAINING" and trow["decommission_proof"] is None


# =====================================================================
# 5. G.2 Break-Glass: Single-Gen vs ENTIRE_PROJECTION_DESTROYED & Quiescence
# =====================================================================


def test_stage4_g2_break_glass_scopes_null_gen_blockers_and_active_lease_quiescence(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4bg")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_bg_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    m1 = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="BG unit 1")
    m2 = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="BG unit 2")
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    r1 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[m1.memory_unit_id], execute_inline=False)
    r2 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[m2.memory_unit_id], execute_inline=False)

    # Mark r2's receipt VERIFIED_ABSENT (must NEVER be overwritten by break-glass!) and
    # leave r1's receipt PENDING (must transition to DECOMMISSIONED_VERIFIED!).
    # Also seed a NULL-gen DEAD_LETTERED outbox row AND an active PROCESSING lease!
    null_eid = uuid4()
    active_eid = uuid4()
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'VERIFIED_ABSENT', verified_absent_at = now()
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r2.deletion_request_id, pname),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, attempt_count
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, NULL, 2, '{}'::jsonb, 'DEAD_LETTERED', 5)
            """,
            (null_eid, t1, m1.memory_unit_id, pname),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status,
                attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, 1, 2, '{}'::jsonb,
                    'PROCESSING', 1, 'w1', gen_random_uuid(), clock_timestamp() + interval '30 seconds')
            """,
            (active_eid, t1, m1.memory_unit_id, pname),
        )

    # 1. Active PROCESSING lease blocks break-glass, sets cancel_requested=TRUE, and does NOT consume capability!
    cap_sg = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_GENERATION",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionDecommissionError) as exc_q:
        decomm.decommission_generation_break_glass(
            cap_sg, projection_name=pname, generation_id=1, reason="Store physically lost"
        )
    assert exc_q.value.code == "ACTIVE_LEASES_QUIESCING" and exc_q.value.retryable is True
    with stage4_env.db_pools.memory_connection() as conn:
        act_row = conn.execute(
            "SELECT cancel_requested FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (active_eid,),
        ).fetchone()
        assert act_row is not None and bool(act_row["cancel_requested"]) is True
        # Expire active lease so quiescence succeeds on retry with the SAME unconsumed capability!
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET locked_until = clock_timestamp() - interval '5 seconds' WHERE event_id = %s",
            (active_eid,),
        )

    # 2. Single-generation break-glass succeeds, preserves r2 VERIFIED_ABSENT, transitions r1 -> DECOMMISSIONED_VERIFIED,
    #    but MUST NOT clear the NULL-gen blocker!
    res_sg = decomm.decommission_generation_break_glass(
        cap_sg, projection_name=pname, generation_id=1, reason="Store physically lost"
    )
    assert res_sg.scope == "SINGLE_GENERATION"
    with stage4_env.db_pools.memory_connection() as conn:
        rec_r1 = conn.execute(
            "SELECT status FROM orbi_memory.memory_deletion_target_states WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1",
            (r1.deletion_request_id, pname),
        ).fetchone()
        rec_r2 = conn.execute(
            "SELECT status FROM orbi_memory.memory_deletion_target_states WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1",
            (r2.deletion_request_id, pname),
        ).fetchone()
        assert rec_r1 is not None and rec_r1["status"] == "DECOMMISSIONED_VERIFIED"
        assert rec_r2 is not None and rec_r2["status"] == "VERIFIED_ABSENT"
    # r1 STILL blocked because single-generation break-glass never clears NULL-gen outbox rows!
    s_blocked = store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True)
    assert s_blocked.completed == 0

    # 3. Projection-wide ENTIRE_PROJECTION_DESTROYED inventories, cancels, audits, and clears null_eid!
    cap_ep = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
        projection_name=pname,
        generation_id=None,
    )
    res_ep = decomm.decommission_entire_projection_break_glass(
        cap_ep, projection_name=pname, reason="Entire projection cluster decommissioned and wiped"
    )
    assert res_ep.scope == "ENTIRE_PROJECTION_DESTROYED"
    assert null_eid in res_ep.cleared_null_gen_event_ids
    # Now r1 completes!
    s_unblocked = store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True)
    assert s_unblocked.completed >= 1
    r1_done = store.get_deletion_request(tenant_id=t1, deletion_request_id=r1.deletion_request_id)
    assert r1_done is not None and r1_done.status == DeletionState.COMPLETED

    # 4. A NEW post-audit NULL-gen outbox row MUST STILL block future deletions fail-closed!
    m3 = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="Post-audit null gen")
    r3 = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[m3.memory_unit_id], execute_inline=False)
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status,
                created_at, updated_at
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, NULL, 2, '{}'::jsonb, 'CANCELLED',
                    clock_timestamp() + interval '1 second', clock_timestamp() + interval '1 second')
            """,
            (uuid4(), t1, m3.memory_unit_id, pname),
        )
    s_r3 = store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True)
    assert s_r3.completed == 0


# =====================================================================
# 6. All 7 Investigation C Crash-Consistency & Recovery Tests
# =====================================================================


def test_stage4_inv_c1_crash_after_tx1_requested_recovery_and_revocation_abort(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 1: Crash after TX 1 (REQUESTED) -> expired C1 recovers; revoked op aborts pre-seal."""
    plat_op = stage4_env.seed_platform_operator()
    p_recover = stage4_env.register_target(
        projection_name=f"proj_c1a_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    p_revoke = stage4_env.register_target(
        projection_name=f"proj_c1b_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter_a = InMemoryDerivedGraphAdapter()
    adapter_b = InMemoryDerivedGraphAdapter()
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings,
        adapters={p_recover: adapter_a, p_revoke: adapter_b},
        openfga_platform_operators=(plat_op,),
    )

    captured_ops: list[UUID] = []

    def _crash_after_tx1(op_id: UUID) -> None:
        captured_ops.append(op_id)
        raise RuntimeError("Simulated crash right after TX 1 REQUESTED")

    decomm._on_after_tx1_requested = _crash_after_tx1
    # Issue short 1s capability so C1 expires BEFORE automatic recovery runs!
    cap_a = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=p_recover,
        generation_id=1,
        ttl_seconds=1,
        issued_at=stage4_env.db_now(),
    )
    with pytest.raises(RuntimeError, match="Simulated crash"):
        decomm.decommission_generation_verified_empty(cap_a, projection_name=p_recover, generation_id=1)

    op_a = decomm.get_decommission_op(decommission_op_id=captured_ops[-1])
    assert op_a is not None and op_a.status == "REQUESTED"
    assert adapter_a.operation_count("seal_generation") == 0

    # Wait past C1 TTL (1s) -> automatic reconciler STILL converges REQUESTED -> COMMITTED!
    time.sleep(1.3)
    decomm._on_after_tx1_requested = None
    rec = decomm.recover_incomplete_decommission_ops(projection_name=p_recover)
    assert rec.committed == 1
    op_a_done = decomm.get_decommission_op(decommission_op_id=op_a.decommission_op_id)
    assert op_a_done is not None and op_a_done.status == "COMMITTED"

    # Case (b): Crash after TX 1 on p_revoke, then revoke platform operator BEFORE sealing -> FAILED_PRE_SEAL!
    decomm._on_after_tx1_requested = _crash_after_tx1
    cap_b = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=p_revoke,
        generation_id=1,
    )
    with pytest.raises(RuntimeError, match="Simulated crash"):
        decomm.decommission_generation_verified_empty(cap_b, projection_name=p_revoke, generation_id=1)
    op_b_id = captured_ops[-1]
    decomm._on_after_tx1_requested = None

    with stage4_env.db_pools.app_connection() as conn:
        conn.execute(
            "UPDATE orbi_app.platform_operators SET status = 'REVOKED', revoked_at = clock_timestamp() WHERE user_id = %s",
            (plat_op,),
        )
    rec_b = decomm.recover_incomplete_decommission_ops(projection_name=p_revoke)
    assert rec_b.aborted_pre_seal == 1
    op_b_done = decomm.get_decommission_op(decommission_op_id=op_b_id)
    assert op_b_done is not None and op_b_done.status == "FAILED_PRE_SEAL"
    # Adapter was NEVER sealed!
    assert adapter_b.operation_count("seal_generation") == 0


def test_stage4_inv_c2_crash_after_seal_before_verify_recovers_after_c1_expiry(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 2: Crash immediately after seal_generation -> PG un-decommissioned, C1 consumed, recovers."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4c2")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c2_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    m = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="C2 blocked deletion unit")
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    del_req = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False)
    # Mark GRAPH_DELETE processed so only decommission / receipt remains
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET status = 'PROCESSED', processed_at = now() WHERE tenant_id = %s AND op_type = 'GRAPH_DELETE'",
            (t1,),
        )

    crashed_op: list[UUID] = []

    def _crash_post_seal(op_id: UUID) -> None:
        crashed_op.append(op_id)
        raise RuntimeError("Simulated crash right after seal_generation")

    decomm._on_after_seal_before_verify = _crash_post_seal
    cap = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
        ttl_seconds=1,
        issued_at=stage4_env.db_now(),
    )
    with pytest.raises(MemoryProjectionDecommissionError) as exc_c2:
        decomm.decommission_generation_verified_empty(cap, projection_name=pname, generation_id=1)
    assert exc_c2.value.code == "ADAPTER_VERIFICATION_FAILED"

    # Adapter IS permanently sealed, PG target is NOT decommissioned, C1 is consumed (replay denied!), deletion blocked!
    assert adapter.verify_generation_empty(projection_name=pname, generation_id=1).generation_sealed is True
    op_mid = decomm.get_decommission_op(decommission_op_id=crashed_op[0])
    assert op_mid is not None and op_mid.status == "SEALING"
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT status, decommission_proof FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
    assert trow is not None and trow["decommission_proof"] is None
    assert store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True).completed == 0

    # Wait past C1 TTL -> C1 replay fails, automatic reconciler succeeds!
    time.sleep(1.3)
    decomm._on_after_seal_before_verify = None
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(cap, projection_name=pname, generation_id=1)

    rec = decomm.recover_incomplete_decommission_ops(projection_name=pname)
    assert rec.committed == 1
    assert store.reconcile_pending_deletions(tenant_id=t1, ignore_backoff=True).completed == 1


def test_stage4_inv_c3_sealed_not_empty_then_purge_and_recover(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 3: SEALED_NOT_EMPTY rejects stale upserts, stays sealed, recovers after purge."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4c3")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c3_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    u_rem = uuid4()
    snap = ProjectedUnitSnapshot(
        tenant_id=t1,
        memory_unit_id=u_rem,
        source_version=1,
        deletion_state="ACTIVE",
        is_retired=False,
        entities=(
            ProjectedEntityAssertion(
                entity_id="topic:rem", entity_type="topic", canonical_key="rem", memory_unit_id=u_rem
            ),
        ),
    )
    adapter.upsert_unit_projection(projection_name=pname, generation_id=1, snapshot=snap)

    cap = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionDecommissionError) as exc_ne:
        decomm.decommission_generation_verified_empty(cap, projection_name=pname, generation_id=1)
    assert exc_ne.value.code == "GENERATION_NOT_EMPTY_AFTER_SEAL"
    assert exc_ne.value.decommission_op_id is not None
    op_id = UUID(exc_ne.value.decommission_op_id)

    op_mid = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_mid is not None and op_mid.status == "SEALED_NOT_EMPTY"

    # Generation is permanently sealed -> any delayed upsert is rejected!
    stale_res = adapter.upsert_unit_projection(
        projection_name=pname,
        generation_id=1,
        snapshot=replace(snap, memory_unit_id=uuid4(), entities=()),
    )
    assert stale_res.applied is False and stale_res.generation_sealed_rejected is True

    # Purge remaining unit via delete_unit_sources (permitted on sealed gen!) -> recovery commits!
    adapter.delete_unit_sources(
        projection_name=pname, generation_id=1, tenant_id=t1, memory_unit_id=u_rem, source_version=2
    )
    rec = decomm.recover_incomplete_decommission_ops(projection_name=pname)
    assert rec.committed == 1
    op_done = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_done is not None and op_done.status == "COMMITTED"


def test_stage4_inv_c4_crash_after_sealed_verified_before_tx4_and_explicit_resume_c2(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 4: Crash after TX 3b SEALED_VERIFIED -> explicit resume with C2 commits atomically."""
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c4_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    crashed_op: list[UUID] = []

    def _crash_after_tx3(op_id: UUID) -> None:
        crashed_op.append(op_id)
        raise RuntimeError("Simulated crash after SEALED_VERIFIED before TX 4")

    decomm._on_after_tx3_sealed_verified = _crash_after_tx3
    cap1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(RuntimeError, match="Simulated crash"):
        decomm.decommission_generation_verified_empty(cap1, projection_name=pname, generation_id=1)

    op_id = crashed_op[0]
    op_mid = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_mid is not None and op_mid.status == "SEALED_VERIFIED"
    assert op_mid.sealed_at is not None and op_mid.verified_empty_at is not None

    # PG target MUST NOT claim VERIFIED_EMPTY before TX 4!
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT * FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        assert trow is not None and trow["decommission_proof"] is None
        assert not store._is_generation_decommissioned_with_valid_proof(
            conn, target_row=trow, projection_name=pname, generation_id=1
        )

    # Explicit operator resume with fresh capability C2 -> atomic COMMITTED!
    decomm._on_after_tx3_sealed_verified = None
    cap2 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
        target_decommission_op_id=op_id,
    )
    res = decomm.resume_decommission_verified_empty(cap2, decommission_op_id=op_id)
    assert res.decommission_proof == "VERIFIED_EMPTY"
    op_done = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_done is not None and op_done.status == "COMMITTED"
    assert op_done.resume_capability_id == cap2.capability_id
    with stage4_env.db_pools.memory_connection() as conn:
        trow2 = conn.execute(
            "SELECT * FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        assert trow2 is not None
        assert store._is_generation_decommissioned_with_valid_proof(
            conn, target_row=trow2, projection_name=pname, generation_id=1
        )


def test_stage4_inv_c5_adapter_lost_after_seal_superseded_by_break_glass(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 5: Adapter permanently lost after SEALING -> recovery fails closed, break-glass supersedes."""
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c5_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    crashed_op: list[UUID] = []
    decomm._on_after_seal_before_verify = lambda oid: (crashed_op.append(oid), (_ for _ in ()).throw(RuntimeError("crash")))
    cap1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(RuntimeError):
        decomm.decommission_generation_verified_empty(cap1, projection_name=pname, generation_id=1)

    op_id = crashed_op[0]
    decomm._on_after_seal_before_verify = None
    adapter.set_healthy(False)

    # Automatic recovery MUST fail closed and never fabricate VERIFIED_EMPTY!
    rec = decomm.recover_incomplete_decommission_ops(projection_name=pname)
    assert rec.committed == 0 and rec.still_incomplete == 1

    # Break-glass supersedes open op cleanly -> SUPERSEDED_BY_BREAK_GLASS!
    cap_bg = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_GENERATION",
        projection_name=pname,
        generation_id=1,
    )
    res_bg = decomm.decommission_generation_break_glass(
        cap_bg, projection_name=pname, generation_id=1, reason="Backend permanently destroyed after seal"
    )
    assert op_id in res_bg.superseded_op_ids
    op_sup = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_sup is not None and op_sup.status == "SUPERSEDED_BY_BREAK_GLASS"
    assert len(decomm.list_incomplete_decommission_ops(projection_name=pname)) == 0
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT * FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        assert trow is not None
        assert store._is_generation_decommissioned_with_valid_proof(
            conn, target_row=trow, projection_name=pname, generation_id=1
        )


def test_stage4_inv_c6_concurrent_duplicate_initiate_and_concurrent_recovery_pg(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 6: Real multi-connection PG duplicate initiate serialization + concurrent recovery."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4c6")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c6_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, store, worker, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    m = store.create_memory_unit(tenant_id=t1, created_by_user_id=u1, content="Concurrent decomm unit")
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    del_req = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False)
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET status = 'PROCESSED', processed_at = now() WHERE tenant_id = %s AND op_type = 'GRAPH_DELETE'",
            (t1,),
        )

    # Slow down seal_generation slightly so both concurrent callers overlap cleanly!
    entered_seal = threading.Event()
    release_seal = threading.Event()
    orig_seal = adapter.seal_generation

    def _slow_seal(**kwargs: Any) -> Any:
        entered_seal.set()
        release_seal.wait(timeout=5.0)
        return orig_seal(**kwargs)

    adapter.seal_generation = _slow_seal  # type: ignore[method-assign]

    cap_a = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    cap_b = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )

    with ThreadPoolExecutor(max_workers=3) as pool:
        fut_a = pool.submit(
            decomm.decommission_generation_verified_empty,
            cap_a,
            projection_name=pname,
            generation_id=1,
        )
        assert entered_seal.wait(timeout=10.0)
        # Concurrent caller B attempts duplicate initiation -> rejected DECOMMISSION_ALREADY_IN_PROGRESS without consuming cap_b!
        fut_b = pool.submit(
            decomm.decommission_generation_verified_empty,
            cap_b,
            projection_name=pname,
            generation_id=1,
        )
        # Concurrent receipt reconciler runs in parallel -> zero deadlocks!
        fut_rec = pool.submit(
            worker.reconcile_deletion_receipt_for_request,
            tenant_id=t1,
            deletion_request_id=del_req.deletion_request_id,
            projection_name=pname,
            generation_id=1,
        )
        with pytest.raises(MemoryProjectionDecommissionError) as exc_b:
            fut_b.result(timeout=10.0)
        assert exc_b.value.code == "DECOMMISSION_ALREADY_IN_PROGRESS"
        release_seal.set()
        res_a = fut_a.result(timeout=10.0)
        fut_rec.result(timeout=10.0)

    assert res_a.decommission_proof == "VERIFIED_EMPTY"
    with stage4_env.db_pools.memory_connection() as conn:
        cap_b_consumed = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap_b.capability_id,),
        ).fetchone()
    assert cap_b_consumed is None


def test_stage4_inv_c7_target_recreated_while_sealed_verified_fails_closed(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Investigation C Test 7: Target deleted & recreated while op is SEALED_VERIFIED -> TX 4 fails closed."""
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_c7_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings, adapters={pname: adapter}, openfga_platform_operators=(plat_op,)
    )

    crashed_op: list[UUID] = []
    decomm._on_after_tx3_sealed_verified = lambda oid: (crashed_op.append(oid), (_ for _ in ()).throw(RuntimeError("crash")))
    cap1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(RuntimeError):
        decomm.decommission_generation_verified_empty(cap1, projection_name=pname, generation_id=1)

    op_id = crashed_op[0]
    decomm._on_after_tx3_sealed_verified = None

    # Delete and recreate target with a strictly newer created_at incarnation!
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            "DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_targets (
                projection_name, projection_kind, backend_type, status,
                active_generation_id, serving_generation_id, created_at, updated_at
            )
            VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', 'DRAINING', 1, NULL,
                    clock_timestamp() + interval '1 second', clock_timestamp() + interval '1 second')
            """,
            (pname,),
        )

    cap2 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
        target_decommission_op_id=op_id,
    )
    with pytest.raises(MemoryProjectionDecommissionError) as exc_inc:
        decomm.resume_decommission_verified_empty(cap2, decommission_op_id=op_id)
    assert exc_inc.value.code == "TARGET_INCARNATION_CHANGED"
    # New target incarnation MUST NOT be mutated!
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT status, decommission_proof FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
    assert trow is not None and trow["status"] == "DRAINING" and trow["decommission_proof"] is None


def test_stage4_migration_0015_constraints_and_partial_unique_active_index(
    stage4_env: _Stage4TestEnv,
) -> None:
    """Verify Migration 0015 CHECK constraints and uq_memory_proj_decomm_ops_active enforcement."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4m15")
    plat_op = stage4_env.seed_platform_operator()
    pname = stage4_env.register_target(
        projection_name=f"proj_m15_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    now_ts = stage4_env.db_now()
    cap1, cap2 = uuid4(), uuid4()
    op1, op2 = uuid4(), uuid4()

    # 1. Partial unique index rejects 2 simultaneous active decommission ops for the same (P, G),
    #    then permits a new active op once the first transitions to terminal FAILED_PRE_SEAL!
    with stage4_env.db_pools.memory_connection() as conn:
        for cid in (cap1, cap2):
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_global_operator_consumed_capabilities (
                    capability_id, allowed_action, projection_name, generation_id,
                    operator_user_id, issued_at, expires_at
                )
                VALUES (%s, 'DECOMMISSION_VERIFIED_EMPTY', %s, 1, %s, %s, %s)
                """,
                (cid, pname, plat_op, now_ts, now_ts + timedelta(seconds=30)),
            )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_decommission_ops (
                decommission_op_id, projection_name, generation_id, action, status,
                initiated_by_user_id, initiated_by_principal, capability_id,
                correlation_id, target_created_at_snapshot
            )
            VALUES (%s, %s, 1, 'DECOMMISSION_VERIFIED_EMPTY', 'SEALING', %s, %s, %s, %s, %s)
            """,
            (op1, pname, plat_op, format_ref("user", plat_op), cap1, uuid4(), now_ts),
        )
        with pytest.raises(psycopg.errors.UniqueViolation):
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_decommission_ops (
                        decommission_op_id, projection_name, generation_id, action, status,
                        initiated_by_user_id, initiated_by_principal, capability_id,
                        correlation_id, target_created_at_snapshot
                    )
                    VALUES (%s, %s, 1, 'DECOMMISSION_VERIFIED_EMPTY', 'REQUESTED', %s, %s, %s, %s, %s)
                    """,
                    (op2, pname, plat_op, format_ref("user", plat_op), cap2, uuid4(), now_ts),
                )
        conn.execute(
            "UPDATE orbi_memory.memory_projection_decommission_ops SET status = 'FAILED_PRE_SEAL' WHERE decommission_op_id = %s",
            (op1,),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_decommission_ops (
                decommission_op_id, projection_name, generation_id, action, status,
                initiated_by_user_id, initiated_by_principal, capability_id,
                correlation_id, target_created_at_snapshot
            )
            VALUES (%s, %s, 1, 'DECOMMISSION_VERIFIED_EMPTY', 'REQUESTED', %s, %s, %s, %s, %s)
            """,
            (op2, pname, plat_op, format_ref("user", plat_op), cap2, uuid4(), now_ts),
        )

    # 2. CHECK constraint deferral_count <= attempt_count enforced at DB level!
    with stage4_env.db_pools.memory_connection() as conn:
        uid_m = uuid4()
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_units (
                memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                content, content_hash, source_provenance, trust_tier, valid_from
            )
            VALUES (%s, %s, %s, %s, 'check constraint unit', 'h_m15', 'user:test', 'user_explicit', now())
            """,
            (uid_m, t1, u1, format_ref("user", u1)),
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                        payload, status, attempt_count, deferral_count
                    )
                    VALUES (%s, %s, %s, 'DELETE', 'DELETION_COORDINATOR', '{}'::jsonb, 'PENDING', 1, 2)
                    """,
                    (uuid4(), t1, uid_m),
                )


def test_stage4_forensic_resume_no_existence_oracle_already_decommissioned_and_denial_audits(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Verify forensic fixes: no resume existence oracle, durable PG-denial audit, no overwrite of existing proof."""
    plat_op = stage4_env.seed_platform_operator()
    op_openfga_only = stage4_env.seed_platform_operator(grant_pg=False)
    pname = stage4_env.register_target(
        projection_name=f"proj_for1_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    adapter = InMemoryDerivedGraphAdapter()
    _, _, _, _, _, decomm, issuer = stage4_env.make_services(
        m0_settings,
        adapters={pname: adapter},
        openfga_platform_operators=(plat_op, op_openfga_only),
    )

    # 1. Resume existence oracle guard: forged capability against nonexistent op_id MUST fail with
    #    MemoryAuthorizationError (NOT MemoryNotFoundError!).
    fake_op_id = uuid4()
    bad_cap = replace(
        issuer.issue(
            operator_user_id=plat_op,
            allowed_action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
            projection_name=pname,
            generation_id=1,
            target_decommission_op_id=fake_op_id,
        ),
        signature="0" * 64,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.resume_decommission_verified_empty(bad_cap, decommission_op_id=fake_op_id)

    # 2. In-TX PG platform_operators denial emits durable memory.decommission.graph_projection_denied audit!
    cap_pg_denied = issuer.issue(
        operator_user_id=op_openfga_only,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryAuthorizationError):
        decomm.decommission_generation_verified_empty(
            cap_pg_denied, projection_name=pname, generation_id=1
        )
    with stage4_env.db_pools.app_connection() as conn:
        pg_deny_audit = conn.execute(
            """
            SELECT details ->> 'reason_code' AS reason_code
            FROM orbi_app.audit_events
            WHERE event_type = 'memory.decommission.graph_projection_denied'
              AND details ->> 'capability_id' = %s
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (str(cap_pg_denied.capability_id),),
        ).fetchone()
    assert pg_deny_audit is not None and pg_deny_audit["reason_code"] == "PG_PLATFORM_OPERATOR_DENIED"

    # 3. Break-glass decommissions target -> subsequent VERIFIED_EMPTY MUST fail ALREADY_DECOMMISSIONED
    #    without consuming C1 or overwriting OPERATOR_ATTESTED_DESTROYED / decommission_reason!
    cap_bg = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_BREAK_GLASS_GENERATION",
        projection_name=pname,
        generation_id=1,
    )
    decomm.decommission_generation_break_glass(
        cap_bg, projection_name=pname, generation_id=1, reason="Hardware permanently destroyed"
    )
    cap_dup_ve = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=pname,
        generation_id=1,
    )
    with pytest.raises(MemoryProjectionDecommissionError) as exc_dup:
        decomm.decommission_generation_verified_empty(
            cap_dup_ve, projection_name=pname, generation_id=1
        )
    assert exc_dup.value.code == "ALREADY_DECOMMISSIONED"
    with stage4_env.db_pools.memory_connection() as conn:
        trow = conn.execute(
            "SELECT decommission_proof, decommission_reason FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (pname,),
        ).fetchone()
        cap_consumed = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_global_operator_consumed_capabilities WHERE capability_id = %s",
            (cap_dup_ve.capability_id,),
        ).fetchone()
    assert trow is not None
    assert trow["decommission_proof"] == "OPERATOR_ATTESTED_DESTROYED"
    assert trow["decommission_reason"] == "Hardware permanently destroyed"
    assert cap_consumed is None


def test_stage4_forensic_tx3_monotonic_status_concurrent_recovery_and_sla_failure_preservation(
    stage4_env: _Stage4TestEnv,
    m0_settings: OrbiSettings,
) -> None:
    """Verify forensic fixes: monotonic TX 3 checkpointing, concurrent recovery safety, SLA failure preservation, mismatch classification."""
    t1, (u1,) = stage4_env.seed_tenant_users(slug_prefix="s4for2")
    plat_op = stage4_env.seed_platform_operator()
    p_rec = stage4_env.register_target(
        projection_name=f"proj_for2a_{uuid4().hex[:6]}",
        status="DRAINING",
        active_generation_id=1,
        serving_generation_id=None,
    )
    p_sla = stage4_env.register_target(
        projection_name=f"proj_for2b_{uuid4().hex[:6]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    adapter_rec = InMemoryDerivedGraphAdapter()
    adapter_sla = InMemoryDerivedGraphAdapter()
    _, _, _, store, worker, decomm, issuer = stage4_env.make_services(
        m0_settings,
        adapters={p_rec: adapter_rec, p_sla: adapter_sla},
        openfga_platform_operators=(plat_op,),
        deletion_propagation_sla_seconds=60.0,
    )

    # 1. Crash after TX 3b SEALED_VERIFIED -> stale TX 3 checkpoint with new_status='SEALING' MUST NOT regress!
    crashed_ops: list[UUID] = []
    decomm._on_after_tx3_sealed_verified = lambda oid: (
        crashed_ops.append(oid),
        (_ for _ in ()).throw(RuntimeError("crash_after_tx3")),
    )
    cap1 = issuer.issue(
        operator_user_id=plat_op,
        allowed_action="DECOMMISSION_VERIFIED_EMPTY",
        projection_name=p_rec,
        generation_id=1,
    )
    with pytest.raises(RuntimeError, match="crash_after_tx3"):
        decomm.decommission_generation_verified_empty(cap1, projection_name=p_rec, generation_id=1)
    op_id = crashed_ops[0]
    decomm._on_after_tx3_sealed_verified = None

    regressed = decomm._tx3_checkpoint_op(
        decommission_op_id=op_id,
        projection_name=p_rec,
        new_status="SEALING",
        sealed_confirmed=False,
        verified_empty_confirmed=False,
        evidence=None,
        error_summary="[ADAPTER_UNAVAILABLE] stale concurrent timeout",
        increment_attempt=True,
    )
    assert regressed.status == "SEALED_VERIFIED"
    assert regressed.verified_empty_evidence is not None

    # Concurrent recovery workers both converge cleanly on the same op with zero failed counts!
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(decomm.recover_incomplete_decommission_ops, projection_name=p_rec)
        f2 = pool.submit(decomm.recover_incomplete_decommission_ops, projection_name=p_rec)
        s1 = f1.result(timeout=10.0)
        s2 = f2.result(timeout=10.0)
    assert s1.failed == 0 and s2.failed == 0
    assert (s1.committed + s2.committed) >= 1
    op_done = decomm.get_decommission_op(decommission_op_id=op_id)
    assert op_done is not None and op_done.status == "COMMITTED"

    # 2. Hard failure (live verification mismatch) after SLA expiry MUST keep FAILED_REQUIRES_RECONCILIATION
    #    (not regress to PENDING_PROPAGATION!) AND prune_graph_projections_and_complete_deletion MUST raise
    #    MemoryProjectionLiveVerificationMismatchError!
    m = store.create_memory_unit(
        tenant_id=t1,
        created_by_user_id=u1,
        content="SLA + mismatch preservation unit",
        graph_entities=[
            GraphEntityAssertionInput(
                entity_id="topic:sla_mm",
                entity_type="topic",
                canonical_key="sla_mm",
                label="SlaMM",
            )
        ],
    )
    worker.reconcile_once(projection_name=p_sla, generation_id=1)
    ctx = MemoryAuthContext(tenant_id=t1, actor_user_id=u1, actor_principal=format_ref("user", u1))
    del_req = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[m.memory_unit_id], execute_inline=False
    )
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_requests
            SET propagation_sla_deadline_at = clock_timestamp() - interval '10 seconds'
            WHERE deletion_request_id = %s
            """,
            (del_req.deletion_request_id,),
        )
    # Trigger SLA expiry -> FAILED_REQUIRES_RECONCILIATION
    store.reconcile_pending_deletions(tenant_id=t1, max_attempts=5, ignore_backoff=True)
    r_sla = store.get_deletion_request(tenant_id=t1, deletion_request_id=del_req.deletion_request_id)
    assert r_sla is not None and r_sla.status == DeletionState.FAILED_REQUIRES_RECONCILIATION

    # Forge VERIFIED_ABSENT while adapter still holds facts -> non-exhausted mismatch error!
    with stage4_env.db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'PROCESSED', processed_at = now()
            WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'GRAPH_DELETE'
            """,
            (t1, m.memory_unit_id),
        )
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'VERIFIED_ABSENT', verified_absent_at = now()
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (del_req.deletion_request_id, p_sla),
        )
    with pytest.raises(MemoryProjectionLiveVerificationMismatchError):
        store.prune_graph_projections_and_complete_deletion(
            tenant_id=t1, deletion_request_id=del_req.deletion_request_id
        )
    r_after_mm = store.get_deletion_request(tenant_id=t1, deletion_request_id=del_req.deletion_request_id)
    assert r_after_mm is not None and r_after_mm.status == DeletionState.FAILED_REQUIRES_RECONCILIATION
