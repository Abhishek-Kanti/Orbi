"""M6.3 Stage 4 tests: PostgresGraphBranch, TemporalBranch, and Tier-1 DeterministicQueryUnderstanding."""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchAuthzFilter,
    DeterministicQueryUnderstanding,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    PostgresGraphBranch,
    QueryIntent,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    TemporalBranch,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod15_audit import AuditService


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _seed_household(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    users: list[tuple[UUID, str, str]],
) -> UUID:
    tenant_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
        )
        for uid, handle, role in users:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{handle}-{uid.hex[:8]}", handle),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, role),
            )
    return tenant_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))


def test_m6_3_stage4_tier1_deterministic_query_understanding() -> None:
    """Verify Tier-1 DeterministicQueryUnderstanding (zero LLM calls, selective branch activation)."""
    qu = DeterministicQueryUnderstanding()
    now_2026 = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)

    # MEM-EVAL-05: Non-temporal query MUST skip TemporalBranch.
    plan_spotify = qu.analyze(
        "What is my Spotify playlist naming convention?",
        now_utc=now_2026,
    )
    assert plan_spotify.analyzer_mode == "DETERMINISTIC_PARSER"
    assert plan_spotify.intent == QueryIntent.FACT_LOOKUP
    assert plan_spotify.temporal_constraint is None
    assert "temporal" not in plan_spotify.activated_branches
    assert "graph" not in plan_spotify.activated_branches
    assert {"fts", "vector"}.issubset(plan_spotify.activated_branches)
    assert "Spotify" in plan_spotify.entities
    assert "spotify" in plan_spotify.keywords

    # MEM-EVAL-02: Exact identifier extraction without spurious temporal activation.
    plan_ocid = qu.analyze(
        "What is the instance ID ocid1.instance.oc1.hyd.xyz987 used for?",
        now_utc=now_2026,
    )
    assert "ocid1.instance.oc1.hyd.xyz987" in plan_ocid.identifier_tokens
    assert "ocid1.instance.oc1.hyd.xyz987" in plan_ocid.keywords
    assert plan_ocid.temporal_constraint is None
    assert "temporal" not in plan_ocid.activated_branches
    assert {"fts", "vector"}.issubset(plan_ocid.activated_branches)

    # MEM-EVAL-03: Relational query activates GraphBranch and extracts named entity.
    plan_rel = qu.analyze(
        "Which contractor fixed the kitchen plumbing we discussed with Priya?",
        now_utc=now_2026,
    )
    assert plan_rel.use_graph_traversal is True
    assert plan_rel.intent == QueryIntent.ENTITY_RELATION
    assert "graph" in plan_rel.activated_branches
    assert "temporal" not in plan_rel.activated_branches
    assert "Priya" in plan_rel.entities

    # MEM-EVAL-04: HISTORICAL vs CURRENT temporal constraint parsing.
    plan_2023 = qu.analyze("Where was I working in 2023?", now_utc=now_2026)
    assert plan_2023.intent == QueryIntent.TEMPORAL_RECALL
    assert plan_2023.temporal_constraint is not None
    assert plan_2023.temporal_constraint.mode == TemporalQueryMode.HISTORICAL
    assert plan_2023.temporal_constraint.target_ts is not None
    assert plan_2023.temporal_constraint.target_ts.year == 2023
    assert "temporal" in plan_2023.activated_branches

    plan_now = qu.analyze("Where do I work now?", now_utc=now_2026)
    assert plan_now.temporal_constraint is not None
    assert plan_now.temporal_constraint.mode == TemporalQueryMode.CURRENT
    assert "temporal" in plan_now.activated_branches

    # MEM-EVAL-06: RANGE parsing ("between Nov 2024 and Jan 2025").
    plan_rng = qu.analyze(
        "Which employers did I work for between Nov 2024 and Jan 2025?",
        now_utc=now_2026,
    )
    assert plan_rng.intent == QueryIntent.TEMPORAL_RECALL
    assert plan_rng.temporal_constraint is not None
    assert plan_rng.temporal_constraint.mode == TemporalQueryMode.RANGE
    assert plan_rng.temporal_constraint.range_start == datetime(2024, 11, 1, tzinfo=timezone.utc)
    assert plan_rng.temporal_constraint.range_end == datetime(2025, 2, 1, tzinfo=timezone.utc)
    assert "temporal" in plan_rng.activated_branches

    # MEM-EVAL-07: Combined valid-time + system-time ("believed on Feb 1, 2025 about June 1, 2023").
    plan_bitemp = qu.analyze(
        "What did Orbi believe on Feb 1, 2025 about where I worked on June 1, 2023?",
        now_utc=now_2026,
    )
    assert plan_bitemp.intent == QueryIntent.TEMPORAL_RECALL
    assert plan_bitemp.temporal_constraint is not None
    assert plan_bitemp.temporal_constraint.mode == TemporalQueryMode.HISTORICAL
    assert plan_bitemp.temporal_constraint.target_ts == datetime(2023, 6, 1, tzinfo=timezone.utc)
    assert plan_bitemp.temporal_constraint.as_of_recorded_ts == datetime(2025, 2, 1, tzinfo=timezone.utc)
    assert "Orbi" not in plan_bitemp.entities

    # MEM-EVAL-09/10: Relational synthesis query.
    plan_apollo = qu.analyze("Who is advising Project Apollo?", now_utc=now_2026)
    assert plan_apollo.use_graph_traversal is True
    assert "graph" in plan_apollo.activated_branches
    assert "Project Apollo" in plan_apollo.entities

    # Preference intent without temporal activation.
    plan_pref = qu.analyze("What kind of coffee do I prefer?", now_utc=now_2026)
    assert plan_pref.intent == QueryIntent.PREFERENCE_CHECK
    assert plan_pref.temporal_constraint is None
    assert "temporal" not in plan_pref.activated_branches

    # Explicit overrides take precedence.
    override_tc = TemporalConstraint(
        mode=TemporalQueryMode.HISTORICAL,
        target_ts=datetime(2021, 5, 1, tzinfo=timezone.utc),
    )
    plan_override = qu.analyze(
        "notes",
        now_utc=now_2026,
        explicit_subject_entity_ids=("project:apollo",),
        explicit_temporal_constraint=override_tc,
    )
    assert plan_override.use_graph_traversal is True
    assert plan_override.temporal_constraint == override_tc
    assert {"fts", "vector", "graph", "temporal"}.issubset(plan_override.activated_branches)


def test_m6_3_stage4_graph_branch_multi_hop_and_tenant_isolation(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """MEM-EVAL-03: 1-2 hop PostgreSQL graph retrieval, hop bounds, provenance, and tenant isolation."""
    uid_a = uuid4()
    uid_other = uuid4()
    tenant_a = _seed_household(db_pools, slug_prefix="m63s4g1a", users=[(uid_a, "alice", "OWNER")])
    tenant_b = _seed_household(db_pools, slug_prefix="m63s4g1b", users=[(uid_other, "other", "OWNER")])

    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s4-g1-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s4")
    authz.register_entity_tuples(
        writes=[
            TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_a}"),
            TupleKey(user=f"user:{uid_other}", relation="admin", object=f"tenant:{tenant_b}"),
        ],
        actor="test:m6_3_s4",
    )

    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    graph_branch = PostgresGraphBranch(db_pools, store=store)
    qu = DeterministicQueryUnderstanding()

    ctx_a = MemoryAuthContext(
        tenant_id=tenant_a,
        actor_user_id=uid_a,
        actor_principal=format_ref("user", uid_a),
    )

    try:
        # Hop 1 memory: Priya recommended Ramesh.
        m_hop1 = store.create_memory_unit(
            tenant_id=tenant_a,
            created_by_user_id=uid_a,
            summary="Priya plumber recommendation",
            content="Priya recommended Ramesh as a reliable neighborhood contractor.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya",
                    entity_type="person",
                    canonical_key="priya",
                    label="Priya",
                ),
                GraphEntityAssertionInput(
                    entity_id="person:ramesh",
                    entity_type="person",
                    canonical_key="ramesh",
                    label="Ramesh",
                ),
            ),
            graph_edges=(
                GraphEdgeInput(
                    from_entity_id="person:priya",
                    predicate="recommended",
                    to_entity_id="person:ramesh",
                ),
            ),
        )
        # Hop 2 memory: Ramesh fixed the kitchen sink.
        m_hop2 = store.create_memory_unit(
            tenant_id=tenant_a,
            created_by_user_id=uid_a,
            summary="Kitchen sink repair",
            content="Ramesh fixed the leaking kitchen sink pipe last weekend.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:ramesh",
                    entity_type="person",
                    canonical_key="ramesh",
                    label="Ramesh",
                ),
                GraphEntityAssertionInput(
                    entity_id="item:kitchen_sink",
                    entity_type="item",
                    canonical_key="kitchen_sink",
                    label="Kitchen Sink",
                ),
            ),
            graph_edges=(
                GraphEdgeInput(
                    from_entity_id="person:ramesh",
                    predicate="fixed",
                    to_entity_id="item:kitchen_sink",
                ),
            ),
        )
        # Other tenant creates same entity IDs — MUST remain completely invisible to tenant_a.
        m_other_tenant = store.create_memory_unit(
            tenant_id=tenant_b,
            created_by_user_id=uid_other,
            summary="Other tenant Priya note",
            content="Other tenant Priya secret contractor note.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya",
                    entity_type="person",
                    canonical_key="priya",
                    label="Priya",
                ),
            ),
        )

        # Tier-1 QU -> PostgresGraphBranch (max_hops=2)
        plan = qu.analyze("Which contractor fixed the kitchen plumbing we discussed with Priya?")
        assert "graph" in plan.activated_branches

        res_2hop = graph_branch.retrieve_authorized(
            query=plan.raw_query,
            auth_ctx=ctx_a,
            entity_hints=plan.entities,
            keywords=plan.keywords,
            max_hops=2,
            top_k=10,
        )
        assert not res_2hop.failed_closed
        ids_2hop = [c.memory_unit_id for c in res_2hop.candidates]
        assert m_hop1.memory_unit_id in ids_2hop
        assert m_hop2.memory_unit_id in ids_2hop
        assert m_other_tenant.memory_unit_id not in ids_2hop
        assert res_2hop.graph_traversal is not None
        assert any(len(p.edges) == 2 for p in res_2hop.graph_traversal.paths)

        # Strict 1-hop bound from explicit person:priya seed MUST NOT traverse hop 2 (item:kitchen_sink).
        res_1hop = graph_branch.retrieve_authorized(
            query="Priya",
            auth_ctx=ctx_a,
            subject_entity_ids=("person:priya",),
            max_hops=1,
            top_k=10,
        )
        assert not res_1hop.failed_closed
        assert res_1hop.graph_traversal is not None
        assert all(len(p.edges) <= 1 for p in res_1hop.graph_traversal.paths)
        entity_ids_1hop = {e.entity_id for e in res_1hop.graph_traversal.entities}
        assert "person:priya" in entity_ids_1hop
        assert "person:ramesh" in entity_ids_1hop
        assert "item:kitchen_sink" not in entity_ids_1hop

        with pytest.raises(ValueError, match="max_hops"):
            graph_branch.retrieve_authorized(
                query="Priya",
                auth_ctx=ctx_a,
                max_hops=3,
            )
    finally:
        _cleanup_tenant(db_pools, tenant_a)
        _cleanup_tenant(db_pools, tenant_b)


def test_m6_3_stage4_graph_branch_convergent_privacy_multihop_tombstone_and_fail_closed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """MEM-EVAL-09/10: Convergent entity privacy, private-label oracle prevention, 2-hop leak drop, tombstones, OpenFGA outage."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m63s4gpriv",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s4-gpriv-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s4")
    authz.register_entity_tuples(
        writes=[
            TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
            TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
        ],
        actor="test:m6_3_s4",
    )

    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    graph_branch = PostgresGraphBranch(db_pools, store=store)

    ctx_alice = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_alice,
        actor_principal=format_ref("user", uid_alice),
    )
    ctx_bob = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_bob,
        actor_principal=format_ref("user", uid_bob),
    )

    try:
        # MEM-EVAL-09: Convergent entity project:apollo backed by shared + private memories.
        m_apollo_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Project Apollo public overview",
            content="Project Apollo is our family home renovation schedule.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="project:apollo",
                    entity_type="project",
                    canonical_key="project_apollo",
                    label="Project Apollo",
                    attributes={"scope": "renovation"},
                ),
            ),
        )
        m_apollo_private = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Project Apollo private budget",
            content="Project Apollo confidential reserve budget codename Nighthawk.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="project:apollo",
                    entity_type="project",
                    canonical_key="project_apollo",
                    label="Project Apollo Nighthawk Confidential",
                    attributes={"secret_codename": "Nighthawk"},
                ),
            ),
        )

        # MEM-EVAL-10: 2-hop chain where hop 1 is shared and hop 2 is private.
        m_hop1_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Apollo vendor review",
            content="Project Apollo underwent a shared vendor review.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="entity:vendor_review",
                    entity_type="process",
                    canonical_key="vendor_review",
                    label="Vendor Review",
                ),
            ),
            graph_edges=(
                GraphEdgeInput(
                    from_entity_id="project:apollo",
                    predicate="reviewed_by",
                    to_entity_id="entity:vendor_review",
                ),
            ),
        )
        m_hop2_private = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Private advisor link",
            content="Vendor Review was secretly advised by Dr. Vance.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:advisor_vance",
                    entity_type="person",
                    canonical_key="advisor_vance",
                    label="Dr. Vance",
                ),
            ),
            graph_edges=(
                GraphEdgeInput(
                    from_entity_id="entity:vendor_review",
                    predicate="advised_by",
                    to_entity_id="person:advisor_vance",
                ),
            ),
        )

        # 1. Alice sees both shared & private assertions AND the 2-hop path to Dr. Vance.
        res_alice = graph_branch.retrieve_authorized(
            query="Who is advising Project Apollo?",
            auth_ctx=ctx_alice,
            entity_hints=("Project Apollo",),
            max_hops=2,
        )
        assert not res_alice.failed_closed
        alice_ids = {c.memory_unit_id for c in res_alice.candidates}
        assert m_apollo_shared.memory_unit_id in alice_ids
        assert m_apollo_private.memory_unit_id in alice_ids
        assert m_hop1_shared.memory_unit_id in alice_ids
        assert m_hop2_private.memory_unit_id in alice_ids
        assert res_alice.graph_traversal is not None
        assert any(e.entity_id == "person:advisor_vance" for e in res_alice.graph_traversal.entities)

        # 2. Bob sees ONLY shared facts on Project Apollo & hop 1; ZERO private labels/attrs/hop-2!
        res_bob = graph_branch.retrieve_authorized(
            query="Who is advising Project Apollo?",
            auth_ctx=ctx_bob,
            entity_hints=("Project Apollo",),
            max_hops=2,
        )
        assert not res_bob.failed_closed
        bob_ids = {c.memory_unit_id for c in res_bob.candidates}
        assert m_apollo_shared.memory_unit_id in bob_ids
        assert m_hop1_shared.memory_unit_id in bob_ids
        assert m_apollo_private.memory_unit_id not in bob_ids
        assert m_hop2_private.memory_unit_id not in bob_ids

        assert res_bob.graph_traversal is not None
        bob_entity_ids = {e.entity_id for e in res_bob.graph_traversal.entities}
        assert "project:apollo" in bob_entity_ids
        assert "entity:vendor_review" in bob_entity_ids
        assert "person:advisor_vance" not in bob_entity_ids
        apollo_proj = next(e for e in res_bob.graph_traversal.entities if e.entity_id == "project:apollo")
        assert apollo_proj.labels == ("Project Apollo",)
        assert all("Nighthawk" not in str(a) for _, a in apollo_proj.attributes_by_source)
        assert all(len(p.edges) == 1 for p in res_bob.graph_traversal.paths)

        # 3. Private-label oracle prevention: Bob searching "Nighthawk" MUST NOT seed project:apollo.
        res_bob_oracle = graph_branch.retrieve_authorized(
            query="Nighthawk",
            auth_ctx=ctx_bob,
            entity_hints=("Nighthawk",),
            max_hops=2,
        )
        assert not res_bob_oracle.failed_closed
        assert res_bob_oracle.candidates == ()
        assert res_bob_oracle.reason == "NO_SEED_ENTITIES"

        # 4. Immediate tombstone suppression BEFORE graph pruning runs.
        store.mark_memory_pending_deletion(
            auth_ctx=ctx_alice,
            memory_unit_id=m_hop1_shared.memory_unit_id,
        )
        res_bob_post_tombstone = graph_branch.retrieve_authorized(
            query="Project Apollo",
            auth_ctx=ctx_bob,
            entity_hints=("Project Apollo",),
            max_hops=2,
        )
        assert not res_bob_post_tombstone.failed_closed
        post_ids = {c.memory_unit_id for c in res_bob_post_tombstone.candidates}
        assert m_hop1_shared.memory_unit_id not in post_ids
        assert m_apollo_shared.memory_unit_id in post_ids
        assert res_bob_post_tombstone.graph_traversal is not None
        assert res_bob_post_tombstone.graph_traversal.edges == ()
        assert res_bob_post_tombstone.graph_traversal.paths == ()

        # 5. OpenFGA outage MUST fail closed with zero candidates and empty graph traversal.
        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            db_pools,
            broken_client,
            store_name=authz._store_name,
            audit_service=audit,
        )
        broken_store = MemoryFoundationStore(
            db_pools,
            authz_service=broken_authz,
            audit_service=audit,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        broken_graph = PostgresGraphBranch(db_pools, store=broken_store)
        res_outage = broken_graph.retrieve_authorized(
            query="Project Apollo",
            auth_ctx=ctx_alice,
            entity_hints=("Project Apollo",),
            max_hops=2,
        )
        assert res_outage.failed_closed is True
        assert res_outage.candidates == ()
        assert res_outage.graph_traversal is not None
        assert res_outage.graph_traversal.entities == ()
        assert res_outage.graph_traversal.edges == ()
        assert res_outage.graph_traversal.paths == ()
        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage4_temporal_branch_bitemporal_deletion_and_authz(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """MEM-EVAL-04/06/07 & MEM-DEL-06: TemporalBranch CURRENT/HISTORICAL/RANGE/as_of_recorded_ts, deletion, privacy, quarantine, fail-closed."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m63s4temp",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s4-temp-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s4")
    authz.register_entity_tuples(
        writes=[
            TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
            TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
        ],
        actor="test:m6_3_s4",
    )

    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    temporal_branch = TemporalBranch(db_pools, authz_gate=store.authz_gate)

    ctx_alice = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_alice,
        actor_principal=format_ref("user", uid_alice),
    )
    ctx_bob = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_bob,
        actor_principal=format_ref("user", uid_bob),
    )

    try:
        # 1. Employment timeline: AlphaCorp (2022-01-01) -> REFINE -> SUPERSEDE_SUCCESSION to BetaSystems (2024-12-01).
        t_alpha_start = datetime(2022, 1, 1, tzinfo=timezone.utc)
        t_beta_start = datetime(2024, 12, 1, tzinfo=timezone.utc)
        t_2023 = datetime(2023, 6, 15, tzinfo=timezone.utc)
        t_2026 = datetime(2026, 6, 1, tzinfo=timezone.utc)

        r_a1 = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Employer history",
                content="Alice worked at AlphaCorp as an engineer",
                subject_entity_ids=("person:alice",),
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t_alpha_start,
            ),
        )
        assert r_a1.outcome == ResolutionOutcome.CREATE
        assert r_a1.memory_unit is not None
        u_a1 = r_a1.memory_unit

        r_a2 = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Employer history refined",
                content="Alice worked at AlphaCorp as a senior staff platform engineer",
                subject_entity_ids=("person:alice",),
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t_alpha_start,
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=u_a1.memory_unit_id,
            ),
        )
        assert r_a2.outcome == ResolutionOutcome.REFINE
        assert r_a2.memory_unit is not None
        u_a2 = r_a2.memory_unit

        r_b = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Current employer",
                content="Alice now works at BetaSystems as a principal engineer",
                subject_entity_ids=("person:alice",),
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t_beta_start,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=u_a2.memory_unit_id,
            ),
        )
        assert r_b.outcome == ResolutionOutcome.SUPERSEDE_SUCCESSION
        assert r_b.memory_unit is not None
        u_b = r_b.memory_unit

        # MEM-EVAL-04: CURRENT returns only BetaSystems; HISTORICAL(2023) returns refined AlphaCorp (u_a2), not u_a1.
        res_curr = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.CURRENT, target_ts=t_2026),
            subject_entity_ids=("person:alice",),
            now_utc=t_2026,
        )
        assert not res_curr.failed_closed
        assert [c.memory_unit_id for c in res_curr.candidates] == [u_b.memory_unit_id]

        res_hist_2023 = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.HISTORICAL, target_ts=t_2023),
            subject_entity_ids=("person:alice",),
            now_utc=t_2026,
        )
        assert not res_hist_2023.failed_closed
        assert [c.memory_unit_id for c in res_hist_2023.candidates] == [u_a2.memory_unit_id]

        # MEM-EVAL-06: RANGE [Nov 2024, Feb 2025) overlaps BOTH AlphaCorp (ended Dec 2024) and BetaSystems (started Dec 2024).
        res_range = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=datetime(2024, 11, 1, tzinfo=timezone.utc),
                range_end=datetime(2025, 2, 1, tzinfo=timezone.utc),
            ),
            subject_entity_ids=("person:alice",),
            now_utc=t_2026,
        )
        assert not res_range.failed_closed
        range_ids = {c.memory_unit_id for c in res_range.candidates}
        assert range_ids == {u_a2.memory_unit_id, u_b.memory_unit_id}

        # Non-overlapping RANGE [2020-01-01, 2021-01-01) returns empty.
        res_range_empty = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=datetime(2020, 1, 1, tzinfo=timezone.utc),
                range_end=datetime(2021, 1, 1, tzinfo=timezone.utc),
            ),
            subject_entity_ids=("person:alice",),
            now_utc=t_2026,
        )
        assert not res_range_empty.failed_closed
        assert res_range_empty.candidates == ()

        # 2. MEM-EVAL-07: SUPERSEDE_CORRECTION + as_of_recorded_ts system-time belief reconstruction.
        t_valid_city = datetime(2023, 1, 1, tzinfo=timezone.utc)
        r_err = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="2023 city",
                content="Alice lived in Mumbai in 2023",
                subject_entity_ids=("city:alice_2023",),
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t_valid_city,
            ),
        )
        assert r_err.memory_unit is not None
        u_err = r_err.memory_unit
        as_of_before_correction = u_err.recorded_from + timedelta(milliseconds=5)

        r_corr = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="2023 city corrected",
                content="Alice actually lived in Hyderabad in 2023",
                subject_entity_ids=("city:alice_2023",),
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t_valid_city,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_memory_unit_id=u_err.memory_unit_id,
            ),
        )
        assert r_corr.outcome == ResolutionOutcome.SUPERSEDE_CORRECTION
        assert r_corr.memory_unit is not None
        u_corr = r_corr.memory_unit

        # Current belief about 2023 -> ONLY corrected Hyderabad.
        res_corr_now = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.HISTORICAL,
                target_ts=datetime(2023, 6, 1, tzinfo=timezone.utc),
            ),
            subject_entity_ids=("city:alice_2023",),
            now_utc=t_2026,
        )
        assert [c.memory_unit_id for c in res_corr_now.candidates] == [u_corr.memory_unit_id]

        # Prior belief snapshot (as_of_recorded_ts before correction) -> ONLY prior erroneous Mumbai.
        res_corr_asof = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.HISTORICAL,
                target_ts=datetime(2023, 6, 1, tzinfo=timezone.utc),
                as_of_recorded_ts=as_of_before_correction,
            ),
            subject_entity_ids=("city:alice_2023",),
            now_utc=t_2026,
        )
        assert [c.memory_unit_id for c in res_corr_asof.candidates] == [u_err.memory_unit_id]

        # 3. MEM-DEL-06: Explicitly deleted memory MUST NOT be recoverable even via HISTORICAL or as_of_recorded_ts.
        del_req = store.mark_memory_pending_deletion(
            auth_ctx=ctx_alice,
            memory_unit_id=u_err.memory_unit_id,
        )
        store.prune_graph_projections_and_complete_deletion(
            tenant_id=tenant_id,
            deletion_request_id=del_req.deletion_request_id,
        )
        res_deleted_asof = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.HISTORICAL,
                target_ts=datetime(2023, 6, 1, tzinfo=timezone.utc),
                as_of_recorded_ts=as_of_before_correction,
            ),
            subject_entity_ids=("city:alice_2023",),
            now_utc=t_2026,
        )
        assert res_deleted_asof.candidates == ()

        # 4. Private vs shared isolation & quarantined candidate zero visibility.
        u_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Shared 2024 vacation",
            content="Family vacation in Goa during December 2024.",
            subject_entity_ids=("trip:goa",),
            valid_from=datetime(2024, 12, 10, tzinfo=timezone.utc),
        )
        # Quarantined candidate (low-trust conflicting claim) MUST have zero visibility.
        res_quarantine = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Conflicting employer guess",
                content="Alice might work at GammaCorp",
                subject_entity_ids=("person:alice",),
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.45,
                valid_from=t_2026,
            ),
        )
        assert res_quarantine.outcome == ResolutionOutcome.NEEDS_CLARIFICATION

        res_bob_priv = temporal_branch.retrieve_authorized(
            auth_ctx=ctx_bob,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=datetime(2024, 1, 1, tzinfo=timezone.utc),
                range_end=datetime(2027, 1, 1, tzinfo=timezone.utc),
            ),
            now_utc=t_2026,
        )
        bob_ids = {c.memory_unit_id for c in res_bob_priv.candidates}
        assert u_shared.memory_unit_id in bob_ids
        assert u_b.memory_unit_id not in bob_ids
        assert u_a2.memory_unit_id not in bob_ids
        assert u_corr.memory_unit_id not in bob_ids

        # 5. OpenFGA outage fails closed on TemporalBranch.
        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            db_pools,
            broken_client,
            store_name=authz._store_name,
            audit_service=audit,
        )
        broken_gate = BranchAuthzFilter(db_pools, authz_service=broken_authz)
        broken_temporal = TemporalBranch(db_pools, authz_gate=broken_gate)
        res_outage = broken_temporal.retrieve_authorized(
            auth_ctx=ctx_alice,
            temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.CURRENT, target_ts=t_2026),
            subject_entity_ids=("person:alice",),
            now_utc=t_2026,
        )
        assert res_outage.failed_closed is True
        assert res_outage.candidates == ()
        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)
