"""M6.6 / Phase 1 Brain KG Ports tests: behavior parity, Option 1A structural provenance,
3-5 hop authorization, intermediate bridge blocking, rollback, idempotency, and opt-in ontology.
"""

from __future__ import annotations

import socket
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ONTOLOGY_VERSION,
    ORBI_ASSERTION_META_KEY,
    REDACTED_CANONICAL_KEY,
    REDACTED_ENTITY_TYPE,
    AuthoritativeGraphFactStore,
    BranchAuthzFilter,
    CanonicalEntityType,
    DeletionState,
    DeterministicQueryUnderstanding,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphRetrievalBranch,
    GraphSeedCandidate,
    GraphTraversalQuery,
    HybridMemoryRetriever,
    KnowledgeGraphQueryPort,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    MemoryRetrievalPort,
    PgVectorBranch,
    PostgresAuthoritativeGraphFactStore,
    PostgresFtsBranch,
    PostgresGraphBranch,
    PostgresKnowledgeGraphQueryAdapter,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawGraphSubgraph,
    ResolutionOutcome,
    RetrievalBranchPort,
    RetrievalBranchRequest,
    StubEmbeddingAdapter,
    TemporalBranch,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    attach_ontology_provenance,
    authorize_and_reconstruct_graph,
    authorize_seed_candidates,
    is_active_belief_only,
    normalize_entity_type,
    normalize_predicate,
    resolve_authorized_structural_metadata,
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


def _make_authz_and_store(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    *,
    prefix: str,
    tuple_writes: Sequence[TupleKey],
    graph_fact_store: AuthoritativeGraphFactStore | None = None,
    graph_query_port: KnowledgeGraphQueryPort | None = None,
) -> tuple[AuthorizationService, AuditService, MemoryFoundationStore]:
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-{prefix}-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor=f"test:{prefix}")
    if tuple_writes:
        authz.register_entity_tuples(writes=list(tuple_writes), actor=f"test:{prefix}")
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
        graph_fact_store=graph_fact_store,
        graph_query_port=graph_query_port,
    )
    return authz, audit, store


# ---------------------------------------------------------------------------
# Pure Unit Tests: Ontology (Decision 2 — Option 2A), Completeness, Protocols
# ---------------------------------------------------------------------------


def test_phase1_opt_in_ontology_helpers_non_destructive() -> None:
    """Decision 2 (Option 2A): verify explicit tested synonyms, pass-through, and provenance."""
    assert ONTOLOGY_VERSION == "1.0.0"
    assert CanonicalEntityType.EVENT.value == "event"
    assert CanonicalEntityType.DECISION.value == "decision"
    assert CanonicalEntityType.ARTIFACT.value == "artifact"

    # Explicit tested entity-type synonyms
    et_company = normalize_entity_type("company")
    assert et_company.canonical == "organization"
    assert et_company.raw_original == "company"
    assert et_company.was_normalized is True
    assert et_company.is_canonical_core is True
    assert et_company.ontology_version == ONTOLOGY_VERSION

    et_person = normalize_entity_type("person")
    assert et_person.canonical == "person"
    assert et_person.was_normalized is False
    assert et_person.is_canonical_core is True

    # Unknown custom entity type passes through verbatim
    et_custom = normalize_entity_type("CustomGadget")
    assert et_custom.canonical == "CustomGadget"
    assert et_custom.raw_original == "CustomGadget"
    assert et_custom.was_normalized is False
    assert et_custom.is_canonical_core is False

    # Explicit tested predicate synonyms
    p_works = normalize_predicate("works_for")
    assert p_works.canonical == "works_at"
    assert p_works.raw_original == "works_for"
    assert p_works.was_normalized is True
    assert p_works.is_canonical_core is True

    p_dec = normalize_predicate("made_decision")
    assert p_dec.canonical == "decided_in"
    assert p_dec.was_normalized is True

    # Unknown custom predicate passes through verbatim
    p_custom = normalize_predicate("co_authored_with_mentor")
    assert p_custom.canonical == "co_authored_with_mentor"
    assert p_custom.raw_original == "co_authored_with_mentor"
    assert p_custom.was_normalized is False
    assert p_custom.is_canonical_core is False

    # Non-destructive provenance helper preserves original input map and records raw value on change
    orig_attrs = {"role": "engineer"}
    enriched = attach_ontology_provenance(
        orig_attrs,
        field_name="predicate",
        raw_original="works_for",
        canonical="works_at",
    )
    assert orig_attrs == {"role": "engineer"}
    assert enriched == {
        "role": "engineer",
        "_raw_predicate": "works_for",
        "_ontology_version": ONTOLOGY_VERSION,
    }
    unchanged = attach_ontology_provenance(
        orig_attrs,
        field_name="predicate",
        raw_original="works_at",
        canonical="works_at",
    )
    assert unchanged == {"role": "engineer"}


def test_phase1_legacy_structural_completeness_fail_closed_unit() -> None:
    """Option 1A: never infer all assertions authorized when completeness is unproven."""
    tenant_id = uuid4()
    u1 = uuid4()
    legacy_assertion = RawEntityAssertion(
        entity_id="person:legacy",
        memory_unit_id=u1,
        label="Legacy",
        attributes={},
        asserted_entity_type=None,
        asserted_canonical_key=None,
    )

    # Incomplete flag -> fail closed even if the single returned assertion is authorized.
    incomplete_prof = RawEntityProfileRecord(
        tenant_id=tenant_id,
        entity_id="person:legacy",
        entity_type="medical_specialist",
        canonical_key="secret_doc",
        assertions=(legacy_assertion,),
        total_assertion_count=1,
        assertions_complete=False,
    )
    assert resolve_authorized_structural_metadata(incomplete_prof, (legacy_assertion,)) == (
        REDACTED_ENTITY_TYPE,
        REDACTED_CANONICAL_KEY,
    )

    # Additional unauthorized assertion exists (total_assertion_count=2, only 1 authorized) -> fail closed.
    partial_prof = RawEntityProfileRecord(
        tenant_id=tenant_id,
        entity_id="person:legacy",
        entity_type="medical_specialist",
        canonical_key="secret_doc",
        assertions=(legacy_assertion,),
        total_assertion_count=2,
        assertions_complete=True,
    )
    assert resolve_authorized_structural_metadata(partial_prof, (legacy_assertion,)) == (
        REDACTED_ENTITY_TYPE,
        REDACTED_CANONICAL_KEY,
    )

    # Proven complete AND all assertions authorized -> allowed.
    complete_prof = RawEntityProfileRecord(
        tenant_id=tenant_id,
        entity_id="person:legacy",
        entity_type="person",
        canonical_key="public_contact",
        assertions=(legacy_assertion,),
        total_assertion_count=1,
        assertions_complete=True,
    )
    assert resolve_authorized_structural_metadata(complete_prof, (legacy_assertion,)) == (
        "person",
        "public_contact",
    )

    # Pure temporal helper parity check (no SQL dependency)
    assert is_active_belief_only(None) is True
    assert is_active_belief_only(TemporalConstraint(mode=TemporalQueryMode.CURRENT)) is True
    assert is_active_belief_only(TemporalConstraint(mode=TemporalQueryMode.HISTORICAL)) is False
    assert is_active_belief_only(TemporalConstraint(mode=TemporalQueryMode.RANGE)) is False
    assert (
        is_active_belief_only(
            TemporalConstraint(
                mode=TemporalQueryMode.CURRENT,
                as_of_recorded_ts=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
        )
        is False
    )


def test_phase1_port_protocols_and_no_premature_methods(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify 4 Phase 1 protocols, zero fake no-op mutations on query port, and deferred load_unit_facts."""
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    query_adapter = PostgresKnowledgeGraphQueryAdapter(db_pools)

    assert isinstance(fact_store, AuthoritativeGraphFactStore)
    assert isinstance(query_adapter, KnowledgeGraphQueryPort)

    # Refinement #1 & #5: no fake no-op lifecycle methods on PG query adapter, no premature load_unit_facts.
    for forbidden in (
        "upsert_unit_projection",
        "retire_unit_projection",
        "prune_unit_sources",
        "verify_unit_sources_absent",
    ):
        assert not hasattr(query_adapter, forbidden)
    assert not hasattr(fact_store, "load_unit_facts")

    uid = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m66proto", users=[(uid, "alice", "OWNER")])
    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66proto",
            tuple_writes=[TupleKey(user=f"user:{uid}", relation="admin", object=f"tenant:{tenant_id}")],
        )
        retriever = store.build_default_retriever()
        assert isinstance(retriever, MemoryRetrievalPort)
        for b in (
            PostgresFtsBranch(db_pools, authz_gate=store.authz_gate),
            PgVectorBranch(
                db_pools,
                authz_gate=store.authz_gate,
                embedding_adapter=StubEmbeddingAdapter(),
            ),
            GraphRetrievalBranch(db_pools, store=store),
            TemporalBranch(db_pools, authz_gate=store.authz_gate),
        ):
            assert isinstance(b, RetrievalBranchPort)
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group A: Behavior-Parity Verification (Refinement #6)
# ---------------------------------------------------------------------------


def test_phase1_behavior_parity_1_and_2_hop_rrf_and_single_path_execute(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Refinement #6: 1-hop/2-hop parity, default max_hops=2, RRF parity, and single-path execute()."""
    uid = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m66par", users=[(uid, "alice", "OWNER")])
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid,
        actor_principal=format_ref("user", uid),
    )

    try:
        authz, audit, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66par",
            tuple_writes=[TupleKey(user=f"user:{uid}", relation="admin", object=f"tenant:{tenant_id}")],
        )
        now_utc = datetime.now(timezone.utc)

        # Create 2-hop graph: Priya -> Ramesh -> Kitchen Sink
        m1 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid,
            summary="Priya plumber referral",
            content="Priya recommended Ramesh for plumbing repairs.",
            subject_entity_ids=("person:priya", "person:ramesh"),
            valid_from=now_utc - timedelta(days=30),
            graph_entities=(
                GraphEntityAssertionInput("person:priya", "person", "priya", label="Priya"),
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", label="Ramesh"),
            ),
            graph_edges=(GraphEdgeInput("person:priya", "recommended", "person:ramesh"),),
        )
        m2 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid,
            summary="Ramesh fixed kitchen sink",
            content="Ramesh fixed the kitchen sink leak last month.",
            subject_entity_ids=("person:ramesh", "item:kitchen_sink"),
            valid_from=now_utc - timedelta(days=10),
            graph_entities=(
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", label="Ramesh"),
                GraphEntityAssertionInput("item:kitchen_sink", "item", "kitchen_sink", label="Kitchen Sink"),
            ),
            graph_edges=(GraphEdgeInput("person:ramesh", "fixed", "item:kitchen_sink"),),
        )
        store.reconcile_pending_embeddings(worker_id="test:m66par")

        qu = DeterministicQueryUnderstanding()
        query = "Which contractor fixed the kitchen plumbing we discussed with Priya?"
        plan = qu.analyze(query, now_utc=now_utc)
        req = RetrievalBranchRequest(
            query=plan.raw_query,
            query_plan=plan,
            auth_ctx=ctx,
            top_k=10,
            max_hops=2,
            temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.CURRENT),
            now_utc=now_utc,
        )

        # Single-path parity across all 4 branches: execute(req) == retrieve_authorized(...)
        fts = PostgresFtsBranch(db_pools, authz_gate=store.authz_gate)
        vec = PgVectorBranch(
            db_pools,
            authz_gate=store.authz_gate,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        graph = PostgresGraphBranch(db_pools, store=store)
        temporal = TemporalBranch(db_pools, authz_gate=store.authz_gate)

        assert fts.execute(req) == fts.retrieve_authorized(
            query=req.query,
            auth_ctx=ctx,
            top_k=10,
            temporal_constraint=req.temporal_constraint,
            now_utc=now_utc,
        )
        assert vec.execute(req) == vec.retrieve_authorized(
            query=req.query,
            auth_ctx=ctx,
            top_k=10,
            temporal_constraint=req.temporal_constraint,
            now_utc=now_utc,
        )
        g_exec = graph.execute(req)
        g_direct = graph.retrieve_authorized(
            query=req.query,
            auth_ctx=ctx,
            top_k=10,
            max_hops=2,
            entity_hints=plan.entities,
            keywords=plan.keywords,
            temporal_constraint=req.temporal_constraint,
            now_utc=now_utc,
        )
        assert g_exec == g_direct
        # Verify exact single-seed 1-hop vs 2-hop parity: m1 (hop 0/1) strictly outscores m2 (hop 2).
        g_single = graph.retrieve_authorized(
            query="Priya",
            auth_ctx=ctx,
            subject_entity_ids=("person:priya",),
            top_k=10,
            max_hops=2,
            temporal_constraint=req.temporal_constraint,
            now_utc=now_utc,
        )
        by_id = {c.memory_unit_id: c for c in g_single.candidates}
        assert m1.memory_unit_id in by_id
        assert m2.memory_unit_id in by_id
        assert by_id[m1.memory_unit_id].raw_score > by_id[m2.memory_unit_id].raw_score
        assert by_id[m1.memory_unit_id].raw_score == pytest.approx(2.7)
        assert by_id[m2.memory_unit_id].raw_score == pytest.approx(1.3)

        assert temporal.execute(req) == temporal.retrieve_authorized(
            auth_ctx=ctx,
            temporal_constraint=req.temporal_constraint,  # type: ignore[arg-type]
            top_k=10,
            keywords=plan.keywords,
            now_utc=now_utc,
        )

        # Default max_hops=2 in HybridMemoryRetriever + RRF k=60 parity
        retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        res = retriever.retrieve(query=query, auth_ctx=ctx, now_utc=now_utc)
        assert not res.failed_closed
        assert not res.degraded
        assert "graph" in res.activated_branches
        fused_ids = {c.memory_unit_id for c in res.items}
        assert {m1.memory_unit_id, m2.memory_unit_id}.issubset(fused_ids)

        # Graph-branch runtime error -> graceful degradation (FTS/Vector survive!)
        class _FailingGraphPort:
            def find_seed_entities(self, **kwargs: Any) -> tuple[GraphSeedCandidate, ...]:
                raise RuntimeError("simulated external graph outage")

            def traverse_subgraph(self, **kwargs: Any) -> RawGraphSubgraph:
                raise RuntimeError("simulated external graph outage")

        degraded_retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=StubEmbeddingAdapter(),
            graph_query_port=_FailingGraphPort(),
        )
        deg_res = degraded_retriever.retrieve(query=query, auth_ctx=ctx, now_utc=now_utc)
        assert not deg_res.failed_closed
        assert deg_res.degraded is True
        assert "graph" in deg_res.degraded_branches
        assert len(deg_res.items) >= 1

        # OpenFGA outage -> fail closed identically via execute() and retrieve_authorized()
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
        fc_exec = broken_graph.execute(req)
        fc_direct = broken_graph.retrieve_authorized(
            query=req.query,
            auth_ctx=ctx,
            top_k=10,
            max_hops=2,
            entity_hints=plan.entities,
            keywords=plan.keywords,
            temporal_constraint=req.temporal_constraint,
            now_utc=now_utc,
        )
        assert fc_exec.failed_closed is True
        assert fc_direct.failed_closed is True
        assert fc_exec.candidates == ()
        assert fc_direct.candidates == ()
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group B1: Match-Specific Seed Provenance & Option 1A Structural Protection
# ---------------------------------------------------------------------------


def test_phase1_match_specific_seed_provenance_and_structural_metadata_protection(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Refinements #1, #2, #3 + Decision 1 (Option 1A) & Decision 2 (Option 2A verbatim persistence)."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66sec",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    ctx_alice = MemoryAuthContext(tenant_id, uid_alice, format_ref("user", uid_alice))
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66sec",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )
        graph_branch = GraphRetrievalBranch(db_pools, store=store)

        # 1. Convergent entity where Alice writes PRIVATE first (setting table-level entity_type/canonical_key)
        #    and then attaches a SHARED assertion with non-sensitive entity_type/canonical_key.
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            content="Dr. Smith is Alice's private oncologist.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:p_conv",
                    entity_type="medical_specialist",
                    canonical_key="dr_oncologist_smith",
                    label="Dr. Smith Oncology",
                    attributes={"clinic": "Private Cancer Center"},
                ),
            ),
        )
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Smith is our family contact.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:p_conv",
                    entity_type="company",  # Decision 2 (Option 2A): verify preserved verbatim!
                    canonical_key="smith_contact",
                    label="Smith Contact",
                    attributes={"note": "family"},
                ),
            ),
            graph_edges=(),
        )

        # Bob querying Alice's private canonical_key OR private label MUST NOT seed person:p_conv!
        res_bob_priv_key = graph_branch.retrieve_authorized(
            query="oncologist",
            auth_ctx=ctx_bob,
            entity_hints=("dr_oncologist_smith",),
        )
        assert not res_bob_priv_key.failed_closed
        assert res_bob_priv_key.candidates == ()
        assert res_bob_priv_key.reason == "NO_SEED_ENTITIES"

        res_bob_priv_lbl = graph_branch.retrieve_authorized(
            query="Oncology",
            auth_ctx=ctx_bob,
            entity_hints=("Oncology",),
        )
        assert res_bob_priv_lbl.candidates == ()
        assert res_bob_priv_lbl.reason == "NO_SEED_ENTITIES"

        # Bob querying his OWN authorized shared canonical_key/label succeeds with zero private metadata
        # AND _orbi_meta stripped cleanly AND verbatim entity_type="company" preserved (Decision 2)!
        res_bob_shared = graph_branch.retrieve_authorized(
            query="smith_contact",
            auth_ctx=ctx_bob,
            entity_hints=("smith_contact",),
        )
        assert len(res_bob_shared.candidates) == 1
        assert res_bob_shared.graph_traversal is not None
        assert len(res_bob_shared.graph_traversal.entities) == 1
        proj = res_bob_shared.graph_traversal.entities[0]
        assert proj.entity_id == "person:p_conv"
        assert proj.entity_type == "company"
        assert proj.canonical_key == "smith_contact"
        assert proj.labels == ("Smith Contact",)
        assert all(ORBI_ASSERTION_META_KEY not in attrs for _, attrs in proj.attributes_by_source)
        assert all("oncologist" not in str(v).lower() for _, attrs in proj.attributes_by_source for v in attrs.values())

        # 2. Edge-only endpoint protection (Refinement #3):
        #    Alice has a PRIVATE assertion on person:secret_doc, and a SHARED edge person:alice -> person:secret_doc
        #    with NO assertion on person:secret_doc in the shared memory.
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            content="Private record about Dr. Secret.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:secret_doc",
                    entity_type="private_oncologist",
                    canonical_key="cancer_specialist_xyz",
                    label="Dr. Secret",
                    attributes={"clinic": "Secret Clinic"},
                ),
            ),
        )
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Alice met with person:secret_doc.",
            graph_entities=(
                GraphEntityAssertionInput("person:alice_pub", "person", "alice_pub", label="Alice"),
            ),
            graph_edges=(
                # Decision 2 (Option 2A): non-canonical synonym predicate preserved verbatim!
                GraphEdgeInput("person:alice_pub", "works_for", "person:secret_doc"),
            ),
        )

        # Authorized incident edge MUST NOT allow Bob to seed via person:secret_doc's private canonical_key!
        res_bob_edge_oracle = graph_branch.retrieve_authorized(
            query="cancer_specialist_xyz",
            auth_ctx=ctx_bob,
            entity_hints=("cancer_specialist_xyz",),
        )
        assert res_bob_edge_oracle.candidates == ()
        assert res_bob_edge_oracle.reason == "NO_SEED_ENTITIES"

        # Bob traversing from person:alice_pub sees the authorized edge (verbatim predicate "works_for"),
        # NEVER sees person:secret_doc's private entity_type, canonical_key, label, or attributes!
        trav_bob = store.traverse_authorized_graph(
            auth_ctx=ctx_bob,
            seed_entity_ids=("person:alice_pub",),
            max_hops=2,
        )
        assert len(trav_bob.edges) == 1
        assert trav_bob.edges[0].predicate == "works_for"
        assert trav_bob.edges[0].to_entity_id == "person:secret_doc"
        # Unasserted endpoint is NOT exposed in entities (zero private endpoint metadata leak!)
        assert {e.entity_id for e in trav_bob.entities} == {"person:alice_pub"}
        trav_repr = repr(trav_bob)
        for forbidden_secret in ("private_oncologist", "cancer_specialist_xyz", "Dr. Secret", "Secret Clinic"):
            assert forbidden_secret not in trav_repr

        # Alice (owner) still sees full authorized projection including person:secret_doc!
        trav_alice = store.traverse_authorized_graph(
            auth_ctx=ctx_alice,
            seed_entity_ids=("person:alice_pub",),
            max_hops=2,
        )
        assert "person:secret_doc" in {e.entity_id for e in trav_alice.entities}
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_phase1_legacy_structural_provenance_option_1a_fail_closed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Decision 1 (Option 1A): legacy rows without _orbi_meta require ALL assertions authorized."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66leg",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66leg",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )
        graph_branch = GraphRetrievalBranch(db_pools, store=store)

        m_shared_pure = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Legacy shared project.",
        )
        m_shared_mixed = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Mixed legacy project public note.",
        )
        m_priv_mixed = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            content="Mixed legacy project private note.",
        )

        # Insert raw LEGACY graph rows (attributes = '{}' — ZERO _orbi_meta!).
        with db_pools.memory_connection() as conn:
            # 1. Pure-authorized legacy entity (ALL assertions authorized for Bob).
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                VALUES (%s, 'project:legacy_clean', 'project', 'legacy_clean_key')
                """,
                (tenant_id,),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions
                    (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                VALUES (%s, %s, 'project:legacy_clean', %s, 'Legacy Clean', '{}'::jsonb)
                """,
                (uuid4(), tenant_id, m_shared_pure.memory_unit_id),
            )

            # 2. Convergent legacy entity (1 shared + 1 private assertion, both lacking _orbi_meta).
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                VALUES (%s, 'project:legacy_mixed', 'secret_legacy_type', 'secret_legacy_key')
                """,
                (tenant_id,),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions
                    (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                VALUES (%s, %s, 'project:legacy_mixed', %s, 'Public Banner Alpha', '{}'::jsonb)
                """,
                (uuid4(), tenant_id, m_shared_mixed.memory_unit_id),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions
                    (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                VALUES (%s, %s, 'project:legacy_mixed', %s, 'Secret Banner Omega', '{}'::jsonb)
                """,
                (uuid4(), tenant_id, m_priv_mixed.memory_unit_id),
            )

        # Case 1: Pure legacy entity where ALL assertions are authorized -> structural seed & metadata allowed.
        res_clean = graph_branch.retrieve_authorized(
            query="legacy_clean_key",
            auth_ctx=ctx_bob,
            entity_hints=("legacy_clean_key",),
        )
        assert len(res_clean.candidates) == 1
        assert res_clean.graph_traversal is not None
        assert res_clean.graph_traversal.entities[0].entity_type == "project"
        assert res_clean.graph_traversal.entities[0].canonical_key == "legacy_clean_key"

        # Case 2: Mixed legacy entity (has unauthorized assertion) -> structural-key seed MUST FAIL CLOSED!
        res_mixed_struct = graph_branch.retrieve_authorized(
            query="secret_legacy_key",
            auth_ctx=ctx_bob,
            entity_hints=("secret_legacy_key",),
        )
        assert res_mixed_struct.candidates == ()
        assert res_mixed_struct.reason == "NO_SEED_ENTITIES"

        # Case 3: Mixed legacy entity seeded via Bob's authorized label -> labels survive, structural fields REDACTED!
        res_mixed_lbl = graph_branch.retrieve_authorized(
            query="Public Banner Alpha",
            auth_ctx=ctx_bob,
            entity_hints=("Public Banner Alpha",),
        )
        assert len(res_mixed_lbl.candidates) == 1
        assert res_mixed_lbl.graph_traversal is not None
        mixed_ent = res_mixed_lbl.graph_traversal.entities[0]
        assert mixed_ent.labels == ("Public Banner Alpha",)
        assert mixed_ent.entity_type == REDACTED_ENTITY_TYPE
        assert mixed_ent.canonical_key == REDACTED_CANONICAL_KEY
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group B2: Independent 3-5 Hop Traversal, Intermediate Bridge Blocking & Supernode Caps
# ---------------------------------------------------------------------------


def test_phase1_bounded_3_to_5_hop_traversal_and_intermediate_bridge_blocking(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Test 3-5 hop traversal independently, unauthorized intermediate bridging, and supernode caps."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66hops",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    ctx_alice = MemoryAuthContext(tenant_id, uid_alice, format_ref("user", uid_alice))
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66hops",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )

        # Hop bounds validation: 0 and 6 rejected
        with pytest.raises(ValueError):
            store.traverse_authorized_graph(auth_ctx=ctx_alice, seed_entity_ids=("node:0",), max_hops=0)
        with pytest.raises(ValueError):
            store.traverse_authorized_graph(auth_ctx=ctx_alice, seed_entity_ids=("node:0",), max_hops=6)

        # Build a 5-hop chain: node:0 -> node:1 -> node:2 -> node:3 -> node:4 -> node:5
        # Edge 1 (node:1 -> node:2) is PRIVATE to Alice; all other edges are SHARED!
        for idx in range(5):
            is_private_bridge = idx == 1
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=uid_alice,
                proposed_visibility=(
                    VisibilityScope.PRIVATE_USER if is_private_bridge else VisibilityScope.SHARED_TENANT
                ),
                explicit_user_confirmation=not is_private_bridge,
                content=f"Chain link {idx} connecting node:{idx} to node:{idx + 1}.",
                graph_entities=(
                    GraphEntityAssertionInput(f"node:{idx}", "topic", f"node_{idx}", label=f"Node {idx}"),
                    GraphEntityAssertionInput(
                        f"node:{idx + 1}", "topic", f"node_{idx + 1}", label=f"Node {idx + 1}"
                    ),
                ),
                graph_edges=(GraphEdgeInput(f"node:{idx}", "links_to", f"node:{idx + 1}"),),
            )

        # Alice traverses 3, 4, and 5 hops independently and sees the exact expected frontier!
        for h in (3, 4, 5):
            trav = store.traverse_authorized_graph(
                auth_ctx=ctx_alice,
                seed_entity_ids=("node:0",),
                max_hops=h,
            )
            eids = {e.entity_id for e in trav.entities}
            assert eids == {f"node:{i}" for i in range(h + 1)}
            assert max(len(p.edges) for p in trav.paths) == h

        # Bob traverses with max_hops=5 from node:0:
        # Unauthorized edge (node:1 -> node:2) MUST BLOCK bridging to shared nodes 2, 3, 4, 5!
        trav_bob = store.traverse_authorized_graph(
            auth_ctx=ctx_bob,
            seed_entity_ids=("node:0",),
            max_hops=5,
        )
        bob_eids = {e.entity_id for e in trav_bob.entities}
        assert bob_eids == {"node:0", "node:1"}
        for blocked in ("node:2", "node:3", "node:4", "node:5"):
            assert blocked not in bob_eids
            assert all(blocked not in p.entity_ids for p in trav_bob.paths)

        # Supernode bounds test: hub connected to 10 leaves capped at max_degree_per_node=3, max_edges=3, max_paths=2
        hub_entities = [GraphEntityAssertionInput("hub:center", "topic", "hub_center", label="Hub")]
        hub_edges = []
        for i in range(10):
            hub_entities.append(GraphEntityAssertionInput(f"leaf:{i}", "topic", f"leaf_{i}", label=f"Leaf {i}"))
            hub_edges.append(GraphEdgeInput("hub:center", "connects", f"leaf:{i}"))
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Hub star graph for degree cap testing.",
            graph_entities=tuple(hub_entities),
            graph_edges=tuple(hub_edges),
        )
        raw_sub = store.graph_query_port.traverse_subgraph(
            tenant_id=tenant_id,
            query=GraphTraversalQuery(
                seed_entity_ids=("hub:center",),
                max_hops=2,
                max_degree_per_node=3,
                max_edges=3,
                max_paths=2,
            ),
        )
        assert raw_sub.truncated is True
        assert len(raw_sub.edges) == 3
        bounded_trav = store.traverse_authorized_graph(
            auth_ctx=ctx_alice,
            seed_entity_ids=("hub:center",),
            max_hops=2,
            max_degree_per_node=3,
            max_edges=3,
            max_paths=2,
        )
        assert len(bounded_trav.paths) <= 2
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group B3: Tenant Isolation, Custom-ACL, Lineage Deletion, Supersession, Rollback, Idempotency
# ---------------------------------------------------------------------------


def test_phase1_tenant_isolation_and_custom_acl_visibility(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify cross-tenant isolation on identical entity_ids and CUSTOM_ACL selective visibility."""
    uid_a1 = uuid4()
    uid_a2 = uuid4()
    uid_a3 = uuid4()
    uid_b1 = uuid4()
    tenant_a = _seed_household(
        db_pools,
        slug_prefix="m66ta",
        users=[(uid_a1, "a1", "OWNER"), (uid_a2, "a2", "MEMBER"), (uid_a3, "a3", "MEMBER")],
    )
    tenant_b = _seed_household(
        db_pools,
        slug_prefix="m66tb",
        users=[(uid_b1, "b1", "OWNER")],
    )
    ctx_a2 = MemoryAuthContext(tenant_a, uid_a2, format_ref("user", uid_a2))
    ctx_a3 = MemoryAuthContext(tenant_a, uid_a3, format_ref("user", uid_a3))
    ctx_b1 = MemoryAuthContext(tenant_b, uid_b1, format_ref("user", uid_b1))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66iso",
            tuple_writes=[
                TupleKey(user=f"user:{uid_a1}", relation="admin", object=f"tenant:{tenant_a}"),
                TupleKey(user=f"user:{uid_a2}", relation="member", object=f"tenant:{tenant_a}"),
                TupleKey(user=f"user:{uid_a3}", relation="member", object=f"tenant:{tenant_a}"),
                TupleKey(user=f"user:{uid_b1}", relation="admin", object=f"tenant:{tenant_b}"),
            ],
        )
        # CUSTOM_ACL memory in Tenant A visible ONLY to uid_a1 and uid_a2 (NOT uid_a3, NOT tenant_b).
        store.create_memory_unit(
            tenant_id=tenant_a,
            created_by_user_id=uid_a1,
            proposed_visibility=VisibilityScope.CUSTOM_ACL,
            explicit_user_confirmation=True,
            custom_reader_user_ids=(uid_a2,),
            content="Alex in Tenant A works at AlphaCorp.",
            graph_entities=(
                GraphEntityAssertionInput("person:alex", "person", "alex", label="Alex Tenant A"),
                GraphEntityAssertionInput("org:alpha", "organization", "alpha", label="AlphaCorp"),
            ),
            graph_edges=(GraphEdgeInput("person:alex", "works_at", "org:alpha"),),
        )
        # Same entity_id in Tenant B
        store.create_memory_unit(
            tenant_id=tenant_b,
            created_by_user_id=uid_b1,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Alex in Tenant B works at BetaCorp.",
            graph_entities=(
                GraphEntityAssertionInput("person:alex", "person", "alex", label="Alex Tenant B"),
                GraphEntityAssertionInput("org:beta", "organization", "beta", label="BetaCorp"),
            ),
            graph_edges=(GraphEdgeInput("person:alex", "works_at", "org:beta"),),
        )

        # uid_a2 (granted CUSTOM_ACL reader) sees AlphaCorp only
        t_a2 = store.traverse_authorized_graph(auth_ctx=ctx_a2, seed_entity_ids=("person:alex",), max_hops=2)
        assert {e.entity_id for e in t_a2.entities} == {"person:alex", "org:alpha"}

        # uid_a3 (same tenant, NOT granted CUSTOM_ACL) sees NOTHING
        t_a3 = store.traverse_authorized_graph(auth_ctx=ctx_a3, seed_entity_ids=("person:alex",), max_hops=2)
        assert t_a3.entities == ()
        assert t_a3.edges == ()

        # uid_b1 (Tenant B) sees BetaCorp ONLY — zero Tenant A leakage
        t_b1 = store.traverse_authorized_graph(auth_ctx=ctx_b1, seed_entity_ids=("person:alex",), max_hops=2)
        assert {e.entity_id for e in t_b1.entities} == {"person:alex", "org:beta"}
        assert "AlphaCorp" not in repr(t_b1)
    finally:
        _cleanup_tenant(db_pools, tenant_a)
        _cleanup_tenant(db_pools, tenant_b)


def test_phase1_lineage_deletion_supersession_and_temporal_retrieval(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify supersession writes via AuthoritativeGraphFactStore, temporal parity, and lineage deletion."""
    uid = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m66del", users=[(uid, "alice", "OWNER")])
    ctx = MemoryAuthContext(tenant_id, uid, format_ref("user", uid))

    try:
        authz, audit, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66del",
            tuple_writes=[TupleKey(user=f"user:{uid}", relation="admin", object=f"tenant:{tenant_id}")],
        )
        engine = MemoryResolutionEngine(
            db_pools,
            store=store,
            authz_service=authz,
            audit_service=audit,
        )
        t_2023 = datetime(2023, 6, 1, tzinfo=timezone.utc)
        t_2025 = datetime(2025, 6, 1, tzinfo=timezone.utc)

        # v1 (2023 era): Alice worked at OldCorp
        r1 = engine.resolve_candidate(
            auth_ctx=ctx,
            candidate=MemoryCandidateInput(
                content="Alice works at OldCorp.",
                subject_entity_ids=("person:alice", "org:oldcorp"),
                valid_from=t_2023,
                graph_entities=(
                    GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice"),
                    GraphEntityAssertionInput("org:oldcorp", "organization", "oldcorp", label="OldCorp"),
                ),
                graph_edges=(GraphEdgeInput("person:alice", "works_at", "org:oldcorp"),),
            ),
            idempotency_key="m66del-v1",
        )
        assert r1.outcome == ResolutionOutcome.CREATE and r1.memory_unit is not None

        # v2 (SUPERSEDE_SUCCESSION in 2025): Alice moved to NewCorp
        r2 = engine.resolve_candidate(
            auth_ctx=ctx,
            candidate=MemoryCandidateInput(
                content="Alice now works at NewCorp.",
                subject_entity_ids=("person:alice", "org:newcorp"),
                valid_from=t_2025,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=r1.memory_unit.memory_unit_id,
                graph_entities=(
                    GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice"),
                    GraphEntityAssertionInput("org:newcorp", "organization", "newcorp", label="NewCorp"),
                ),
                graph_edges=(GraphEdgeInput("person:alice", "works_at", "org:newcorp"),),
            ),
            idempotency_key="m66del-v2",
        )
        assert r2.outcome == ResolutionOutcome.SUPERSEDE_SUCCESSION and r2.memory_unit is not None

        # Unrelated memory on person:alice that MUST survive lineage deletion of employment history
        m_keep = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid,
            content="Alice prefers cold brew coffee.",
            graph_entities=(
                GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice"),
                GraphEntityAssertionInput("pref:coffee", "preference", "cold_brew", label="Cold Brew"),
            ),
            graph_edges=(GraphEdgeInput("person:alice", "prefers", "pref:coffee"),),
        )

        # Temporal parity: CURRENT sees NewCorp (not OldCorp); HISTORICAL(2024) sees OldCorp!
        retriever = store.build_default_retriever()
        res_curr = retriever.retrieve(
            query="Where does Alice work?",
            auth_ctx=ctx,
            temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.CURRENT),
            now_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        curr_ids = {c.memory_unit_id for c in res_curr.items}
        assert r2.memory_unit.memory_unit_id in curr_ids
        assert r1.memory_unit.memory_unit_id not in curr_ids

        res_hist = retriever.retrieve(
            query="Where did Alice work in 2024?",
            auth_ctx=ctx,
            temporal_constraint=TemporalConstraint(
                mode=TemporalQueryMode.HISTORICAL,
                target_ts=datetime(2024, 1, 1, tzinfo=timezone.utc),
            ),
            now_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        hist_ids = {c.memory_unit_id for c in res_hist.items}
        assert r1.memory_unit.memory_unit_id in hist_ids

        # Durable supersession-lineage deletion of v2 MUST scrub BOTH v2 and predecessor v1 + orphan orgs!
        del_req = store.initiate_durable_deletion(
            auth_ctx=ctx,
            target_memory_unit_ids=(r2.memory_unit.memory_unit_id,),
        )
        assert del_req.status == DeletionState.COMPLETED
        assert set(del_req.target_memory_unit_ids) == {
            r1.memory_unit.memory_unit_id,
            r2.memory_unit.memory_unit_id,
        }

        with db_pools.memory_connection() as conn:
            rem_a, rem_e = store.graph_fact_store.verify_unit_facts_absent(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=(r1.memory_unit.memory_unit_id, r2.memory_unit.memory_unit_id),
            )
            assert (rem_a, rem_e) == (0, 0)

        # Orphaned org:oldcorp and org:newcorp pruned, while person:alice & pref:coffee remain intact!
        remaining_eids = store.graph_fact_store.list_entity_ids(tenant_id=tenant_id)
        assert "org:oldcorp" not in remaining_eids
        assert "org:newcorp" not in remaining_eids
        assert {"person:alice", "pref:coffee"}.issubset(remaining_eids)

        trav_after = store.traverse_authorized_graph(auth_ctx=ctx, seed_entity_ids=("person:alice",), max_hops=2)
        assert {e.entity_id for e in trav_after.entities} == {"person:alice", "pref:coffee"}
        assert trav_after.edges[0].source_memory_unit_ids == (m_keep.memory_unit_id,)
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_phase1_transaction_rollback_and_idempotency(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify atomic rollback on AuthoritativeGraphFactStore failure and write/prune/resolve idempotency."""
    uid = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m66tx", users=[(uid, "alice", "OWNER")])
    ctx = MemoryAuthContext(tenant_id, uid, format_ref("user", uid))

    class _ExplodingGraphFactStore(PostgresAuthoritativeGraphFactStore):
        def __init__(self, pools: DatabasePools) -> None:
            super().__init__(pools)
            self.should_explode = False

        def write_unit_facts(self, conn: Any, **kwargs: Any) -> None:
            super().write_unit_facts(conn, **kwargs)
            if self.should_explode:
                raise RuntimeError("injected post-graph-write failure")

    try:
        exploding_store = _ExplodingGraphFactStore(db_pools)
        authz, audit, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66tx",
            tuple_writes=[TupleKey(user=f"user:{uid}", relation="admin", object=f"tenant:{tenant_id}")],
            graph_fact_store=exploding_store,
        )
        engine = MemoryResolutionEngine(
            db_pools,
            store=store,
            authz_service=authz,
            audit_service=audit,
        )

        # 1. Fault-injected rollback during create_memory_unit -> ZERO partial rows committed!
        exploding_store.should_explode = True
        with pytest.raises(RuntimeError, match="injected post-graph-write failure"):
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=uid,
                content="Should roll back completely.",
                graph_entities=(
                    GraphEntityAssertionInput("person:rb", "person", "rb", label="Rollback Person"),
                ),
            )

        with db_pools.memory_connection() as conn:
            assert conn.execute(
                "SELECT count(*) AS c FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"] == 0
            assert conn.execute(
                "SELECT count(*) AS c FROM orbi_memory.memory_entities WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"] == 0
            assert conn.execute(
                "SELECT count(*) AS c FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"] == 0

        # 2. Idempotent resolve_candidate replay, repeated write_unit_facts, and repeated prune_unit_facts
        exploding_store.should_explode = False
        cand = MemoryCandidateInput(
            content="Alice lives in Bengaluru.",
            subject_entity_ids=("person:alice", "place:blr"),
            graph_entities=(
                GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice"),
                GraphEntityAssertionInput("place:blr", "place", "bengaluru", label="Bengaluru"),
            ),
            graph_edges=(GraphEdgeInput("person:alice", "lives_in", "place:blr"),),
        )
        res_first = engine.resolve_candidate(auth_ctx=ctx, candidate=cand, idempotency_key="m66-idem-1")
        res_replay = engine.resolve_candidate(auth_ctx=ctx, candidate=cand, idempotency_key="m66-idem-1")
        assert res_first.memory_unit is not None
        assert res_replay.idempotent_replay is True
        assert res_replay.memory_unit is not None
        assert res_replay.memory_unit.memory_unit_id == res_first.memory_unit.memory_unit_id

        # Repeated write_unit_facts is idempotent (no duplicate assertions or edge sources)
        with db_pools.memory_connection() as conn:
            exploding_store.write_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_id=res_first.memory_unit.memory_unit_id,
                graph_entities=cand.graph_entities,
                graph_edges=cand.graph_edges,
            )
            a_cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"]
            e_cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"]
            assert a_cnt == 2
            assert e_cnt == 1

            # Repeated prune_unit_facts is idempotent
            p1 = exploding_store.prune_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=(res_first.memory_unit.memory_unit_id,),
            )
            p2 = exploding_store.prune_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_ids=(res_first.memory_unit.memory_unit_id,),
            )
            assert p1.deleted_assertions == 2
            assert p1.deleted_edge_sources == 1
            assert p2.deleted_assertions == 0
            assert p2.deleted_edge_sources == 0
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group B4: Backend Swappability & Missing-Provenance Fail-Closed Test
# ---------------------------------------------------------------------------


def test_phase1_mock_kg_query_port_swappability_and_missing_provenance_fail_closed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Prove GraphRetrievalBranch + HybridMemoryRetriever work end-to-end over a non-SQL mock KG port."""
    uid = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m66mock", users=[(uid, "alice", "OWNER")])
    ctx = MemoryAuthContext(tenant_id, uid, format_ref("user", uid))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66mock",
            tuple_writes=[TupleKey(user=f"user:{uid}", relation="admin", object=f"tenant:{tenant_id}")],
        )
        m_auth = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid,
            content="Decision D1 was made in Meeting M1.",
        )

        class _InMemoryMockKGPort:
            def find_seed_entities(
                self,
                *,
                tenant_id: UUID,
                terms: Sequence[str],
                explicit_entity_ids: Sequence[str] = (),
                limit: int = 25,
            ) -> tuple[GraphSeedCandidate, ...]:
                return (
                    # Missing-provenance seed MUST be dropped fail-closed!
                    GraphSeedCandidate(
                        entity_id="ghost:no_provenance",
                        source_memory_unit_ids=(),
                        match_basis="assertion_label",
                    ),
                    GraphSeedCandidate(
                        entity_id="decision:d1",
                        source_memory_unit_ids=(m_auth.memory_unit_id,),
                        match_basis="assertion_label",
                    ),
                )

            def traverse_subgraph(
                self,
                *,
                tenant_id: UUID,
                query: GraphTraversalQuery,
            ) -> RawGraphSubgraph:
                edge_id = uuid4()
                ghost_edge_id = uuid4()
                return RawGraphSubgraph(
                    seed_entity_ids=query.seed_entity_ids,
                    entities=(
                        RawEntityProfileRecord(
                            tenant_id=tenant_id,
                            entity_id="decision:d1",
                            entity_type="decision",
                            canonical_key="d1",
                            assertions=(
                                RawEntityAssertion(
                                    entity_id="decision:d1",
                                    memory_unit_id=m_auth.memory_unit_id,
                                    label="Decision D1",
                                    asserted_entity_type="decision",
                                    asserted_canonical_key="d1",
                                ),
                            ),
                            total_assertion_count=1,
                            assertions_complete=True,
                        ),
                        RawEntityProfileRecord(
                            tenant_id=tenant_id,
                            entity_id="event:m1",
                            entity_type="event",
                            canonical_key="m1",
                            assertions=(
                                RawEntityAssertion(
                                    entity_id="event:m1",
                                    memory_unit_id=m_auth.memory_unit_id,
                                    label="Meeting M1",
                                    asserted_entity_type="event",
                                    asserted_canonical_key="m1",
                                ),
                            ),
                            total_assertion_count=1,
                            assertions_complete=True,
                        ),
                        # Entity with zero assertions MUST be dropped fail-closed!
                        RawEntityProfileRecord(
                            tenant_id=tenant_id,
                            entity_id="ghost:unasserted",
                            entity_type="secret",
                            canonical_key="secret",
                            assertions=(),
                            total_assertion_count=0,
                            assertions_complete=True,
                        ),
                    ),
                    edges=(
                        RawEdgeRecord(
                            edge_id=edge_id,
                            tenant_id=tenant_id,
                            from_entity_id="decision:d1",
                            predicate="decided_in",
                            to_entity_id="event:m1",
                            sources=(RawEdgeSource(edge_id=edge_id, memory_unit_id=m_auth.memory_unit_id),),
                        ),
                        # Edge with zero sources MUST be dropped fail-closed!
                        RawEdgeRecord(
                            edge_id=ghost_edge_id,
                            tenant_id=tenant_id,
                            from_entity_id="decision:d1",
                            predicate="ghost_link",
                            to_entity_id="ghost:unasserted",
                            sources=(),
                        ),
                    ),
                )

        mock_port = _InMemoryMockKGPort()
        assert isinstance(mock_port, KnowledgeGraphQueryPort)

        # Direct seed authz check drops zero-provenance candidate
        seeds, fc, _ = authorize_seed_candidates(
            auth_ctx=ctx,
            candidates=mock_port.find_seed_entities(tenant_id=tenant_id, terms=("Decision",)),
            authz_gate=store.authz_gate,
        )
        assert not fc
        assert seeds == ("decision:d1",)

        # Full HybridMemoryRetriever wired with mock KG port returns authorized decision+meeting path
        retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=StubEmbeddingAdapter(),
            graph_query_port=mock_port,
        )
        res = retriever.retrieve(
            query="Who discussed Decision D1?",
            auth_ctx=ctx,
            subject_entity_ids=("decision:d1",),
        )
        assert not res.failed_closed
        assert res.graph_traversal is not None
        assert {e.entity_id for e in res.graph_traversal.entities} == {"decision:d1", "event:m1"}
        assert len(res.graph_traversal.edges) == 1
        assert res.graph_traversal.edges[0].predicate == "decided_in"
        assert any(c.memory_unit_id == m_auth.memory_unit_id for c in res.items)
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# Group B5: Targeted Security Fixes (Findings #1, #2, and #4 Parity)
# ---------------------------------------------------------------------------


def test_phase1_explicit_subject_id_existence_oracle_closed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Finding #1 (HIGH): nonexistent, private-only, and unauthorized custom-ACL explicit subject IDs
    MUST produce byte-for-byte indistinguishable results under both normal OpenFGA and OpenFGA outage.
    """
    uid_alice = uuid4()
    uid_bob = uuid4()
    uid_carol = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66orac",
        users=[
            (uid_alice, "alice", "OWNER"),
            (uid_bob, "bob", "MEMBER"),
            (uid_carol, "carol", "MEMBER"),
        ],
    )
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        authz, audit, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66orac",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_carol}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )

        # Entity backed exclusively by Alice's PRIVATE_USER memory (invisible to Bob).
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            content="Alice private therapist details.",
            subject_entity_ids=("person:alice_private_only",),
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:alice_private_only",
                    entity_type="person",
                    canonical_key="alice_private_only",
                    label="Dr. Private",
                ),
            ),
        )
        # Entity backed exclusively by Alice's CUSTOM_ACL memory granted only to Carol (invisible to Bob).
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.CUSTOM_ACL,
            explicit_user_confirmation=True,
            custom_reader_user_ids=(uid_carol,),
            content="Alice and Carol confidential legal advisor.",
            subject_entity_ids=("person:alice_custom_only",),
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:alice_custom_only",
                    entity_type="person",
                    canonical_key="alice_custom_only",
                    label="Advisor Custom",
                ),
            ),
        )

        nonexistent_id = "person:does_not_exist_999"
        private_id = "person:alice_private_only"
        custom_id = "person:alice_custom_only"

        # 1. Normal OpenFGA operation: all three MUST be 100% indistinguishable!
        t_none = store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(nonexistent_id,))
        t_priv = store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(private_id,))
        t_cust = store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(custom_id,))
        assert t_none == t_priv == t_cust
        assert t_none.failed_closed is False
        assert t_none.entities == ()
        assert t_none.edges == ()
        assert t_none.paths == ()

        graph_branch = GraphRetrievalBranch(db_pools, store=store)
        b_none = graph_branch.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(nonexistent_id,)
        )
        b_priv = graph_branch.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(private_id,)
        )
        b_cust = graph_branch.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(custom_id,)
        )
        assert b_none == b_priv == b_cust
        assert b_none.failed_closed is False
        assert b_none.candidates == ()

        retriever = store.build_default_retriever()
        r_none = retriever.retrieve(query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(nonexistent_id,))
        r_priv = retriever.retrieve(query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(private_id,))
        r_cust = retriever.retrieve(query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(custom_id,))
        assert r_none.failed_closed is False
        assert r_none.items == r_priv.items == r_cust.items == ()
        assert r_none.reason == r_priv.reason == r_cust.reason
        assert r_none.graph_traversal == r_priv.graph_traversal == r_cust.graph_traversal

        # 2. OpenFGA unavailable (outage): all three MUST fail closed identically (zero existence oracle)!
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
        broken_graph = GraphRetrievalBranch(db_pools, store=broken_store)
        broken_retriever = broken_store.build_default_retriever()

        ot_none = broken_store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(nonexistent_id,))
        ot_priv = broken_store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(private_id,))
        ot_cust = broken_store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(custom_id,))
        assert ot_none == ot_priv == ot_cust
        assert ot_none.failed_closed is True
        assert ot_none.entities == ()
        assert ot_none.edges == ()
        assert ot_none.paths == ()

        ob_none = broken_graph.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(nonexistent_id,)
        )
        ob_priv = broken_graph.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(private_id,)
        )
        ob_cust = broken_graph.retrieve_authorized(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(custom_id,)
        )
        assert ob_none == ob_priv == ob_cust
        assert ob_none.failed_closed is True
        assert ob_none.candidates == ()

        or_none = broken_retriever.retrieve(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(nonexistent_id,)
        )
        or_priv = broken_retriever.retrieve(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(private_id,)
        )
        or_cust = broken_retriever.retrieve(
            query="lookup", auth_ctx=ctx_bob, subject_entity_ids=(custom_id,)
        )
        assert or_none.failed_closed is True
        assert or_priv.failed_closed is True
        assert or_cust.failed_closed is True
        assert or_none.items == or_priv.items == or_cust.items == ()
        assert or_none.reason == or_priv.reason == or_cust.reason
        assert or_none.graph_traversal is None
        assert or_priv.graph_traversal is None
        assert or_cust.graph_traversal is None
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_phase1_orbi_meta_forgery_malformed_and_defensive_stripping(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Finding #2 (MEDIUM): verify _orbi_meta cannot be forged via create_memory_unit, quarantine
    serialization, or tools/memory.py; malformed DB _orbi_meta fails safely; and graph_authz
    defensively strips _orbi_meta from non-PG KnowledgeGraphQueryPort responses.
    """
    from orbi.modules.mod10_memory.models import ClarificationOperation
    from orbi.modules.mod10_memory.resolution import _deserialize_graph_entities, _serialize_graph_entities

    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66meta",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    ctx_alice = MemoryAuthContext(tenant_id, uid_alice, format_ref("user", uid_alice))
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        authz, audit, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66meta",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )
        engine = MemoryResolutionEngine(
            db_pools,
            store=store,
            authz_service=authz,
            audit_service=audit,
        )

        # 1. Forged _orbi_meta via create_memory_unit MUST be overwritten by trusted values and stripped on read.
        m_forged = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Forged metadata test.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:forge_test",
                    entity_type="person",
                    canonical_key="real_canonical",
                    label="Real Label",
                    attributes={
                        "role": "engineer",
                        ORBI_ASSERTION_META_KEY: {
                            "entity_type": "forged_type",
                            "canonical_key": "forged_key",
                        },
                    },
                ),
            ),
        )
        with db_pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT attributes
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (tenant_id, m_forged.memory_unit_id),
            ).fetchone()
            assert row is not None
            assert row["attributes"][ORBI_ASSERTION_META_KEY] == {
                "entity_type": "person",
                "canonical_key": "real_canonical",
            }

        trav = store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=("person:forge_test",))
        assert len(trav.entities) == 1
        assert trav.entities[0].entity_type == "person"
        assert trav.entities[0].canonical_key == "real_canonical"
        assert trav.entities[0].attributes_by_source == ((m_forged.memory_unit_id, {"role": "engineer"}),)

        # 2. Forged _orbi_meta via resolution/quarantine serialization MUST be stripped before proposed_metadata.
        forged_ent = GraphEntityAssertionInput(
            entity_id="person:q1",
            entity_type="person",
            canonical_key="q1",
            label="Q1",
            attributes={
                "note": "keep",
                ORBI_ASSERTION_META_KEY: {"entity_type": "forged", "canonical_key": "forged"},
            },
        )
        serialized = _serialize_graph_entities([forged_ent])
        assert serialized[0]["attributes"] == {"note": "keep"}
        deserialized = _deserialize_graph_entities(
            [
                {
                    "entity_id": "person:q1",
                    "entity_type": "person",
                    "canonical_key": "q1",
                    "label": "Q1",
                    "attributes": {
                        "note": "keep",
                        ORBI_ASSERTION_META_KEY: {"entity_type": "forged", "canonical_key": "forged"},
                    },
                }
            ]
        )
        assert deserialized[0].attributes == {"note": "keep"}

        q_res = engine.quarantine_confirmation_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                content="Sensitive quarantined memory with forged graph attrs.",
                is_sensitive=True,
                graph_entities=(forged_ent,),
            ),
            visibility_scope=VisibilityScope.PRIVATE_USER,
            operation=ClarificationOperation.MEMORY_RESOLUTION,
            reason="TEST_QUARANTINE_STRIP",
        )
        assert q_res.candidate is not None
        q_ge = q_res.candidate.proposed_metadata.get("graph_entities") or []
        assert len(q_ge) == 1
        assert ORBI_ASSERTION_META_KEY not in (q_ge[0].get("attributes") or {})
        assert q_ge[0]["attributes"] == {"note": "keep"}

        # 3. Malformed _orbi_meta values in DB ("bad", [1, 2], {"entity_type": 123}) handled safely & fail closed!
        malformed_payloads: list[tuple[str, Any]] = [
            ("entity:mal_str", "bad"),
            ("entity:mal_list", [1, 2]),
            ("entity:mal_int", {"entity_type": 123, "canonical_key": None}),
        ]
        for eid, bad_meta in malformed_payloads:
            m_pub = store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=uid_alice,
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=True,
                content=f"Shared unit for {eid}",
            )
            m_priv = store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=uid_alice,
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                content=f"Private unit for {eid}",
            )
            from psycopg.types.json import Jsonb

            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                    VALUES (%s, %s, 'secret_malformed_type', 'secret_malformed_key')
                    """,
                    (tenant_id, eid),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entity_assertions
                        (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                    VALUES (%s, %s, %s, %s, 'Safe Label', %s)
                    """,
                    (uuid4(), tenant_id, eid, m_pub.memory_unit_id, Jsonb({"k": "v", ORBI_ASSERTION_META_KEY: bad_meta})),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entity_assertions
                        (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                    VALUES (%s, %s, %s, %s, 'Private Label', '{}'::jsonb)
                    """,
                    (uuid4(), tenant_id, eid, m_priv.memory_unit_id),
                )

            mal_trav = store.traverse_authorized_graph(auth_ctx=ctx_bob, seed_entity_ids=(eid,))
            assert not mal_trav.failed_closed
            assert len(mal_trav.entities) == 1
            ent_proj = mal_trav.entities[0]
            # Malformed _orbi_meta treated as absent -> convergent with private assertion -> fail closed!
            assert ent_proj.entity_type == REDACTED_ENTITY_TYPE
            assert ent_proj.canonical_key == REDACTED_CANONICAL_KEY
            assert ent_proj.attributes_by_source == ((m_pub.memory_unit_id, {"k": "v"}),)
            assert all(ORBI_ASSERTION_META_KEY not in a for _, a in ent_proj.attributes_by_source)

        # 4. Non-PostgreSQL mock KnowledgeGraphQueryPort returning raw _orbi_meta -> graph_authz strips defensively!
        raw_sub = RawGraphSubgraph(
            seed_entity_ids=("person:mock_meta",),
            entities=(
                RawEntityProfileRecord(
                    tenant_id=tenant_id,
                    entity_id="person:mock_meta",
                    entity_type="person",
                    canonical_key="mock_meta",
                    assertions=(
                        RawEntityAssertion(
                            entity_id="person:mock_meta",
                            memory_unit_id=m_forged.memory_unit_id,
                            label="Mock Meta",
                            attributes={
                                "visible": "yes",
                                ORBI_ASSERTION_META_KEY: {"entity_type": "leak", "canonical_key": "leak"},
                            },
                            asserted_entity_type="person",
                            asserted_canonical_key="mock_meta",
                        ),
                    ),
                    total_assertion_count=1,
                    assertions_complete=True,
                ),
            ),
            edges=(),
        )
        mock_trav = authorize_and_reconstruct_graph(
            auth_ctx=ctx_bob,
            subgraph=raw_sub,
            authz_gate=store.authz_gate,
            max_hops=2,
        )
        assert len(mock_trav.entities) == 1
        assert mock_trav.entities[0].attributes_by_source == ((m_forged.memory_unit_id, {"visible": "yes"}),)

        # 5. tools/memory.py ingestion boundary strips _orbi_meta before GraphEntityAssertionInput!
        from orbi.modules.mod08_gateway import ToolExecutionContext
        from orbi.tools.memory import MEMORY_REMEMBER_ID, register_memory_curation_tools

        class _StubRegistry:
            def register_tool(self, *args: Any, **kwargs: Any) -> None:
                return None

        class _StubGateway:
            def __init__(self) -> None:
                self.adapters: dict[str, Any] = {}

            def register_adapter(self, tool_id: str, fn: Any) -> None:
                self.adapters[tool_id] = fn

        captured_candidates: list[MemoryCandidateInput] = []

        def _spy_quarantine(**kwargs: Any) -> Any:
            captured_candidates.append(kwargs["candidate"])
            return q_res

        engine.quarantine_confirmation_candidate = _spy_quarantine  # type: ignore[method-assign]
        stub_gw = _StubGateway()
        register_memory_curation_tools(_StubRegistry(), stub_gw, engine)  # type: ignore[arg-type]
        adapter_fn = stub_gw.adapters[MEMORY_REMEMBER_ID]
        tool_ctx = ToolExecutionContext(
            tenant_id=tenant_id,
            actor_user_id=uid_alice,
            agent_id="agent:test",
            instance_id="inst:test",
            task_id=uuid4(),
            execution_id=uuid4(),
            logical_step_id="step-1",
            tool_id=MEMORY_REMEMBER_ID,
            tool_version="1.1.0",
            target_resource=f"memory_user_{uid_alice.hex}",
            action_idempotency_key=f"m66meta-tool-{uuid4().hex}",
            correlation_id=uuid4(),
        )
        adapter_fn(
            tool_ctx,
            {
                "content": "My medical diagnosis note for boundary strip test.",
                "is_sensitive": True,
                "graph_entities": [
                    {
                        "entity_id": "person:tool_strip",
                        "entity_type": "person",
                        "canonical_key": "tool_strip",
                        "label": "Tool Strip",
                        "attributes": {
                            "safe_key": "safe_val",
                            ORBI_ASSERTION_META_KEY: {
                                "entity_type": "forged_tool",
                                "canonical_key": "forged_tool",
                            },
                        },
                    }
                ],
            },
        )
        assert len(captured_candidates) == 1
        assert captured_candidates[0].graph_entities[0].attributes == {"safe_key": "safe_val"}
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_phase1_meta_predicates_space_containing_canonical_key_parity(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Finding #4 (LOW): verify meta_predicates matches both raw space-containing and underscored canonical_keys."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m66spc",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    ctx_bob = MemoryAuthContext(tenant_id, uid_bob, format_ref("user", uid_bob))

    try:
        _, _, store = _make_authz_and_store(
            db_pools,
            m0_settings,
            prefix="m66spc",
            tuple_writes=[
                TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
            ],
        )
        # Alice privately creates entity first with private table-level canonical_key.
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            content="Private first writer.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="project:p_space",
                    entity_type="project",
                    canonical_key="private_secret_plan",
                    label="Private Secret",
                ),
            ),
        )
        # Alice attaches a SHARED assertion with a space-containing canonical_key and unrelated label.
        m_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            content="Shared plan milestone.",
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="project:p_space",
                    entity_type="project",
                    canonical_key="Apollo Space Plan",
                    label="Milestone Banner",
                ),
            ),
        )

        graph_branch = GraphRetrievalBranch(db_pools, store=store)
        res = graph_branch.retrieve_authorized(
            query="Apollo Space Plan",
            auth_ctx=ctx_bob,
            entity_hints=("Apollo Space Plan",),
        )
        assert not res.failed_closed
        assert [c.memory_unit_id for c in res.candidates] == [m_shared.memory_unit_id]
        assert res.graph_traversal is not None
        assert res.graph_traversal.entities[0].canonical_key == "Apollo Space Plan"
    finally:
        _cleanup_tenant(db_pools, tenant_id)
