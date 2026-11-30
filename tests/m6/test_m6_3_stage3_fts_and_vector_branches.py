"""M6.3 Stage 3 tests: PostgresFtsBranch, PgVectorBranch, shared bitemporal predicates, space isolation, and authz/tombstones."""

from __future__ import annotations

import socket
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchAuthzFilter,
    EmbeddingSpaceIdentity,
    EmbeddingUnavailableError,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    PgVectorBranch,
    PostgresFtsBranch,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    extract_identifier_tokens,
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


class _FailingQueryAdapter:
    def __init__(self) -> None:
        self._base = StubEmbeddingAdapter()

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._base.identity

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return self._base.embed_documents(texts)

    def embed_query(self, text: str) -> list[float]:
        del text
        raise EmbeddingUnavailableError("simulated query embedding outage")


def test_m6_3_stage3_fts_lexical_ranking_exact_identifier_and_vector_cosine(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify PostgresFtsBranch (ts_rank_cd + exact identifier fallback) and PgVectorBranch cosine ranking & graceful degradation."""
    assert extract_identifier_tokens("Find my OCI VM ocid1.instance.oc1.hyd.xyz987 please") == (
        "ocid1.instance.oc1.hyd.xyz987",
    )

    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s3rank", users=[(uid_a, "alice", "OWNER")])
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s3-rank-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s3")
    authz.register_entity_tuples(
        writes=[TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}")],
        actor="test:m6_3_s3",
    )

    stub = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v1")
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub,
    )
    fts_branch = PostgresFtsBranch(db_pools, authz_gate=store.authz_gate)
    vec_branch = PgVectorBranch(db_pools, authz_gate=store.authz_gate, embedding_adapter=stub)
    ctx_a = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_a,
        actor_principal=format_ref("user", uid_a),
    )

    try:
        u_coffee = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            summary="Morning Espresso Setup",
            content="Alice prefers dark roast espresso brewed on her Rocket machine every morning",
        )
        u_oci_target = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            summary="Primary OCI VM",
            content="Production server instance ID is ocid1.instance.oc1.hyd.xyz987 in Hyderabad",
        )
        u_oci_distractor = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            summary="OCI Architecture Notes",
            content="Oracle Cloud Infrastructure VM instance setup guide in Hyderabad region",
        )

        # 1. FTS exact identifier retrieval (MEM-EVAL-02): exact OCID ranks #1 over distractor
        fts_id_res = fts_branch.retrieve_authorized(
            query="Find my OCI instance ID ocid1.instance.oc1.hyd.xyz987",
            auth_ctx=ctx_a,
            top_k=5,
        )
        assert not fts_id_res.failed_closed
        assert len(fts_id_res.candidates) >= 1
        assert fts_id_res.candidates[0].memory_unit_id == u_oci_target.memory_unit_id
        assert fts_id_res.candidates[0].rank == 1
        assert "exact_identifier" in fts_id_res.candidates[0].metadata["match_kind"]

        # 2. FTS natural-language ranking via ts_rank_cd
        fts_coffee = fts_branch.retrieve_authorized(
            query="morning espresso dark roast",
            auth_ctx=ctx_a,
            top_k=5,
        )
        assert [c.memory_unit_id for c in fts_coffee.candidates] == [u_coffee.memory_unit_id]
        assert fts_coffee.candidates[0].raw_score > 0.0
        assert fts_coffee.candidates[0].metadata["backend"] == "postgres_fts"

        # 3. pgvector semantic cosine similarity ranking (calibrated threshold excludes unrelated OCI docs)
        vec_coffee = vec_branch.retrieve_authorized(
            query="dark roast espresso morning machine",
            auth_ctx=ctx_a,
            top_k=3,
        )
        assert not vec_coffee.failed_closed
        assert not vec_coffee.degraded
        assert [c.memory_unit_id for c in vec_coffee.candidates] == [u_coffee.memory_unit_id]
        assert vec_coffee.candidates[0].rank == 1
        assert vec_coffee.candidates[0].metadata["embedding_config_hash"] == stub.identity.config_hash

        # Explicit unfiltered floor (-1.0) still ranks all 3 indexed units in descending cosine order
        vec_coffee_all = vec_branch.retrieve_authorized(
            query="dark roast espresso morning machine",
            auth_ctx=ctx_a,
            top_k=3,
            min_cosine_similarity=-1.0,
        )
        assert len(vec_coffee_all.candidates) == 3
        assert vec_coffee_all.candidates[0].memory_unit_id == u_coffee.memory_unit_id
        assert vec_coffee_all.candidates[0].raw_score > vec_coffee_all.candidates[1].raw_score

        # 4. Graceful degradation when query embedding fails (degraded=True, failed_closed=False)
        degraded_vec = PgVectorBranch(
            db_pools,
            authz_gate=store.authz_gate,
            embedding_adapter=_FailingQueryAdapter(),
        )
        deg_res = degraded_vec.retrieve_authorized(query="espresso", auth_ctx=ctx_a, top_k=5)
        assert deg_res.degraded is True
        assert deg_res.failed_closed is False
        assert deg_res.candidates == ()
        assert "EMBEDDING_UNAVAILABLE" in deg_res.reason
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage3_embedding_space_isolation_and_stale_content_hash_exclusion(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify vectors from different provider/model/config spaces are NEVER compared and stale content_hash rows are excluded."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s3iso", users=[(uid_a, "alice", "OWNER")])
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s3-iso-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s3_iso")
    authz.register_entity_tuples(
        writes=[TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}")],
        actor="test:m6_3_s3_iso",
    )

    stub_v1 = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v1")
    stub_v2 = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v2")
    stub_alt_model = StubEmbeddingAdapter(model="stub-hash-other", config_version="v1")

    store_v1 = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub_v1,
    )
    vec_v1 = PgVectorBranch(db_pools, authz_gate=store_v1.authz_gate, embedding_adapter=stub_v1)
    vec_v2 = PgVectorBranch(db_pools, authz_gate=store_v1.authz_gate, embedding_adapter=stub_v2)
    vec_alt = PgVectorBranch(db_pools, authz_gate=store_v1.authz_gate, embedding_adapter=stub_alt_model)
    ctx_a = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_a,
        actor_principal=format_ref("user", uid_a),
    )

    try:
        u1 = store_v1.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Quantum entanglement research paper summary",
        )

        # Same exact space (stub-hash-v1 / v1) retrieves u1
        res_v1 = vec_v1.retrieve_authorized(query="quantum entanglement paper", auth_ctx=ctx_a, top_k=5)
        assert [c.memory_unit_id for c in res_v1.candidates] == [u1.memory_unit_id]

        # Different config_version (v2) OR different model (stub-hash-other), even at 1024 dims, MUST return ZERO hits!
        res_v2 = vec_v2.retrieve_authorized(query="quantum entanglement paper", auth_ctx=ctx_a, top_k=5)
        assert res_v2.candidates == ()

        res_alt = vec_alt.retrieve_authorized(query="quantum entanglement paper", auth_ctx=ctx_a, top_k=5)
        assert res_alt.candidates == ()

        # Stale content_hash exclusion: if memory_units.content_hash advances without re-embedding,
        # the stale memory_embeddings row MUST NOT match!
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET content_hash = 'mutated-hash-not-reembedded'
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (tenant_id, u1.memory_unit_id),
            )

        res_stale = vec_v1.retrieve_authorized(query="quantum entanglement paper", auth_ctx=ctx_a, top_k=5)
        assert res_stale.candidates == ()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage3_bitemporal_consistency_across_fts_and_pgvector(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify CURRENT, HISTORICAL, RANGE, and combined as_of_recorded_ts semantics match across both FTS and pgvector."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s3bt", users=[(uid_a, "alice", "OWNER")])
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s3-bt-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s3_bt")
    authz.register_entity_tuples(
        writes=[TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}")],
        actor="test:m6_3_s3_bt",
    )

    stub = StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub,
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    fts_branch = PostgresFtsBranch(db_pools, authz_gate=store.authz_gate)
    vec_branch = PgVectorBranch(db_pools, authz_gate=store.authz_gate, embedding_adapter=stub)
    ctx_a = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_a,
        actor_principal=format_ref("user", uid_a),
    )

    try:
        # Scenario A: CREATE -> REFINE -> SUPERSEDE_SUCCESSION (Company A -> Company B)
        t_2022_dec = datetime(2022, 12, 1, tzinfo=timezone.utc)
        t_2023_jun = datetime(2023, 6, 1, tzinfo=timezone.utc)
        t_2024_nov = datetime(2024, 11, 1, tzinfo=timezone.utc)
        t_2024_dec = datetime(2024, 12, 1, tzinfo=timezone.utc)
        t_2025_jan = datetime(2025, 1, 15, tzinfo=timezone.utc)
        t_2026_jan = datetime(2026, 1, 10, tzinfo=timezone.utc)

        r_a1 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice worked as Engineer at AlphaCorp",
                subject_entity_ids=("entity:alice:employer",),
                valid_from=t_2022_dec,
            ),
        )
        assert r_a1.memory_unit is not None
        u_a1 = r_a1.memory_unit

        r_a2 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice worked as Staff Infrastructure Engineer at AlphaCorp",
                subject_entity_ids=("entity:alice:employer",),
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=u_a1.memory_unit_id,
            ),
        )
        assert r_a2.memory_unit is not None
        u_a2 = r_a2.memory_unit

        r_b = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice joined BetaSystems as Principal Architect",
                subject_entity_ids=("entity:alice:employer",),
                valid_from=t_2024_dec,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=u_a2.memory_unit_id,
            ),
        )
        assert r_b.memory_unit is not None
        u_b = r_b.memory_unit

        # 1. CURRENT (2026): BOTH FTS and pgvector return ONLY u_b (BetaSystems)
        cur_c = TemporalConstraint(mode=TemporalQueryMode.CURRENT)
        fts_cur = fts_branch.retrieve_authorized(
            query="AlphaCorp OR BetaSystems",
            auth_ctx=ctx_a,
            temporal_constraint=cur_c,
            now_utc=t_2026_jan,
        )
        vec_cur = vec_branch.retrieve_authorized(
            query="AlphaCorp BetaSystems employer",
            auth_ctx=ctx_a,
            temporal_constraint=cur_c,
            now_utc=t_2026_jan,
        )
        assert [c.memory_unit_id for c in vec_cur.candidates] == [u_b.memory_unit_id]
        assert [c.memory_unit_id for c in fts_cur.candidates] == [u_b.memory_unit_id]

        # 2. HISTORICAL (June 2023): BOTH FTS and pgvector return ONLY u_a2 (refined AlphaCorp),
        #    NOT u_a1 (retired REFINE draft) and NOT u_b (newer BetaSystems successor)!
        hist_c = TemporalConstraint(mode=TemporalQueryMode.HISTORICAL, target_ts=t_2023_jun)
        fts_hist = fts_branch.retrieve_authorized(
            query="AlphaCorp Staff Infrastructure Engineer",
            auth_ctx=ctx_a,
            temporal_constraint=hist_c,
        )
        vec_hist = vec_branch.retrieve_authorized(
            query="AlphaCorp Staff Infrastructure Engineer",
            auth_ctx=ctx_a,
            temporal_constraint=hist_c,
        )
        assert [c.memory_unit_id for c in fts_hist.candidates] == [u_a2.memory_unit_id]
        assert [c.memory_unit_id for c in vec_hist.candidates] == [u_a2.memory_unit_id]

        # 3. RANGE ([Nov 2024, Jan 15 2025)): BOTH FTS and pgvector return BOTH u_a2 and u_b!
        range_c = TemporalConstraint(
            mode=TemporalQueryMode.RANGE,
            range_start=t_2024_nov,
            range_end=t_2025_jan,
        )
        fts_range = fts_branch.retrieve_authorized(
            query="Alice AlphaCorp OR BetaSystems",
            auth_ctx=ctx_a,
            temporal_constraint=range_c,
        )
        vec_range = vec_branch.retrieve_authorized(
            query="Alice employer AlphaCorp BetaSystems",
            auth_ctx=ctx_a,
            temporal_constraint=range_c,
        )
        assert {c.memory_unit_id for c in fts_range.candidates} == {u_a2.memory_unit_id, u_b.memory_unit_id}
        assert {c.memory_unit_id for c in vec_range.candidates} == {u_a2.memory_unit_id, u_b.memory_unit_id}

        # Scenario B: Combined Valid-Time + System-Time (Worked Case B / MEM-EVAL-07)
        #   M_v1 recorded in Jan 2025 (erroneous "January 2023" start);
        #   SUPERSEDE_CORRECTION in Mar 2025 -> M_v2 ("December 2022" start).
        r_v1 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice joined GammaLabs in January 2023",
                subject_entity_ids=("entity:alice:gamma",),
                valid_from=datetime(2023, 1, 1, tzinfo=timezone.utc),
                valid_to=datetime(2024, 12, 1, tzinfo=timezone.utc),
            ),
        )
        assert r_v1.memory_unit is not None
        u_v1 = r_v1.memory_unit

        # Capture timestamp strictly between u_v1.recorded_from and u_v2.recorded_from
        t_between_beliefs = u_v1.recorded_from + timedelta(milliseconds=1)

        r_v2 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice joined GammaLabs in December 2022",
                subject_entity_ids=("entity:alice:gamma",),
                valid_from=datetime(2022, 12, 1, tzinfo=timezone.utc),
                valid_to=datetime(2024, 12, 1, tzinfo=timezone.utc),
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_memory_unit_id=u_v1.memory_unit_id,
            ),
        )
        assert r_v2.memory_unit is not None
        u_v2 = r_v2.memory_unit
        # Ensure clean separation of recorded_from/recorded_to in case clock resolution was coarse
        u_v1_reloaded = store.get_memory_unit(u_v1.memory_unit_id)
        assert u_v1_reloaded is not None and u_v1_reloaded.recorded_to is not None
        t_between_beliefs = u_v1.recorded_from + (u_v1_reloaded.recorded_to - u_v1.recorded_from) / 2

        # With as_of_recorded_ts=None (current belief), HISTORICAL returns ONLY corrected u_v2 (NOT u_v1!)
        c_now_belief = TemporalConstraint(mode=TemporalQueryMode.HISTORICAL, target_ts=t_2023_jun)
        assert [
            c.memory_unit_id
            for c in fts_branch.retrieve_authorized(
                query="GammaLabs", auth_ctx=ctx_a, temporal_constraint=c_now_belief
            ).candidates
        ] == [u_v2.memory_unit_id]
        assert [
            c.memory_unit_id
            for c in vec_branch.retrieve_authorized(
                query="GammaLabs",
                auth_ctx=ctx_a,
                temporal_constraint=c_now_belief,
                subject_entity_ids=("entity:alice:gamma",),
            ).candidates
        ] == [u_v2.memory_unit_id]

        # With as_of_recorded_ts=t_between_beliefs, BOTH FTS and pgvector reconstruct prior belief u_v1!
        c_past_belief = TemporalConstraint(
            mode=TemporalQueryMode.HISTORICAL,
            target_ts=t_2023_jun,
            as_of_recorded_ts=t_between_beliefs,
        )
        assert [
            c.memory_unit_id
            for c in fts_branch.retrieve_authorized(
                query="GammaLabs", auth_ctx=ctx_a, temporal_constraint=c_past_belief
            ).candidates
        ] == [u_v1.memory_unit_id]
        assert [
            c.memory_unit_id
            for c in vec_branch.retrieve_authorized(
                query="GammaLabs",
                auth_ctx=ctx_a,
                temporal_constraint=c_past_belief,
                subject_entity_ids=("entity:alice:gamma",),
            ).candidates
        ] == [u_v1.memory_unit_id]
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage3_private_shared_isolation_tombstone_and_openfga_fail_closed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify private/shared isolation, stale-embedding tombstone suppression, quarantine zero visibility, and OpenFGA fail-closed."""
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m63s3sec",
        users=[(uid_a, "alice", "OWNER"), (uid_b, "bob", "MEMBER")],
    )
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s3-sec-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s3_sec")
    authz.register_entity_tuples(
        writes=[
            TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}"),
            TupleKey(user=f"user:{uid_b}", relation="member", object=f"tenant:{tenant_id}"),
        ],
        actor="test:m6_3_s3_sec",
    )

    stub = StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub,
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    fts_branch = PostgresFtsBranch(db_pools, authz_gate=store.authz_gate)
    vec_branch = PgVectorBranch(db_pools, authz_gate=store.authz_gate, embedding_adapter=stub)

    ctx_a = MemoryAuthContext(
        tenant_id=tenant_id, actor_user_id=uid_a, actor_principal=format_ref("user", uid_a)
    )
    ctx_b = MemoryAuthContext(
        tenant_id=tenant_id, actor_user_id=uid_b, actor_principal=format_ref("user", uid_b)
    )

    try:
        u_private = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice private wifi router admin password is secret_alpha_99",
            is_sensitive=True,
        )
        u_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Household guest wifi network password is welcome_guest_22",
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
        )

        # Quarantined candidate MUST NEVER appear in FTS or pgvector
        q_res = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Quarantined wifi password rumor untrusted_xyz",
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.3,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION

        # 1. Bob sees ONLY shared wifi memory in BOTH FTS and pgvector (ZERO private leak!)
        bob_fts = fts_branch.retrieve_authorized(query="wifi password", auth_ctx=ctx_b, top_k=10)
        bob_vec = vec_branch.retrieve_authorized(query="wifi password", auth_ctx=ctx_b, top_k=10)
        assert [c.memory_unit_id for c in bob_fts.candidates] == [u_shared.memory_unit_id]
        assert [c.memory_unit_id for c in bob_vec.candidates] == [u_shared.memory_unit_id]

        # Alice sees both private & shared, never quarantined
        alice_fts = fts_branch.retrieve_authorized(query="wifi password", auth_ctx=ctx_a, top_k=10)
        alice_vec = vec_branch.retrieve_authorized(query="wifi password", auth_ctx=ctx_a, top_k=10)
        assert {c.memory_unit_id for c in alice_fts.candidates} == {
            u_private.memory_unit_id,
            u_shared.memory_unit_id,
        }
        assert {c.memory_unit_id for c in alice_vec.candidates} == {
            u_private.memory_unit_id,
            u_shared.memory_unit_id,
        }

        # 2. Tombstone rejection EVEN WHILE stale memory_embeddings row still exists (REQUESTED state)!
        store.create_deletion_request(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[u_private.memory_unit_id],
        )
        # Confirm stale embedding row is STILL present in PG right now
        assert (
            store.get_memory_embedding(
                tenant_id=tenant_id,
                memory_unit_id=u_private.memory_unit_id,
                identity=stub.identity,
            )
            is not None
        )
        # BOTH FTS and pgvector (CURRENT and HISTORICAL) MUST block u_private immediately!
        for mode in (TemporalQueryMode.CURRENT, TemporalQueryMode.HISTORICAL):
            tc = TemporalConstraint(mode=mode)
            fts_after = fts_branch.retrieve_authorized(
                query="wifi password secret_alpha_99",
                auth_ctx=ctx_a,
                temporal_constraint=tc,
            )
            vec_after = vec_branch.retrieve_authorized(
                query="wifi password secret_alpha_99",
                auth_ctx=ctx_a,
                temporal_constraint=tc,
            )
            assert u_private.memory_unit_id not in {c.memory_unit_id for c in fts_after.candidates}
            assert u_private.memory_unit_id not in {c.memory_unit_id for c in vec_after.candidates}

        # 3. OpenFGA outage -> BOTH FTS and pgvector fail closed with ZERO results!
        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            db_pools,
            broken_client,
            store_name=authz._store_name,
            audit_service=audit,
        )
        broken_gate = BranchAuthzFilter(db_pools, authz_service=broken_authz)
        broken_fts = PostgresFtsBranch(db_pools, authz_gate=broken_gate)
        broken_vec = PgVectorBranch(db_pools, authz_gate=broken_gate, embedding_adapter=stub)

        res_fts_down = broken_fts.retrieve_authorized(query="wifi", auth_ctx=ctx_b, top_k=10)
        res_vec_down = broken_vec.retrieve_authorized(query="wifi", auth_ctx=ctx_b, top_k=10)
        assert res_fts_down.failed_closed is True and res_fts_down.candidates == ()
        assert res_vec_down.failed_closed is True and res_vec_down.candidates == ()
        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)
