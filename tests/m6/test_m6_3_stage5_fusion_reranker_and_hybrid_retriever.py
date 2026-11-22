"""M6.3 Stage 5 tests: ReciprocalRankFusion, NoOpReranker/RerankerPort, and HybridMemoryRetriever."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchCandidate,
    BranchResult,
    CandidateFusionPort,
    DeletionState,
    DeterministicQueryUnderstanding,
    EmbeddingSpaceIdentity,
    EmbeddingSyncState,
    EmbeddingUnavailableError,
    FusedMemoryCandidate,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    HybridMemoryRetriever,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    MemoryUnit,
    NoOpReranker,
    ReciprocalRankFusion,
    RerankerPort,
    ResolutionOrigin,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    SyncState,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    safe_rerank,
)
from orbi.modules.mod15_audit import AuditService


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _make_unit(
    *,
    tenant_id: UUID,
    owner_user_id: UUID,
    memory_unit_id: UUID | None = None,
    content: str = "sample content",
    summary: str = "sample summary",
    content_hash: str = "hash-1",
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER,
    deletion_state: DeletionState = DeletionState.ACTIVE,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    source_provenance: str | None = "user:direct",
    corroborating_provenance: tuple[str, ...] = ("chat:turn-1",),
    valid_from: datetime | None = None,
    valid_to: datetime | None = None,
    recorded_from: datetime | None = None,
    recorded_to: datetime | None = None,
    updated_at: datetime | None = None,
) -> MemoryUnit:
    now = updated_at or datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    return MemoryUnit(
        memory_unit_id=memory_unit_id or uuid4(),
        tenant_id=tenant_id,
        created_by_user_id=owner_user_id,
        owner_principal=format_ref("user", owner_user_id),
        subject_entity_ids=("person:alice",),
        visibility_scope=visibility_scope,
        sharing_basis="USER_CONFIRMED_SHARE" if visibility_scope == VisibilityScope.SHARED_TENANT else None,
        is_sensitive=False,
        content=content,
        summary=summary,
        content_hash=content_hash,
        source_provenance=source_provenance,
        corroborating_provenance=corroborating_provenance,
        confirmation_count=1,
        last_confirmed_at=None,
        trust_tier=trust_tier,
        confidence=0.95,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=valid_from or datetime(2025, 1, 1, tzinfo=timezone.utc),
        valid_to=valid_to,
        recorded_from=recorded_from or datetime(2025, 1, 2, tzinfo=timezone.utc),
        recorded_to=recorded_to,
        superseded_by=None,
        deletion_state=deletion_state,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=now,
        updated_at=now,
        embedding_sync_state=EmbeddingSyncState.INDEXED,
    )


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


def test_m6_3_stage5_rrf_math_k60_weighting_tiebreaking_dedup_and_provenance() -> None:
    """Verify RRF k=60 formula, branch weights, deterministic tie-breaking, memory_unit_id-only dedup, and provenance preservation."""
    tenant_id = uuid4()
    alice = uuid4()

    rrf = ReciprocalRankFusion()
    assert isinstance(rrf, CandidateFusionPort)
    assert rrf.k == 60

    with pytest.raises(ValueError, match="k"):
        ReciprocalRankFusion(k=0)
    with pytest.raises(ValueError, match="positive"):
        ReciprocalRankFusion(branch_weights={"fts": 0.0})
    with pytest.raises(ValueError, match="positive"):
        ReciprocalRankFusion(branch_weights={"fts": float("nan")})

    # Units for exact RRF math + provenance check.
    t_valid_from = datetime(2023, 5, 1, tzinfo=timezone.utc)
    t_valid_to = datetime(2024, 12, 1, tzinfo=timezone.utc)
    t_rec_from = datetime(2023, 5, 2, tzinfo=timezone.utc)
    u_both = _make_unit(
        tenant_id=tenant_id,
        owner_user_id=alice,
        content="Ramesh fixed the kitchen sink",
        source_provenance="telegram:msg-42",
        corroborating_provenance=("telegram:msg-99", "tool:memory.remember"),
        trust_tier=TrustTier.SYSTEM_VERIFIED,
        visibility_scope=VisibilityScope.SHARED_TENANT,
        valid_from=t_valid_from,
        valid_to=t_valid_to,
        recorded_from=t_rec_from,
    )
    u_fts_only = _make_unit(tenant_id=tenant_id, owner_user_id=alice, content="Kitchen faucet receipt")
    u_vec_only = _make_unit(tenant_id=tenant_id, owner_user_id=alice, content="Home repair notes")
    u_tombstoned = _make_unit(
        tenant_id=tenant_id,
        owner_user_id=alice,
        content="Deleted secret",
        deletion_state=DeletionState.PENDING_PROPAGATION,
    )

    fts_res = BranchResult(
        branch_name="fts",
        candidates=(
            BranchCandidate(u_fts_only.memory_unit_id, "fts", 1, 0.9, u_fts_only, {"match_kind": "postgres_fts"}),
            BranchCandidate(u_both.memory_unit_id, "fts", 2, 0.7, u_both, {"match_kind": "postgres_fts"}),
            # Duplicate inside same branch at worse rank MUST NOT double-count u_both.
            BranchCandidate(u_both.memory_unit_id, "fts", 5, 0.2, u_both, {"match_kind": "duplicate"}),
            # Tombstoned unit MUST NEVER enter fusion.
            BranchCandidate(u_tombstoned.memory_unit_id, "fts", 1, 9.9, u_tombstoned),
        ),
    )
    vec_res = BranchResult(
        branch_name="vector",
        candidates=(
            BranchCandidate(u_both.memory_unit_id, "vector", 1, 0.93, u_both, {"backend": "pgvector"}),
            BranchCandidate(u_vec_only.memory_unit_id, "vector", 2, 0.81, u_vec_only, {"backend": "pgvector"}),
        ),
    )

    fused = rrf.fuse([fts_res, vec_res])
    assert [c.memory_unit_id for c in fused] == [
        u_both.memory_unit_id,
        u_fts_only.memory_unit_id,
        u_vec_only.memory_unit_id,
    ]
    assert u_tombstoned.memory_unit_id not in {c.memory_unit_id for c in fused}

    # Exact RRF k=60 scores.
    assert fused[0].fused_score == pytest.approx((1.0 / 62.0) + (1.0 / 61.0))
    assert fused[0].fused_rank == 1
    assert fused[0].contributing_branches == ("fts", "vector")
    assert fused[0].branch_ranks == {"fts": 2, "vector": 1}
    assert fused[0].branch_raw_scores == {"fts": pytest.approx(0.7), "vector": pytest.approx(0.93)}
    assert fused[0].branch_metadata["fts"]["match_kind"] == "postgres_fts"
    assert fused[0].branch_metadata["vector"]["backend"] == "pgvector"
    # Provenance, trust tier, visibility, and bitemporal metadata intact.
    assert fused[0].source_provenance == "telegram:msg-42"
    assert fused[0].corroborating_provenance == ("telegram:msg-99", "tool:memory.remember")
    assert fused[0].trust_tier == TrustTier.SYSTEM_VERIFIED
    assert fused[0].visibility_scope == VisibilityScope.SHARED_TENANT
    assert fused[0].valid_from == t_valid_from
    assert fused[0].valid_to == t_valid_to
    assert fused[0].recorded_from == t_rec_from
    assert fused[0].recorded_to is None

    assert fused[1].fused_score == pytest.approx(1.0 / 61.0)
    assert fused[2].fused_score == pytest.approx(1.0 / 62.0)

    # Branch weighting changes ranking deterministically when FTS has weight 3.0 vs Vector 1.0.
    weighted_rrf = ReciprocalRankFusion(k=60, branch_weights={"fts": 3.0, "vector": 1.0})
    weighted = weighted_rrf.fuse([fts_res, vec_res])
    # u_both = 3/62 + 1/61 = 0.06478...; u_fts_only = 3/61 = 0.04918... -> u_both still #1,
    # now compare single-branch rank-1 FTS (3/61) vs single-branch rank-1 Vector (1/61):
    assert weighted[1].memory_unit_id == u_fts_only.memory_unit_id
    assert weighted[1].fused_score == pytest.approx(3.0 / 61.0)
    assert weighted[2].fused_score == pytest.approx(1.0 / 62.0)

    # Identical content & identical content_hash in PRIVATE_USER vs SHARED_TENANT MUST remain separate!
    u_priv_dup = _make_unit(
        tenant_id=tenant_id,
        owner_user_id=alice,
        content="Emergency backup key is stored in the kitchen safe",
        summary="Backup key",
        content_hash="same-sha256-hash",
        visibility_scope=VisibilityScope.PRIVATE_USER,
    )
    u_shared_dup = _make_unit(
        tenant_id=tenant_id,
        owner_user_id=alice,
        content="Emergency backup key is stored in the kitchen safe",
        summary="Backup key",
        content_hash="same-sha256-hash",
        visibility_scope=VisibilityScope.SHARED_TENANT,
    )
    dup_fused = rrf.fuse(
        [
            BranchResult(
                branch_name="fts",
                candidates=(
                    BranchCandidate(u_priv_dup.memory_unit_id, "fts", 1, 1.0, u_priv_dup),
                    BranchCandidate(u_shared_dup.memory_unit_id, "fts", 2, 0.9, u_shared_dup),
                ),
            )
        ]
    )
    assert len(dup_fused) == 2
    assert {c.memory_unit_id for c in dup_fused} == {
        u_priv_dup.memory_unit_id,
        u_shared_dup.memory_unit_id,
    }
    assert {c.visibility_scope for c in dup_fused} == {
        VisibilityScope.PRIVATE_USER,
        VisibilityScope.SHARED_TENANT,
    }

    # Deterministic tie-breaking: identical RRF score, identical branch count & rank -> newer updated_at wins, then UUID asc.
    id_low = UUID("00000000-0000-0000-0000-000000000001")
    id_high = UUID("00000000-0000-0000-0000-000000000002")
    t_old = datetime(2025, 1, 1, tzinfo=timezone.utc)
    t_new = datetime(2026, 1, 1, tzinfo=timezone.utc)

    u_old = _make_unit(tenant_id=tenant_id, owner_user_id=alice, memory_unit_id=id_low, updated_at=t_old)
    u_new = _make_unit(tenant_id=tenant_id, owner_user_id=alice, memory_unit_id=id_high, updated_at=t_new)
    tie_ts = rrf.fuse(
        [
            BranchResult("fts", (BranchCandidate(u_old.memory_unit_id, "fts", 1, 0.5, u_old),)),
            BranchResult("vector", (BranchCandidate(u_new.memory_unit_id, "vector", 1, 0.5, u_new),)),
        ]
    )
    assert [c.memory_unit_id for c in tie_ts] == [id_high, id_low]

    # Exact same updated_at too -> lexical UUID ascending wins deterministically regardless of branch order.
    u_same_a = _make_unit(tenant_id=tenant_id, owner_user_id=alice, memory_unit_id=id_low, updated_at=t_new)
    u_same_b = _make_unit(tenant_id=tenant_id, owner_user_id=alice, memory_unit_id=id_high, updated_at=t_new)
    tie_uuid_1 = rrf.fuse(
        [
            BranchResult("fts", (BranchCandidate(u_same_b.memory_unit_id, "fts", 1, 0.5, u_same_b),)),
            BranchResult("vector", (BranchCandidate(u_same_a.memory_unit_id, "vector", 1, 0.5, u_same_a),)),
        ]
    )
    tie_uuid_2 = rrf.fuse(
        [
            BranchResult("vector", (BranchCandidate(u_same_a.memory_unit_id, "vector", 1, 0.5, u_same_a),)),
            BranchResult("fts", (BranchCandidate(u_same_b.memory_unit_id, "fts", 1, 0.5, u_same_b),)),
        ]
    )
    assert [c.memory_unit_id for c in tie_uuid_1] == [id_low, id_high]
    assert [c.memory_unit_id for c in tie_uuid_2] == [id_low, id_high]

    # Failed-closed BranchResult MUST NOT be fused.
    with pytest.raises(MemoryAuthorizationUnavailableError):
        rrf.fuse([BranchResult("fts", (), failed_closed=True, reason="OPENFGA_UNAVAILABLE")])


def test_m6_3_stage5_noop_reranker_limits_replaceable_interface_and_fallback() -> None:
    """Verify NoOpReranker limits, replaceable custom RerankerPort, error/timeout fallback, and unauthorized-ID rejection."""
    tenant_id = uuid4()
    alice = uuid4()
    units = [_make_unit(tenant_id=tenant_id, owner_user_id=alice, content=f"doc-{i}") for i in range(5)]
    rrf = ReciprocalRankFusion(k=60)
    fused = rrf.fuse(
        [
            BranchResult(
                branch_name="fts",
                candidates=tuple(
                    BranchCandidate(u.memory_unit_id, "fts", i + 1, 1.0 - i * 0.1, u)
                    for i, u in enumerate(units)
                ),
            )
        ]
    )

    # 1. NoOpReranker preserves exact RRF order and applies default_limit / per-call limit / max_limit.
    noop = NoOpReranker(default_limit=4, max_limit=3)
    assert isinstance(noop, RerankerPort)
    out_default = noop.rerank(query="doc", candidates=fused)
    assert len(out_default) == 3
    assert [c.memory_unit_id for c in out_default] == [u.memory_unit_id for u in units[:3]]
    assert all(c.reranker_name == "noop" for c in out_default)

    out_smaller = noop.rerank(query="doc", candidates=fused, limit=2)
    assert [c.memory_unit_id for c in out_smaller] == [u.memory_unit_id for u in units[:2]]

    # 2. Replaceable custom reranker reverses order cleanly via RerankerPort.
    class _ReverseReranker:
        @property
        def name(self) -> str:
            return "reverse-test"

        def rerank(
            self,
            *,
            query: str,
            candidates: Sequence[FusedMemoryCandidate],
            limit: int | None = None,
        ) -> tuple[FusedMemoryCandidate, ...]:
            del query
            rev = list(reversed(candidates))[: (limit or len(candidates))]
            return tuple(replace(c, reranker_name=self.name, reranker_score=0.99 - i * 0.1) for i, c in enumerate(rev))

    reordered, fb_ok = safe_rerank(_ReverseReranker(), query="doc", candidates=fused, limit=3)
    assert fb_ok is False
    assert [c.memory_unit_id for c in reordered] == [u.memory_unit_id for u in reversed(units)][:3]
    assert all(c.reranker_name == "reverse-test" for c in reordered)

    # 3. Error fallback restores RRF ordering safely.
    class _CrashingReranker:
        name = "crash-reranker"

        def rerank(self, *, query: str, candidates: Sequence[FusedMemoryCandidate], limit: int | None = None):
            raise RuntimeError("reranker API 503")

    fb_err_items, fb_err = safe_rerank(_CrashingReranker(), query="doc", candidates=fused, limit=3)
    assert fb_err is True
    assert [c.memory_unit_id for c in fb_err_items] == [u.memory_unit_id for u in units[:3]]
    assert all(c.reranker_name == "noop_fallback" for c in fb_err_items)

    # 4. Timeout fallback restores RRF ordering safely.
    class _SlowReranker:
        name = "slow-reranker"

        def rerank(self, *, query: str, candidates: Sequence[FusedMemoryCandidate], limit: int | None = None):
            time.sleep(0.3)
            return tuple(candidates[: (limit or len(candidates))])

    fb_to_items, fb_to = safe_rerank(
        _SlowReranker(),
        query="doc",
        candidates=fused,
        limit=2,
        timeout_seconds=0.05,
    )
    assert fb_to is True
    assert [c.memory_unit_id for c in fb_to_items] == [u.memory_unit_id for u in units[:2]]

    # 5. Unauthorized candidate injection by a rogue reranker MUST be rejected with fallback.
    rogue_unit = _make_unit(tenant_id=tenant_id, owner_user_id=uuid4(), content="foreign secret")
    rogue_cand = replace(fused[0], memory_unit_id=rogue_unit.memory_unit_id, unit=rogue_unit)

    class _InjectingReranker:
        name = "rogue-reranker"

        def rerank(self, *, query: str, candidates: Sequence[FusedMemoryCandidate], limit: int | None = None):
            del query, candidates, limit
            return (rogue_cand,)

    fb_inj_items, fb_inj = safe_rerank(_InjectingReranker(), query="doc", candidates=fused, limit=2)
    assert fb_inj is True
    assert rogue_unit.memory_unit_id not in {c.memory_unit_id for c in fb_inj_items}
    assert [c.memory_unit_id for c in fb_inj_items] == [u.memory_unit_id for u in units[:2]]


def test_m6_3_stage5_hybrid_retriever_selective_activation_concurrency_degradation_and_authz_fail_closed() -> None:
    """Verify selective branch activation, bounded concurrency, provider degradation, authz fail-closed, and pre-fusion sanitization."""
    tenant_id = uuid4()
    alice = uuid4()
    bob = uuid4()
    ctx_alice = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=alice,
        actor_principal=format_ref("user", alice),
    )

    u1 = _make_unit(tenant_id=tenant_id, owner_user_id=alice, content="Spotify playlists")
    u2 = _make_unit(tenant_id=tenant_id, owner_user_id=alice, content="Priya recommended Ramesh")
    u_foreign_tenant = _make_unit(tenant_id=uuid4(), owner_user_id=alice, content="Other tenant")
    u_bobs_private = _make_unit(
        tenant_id=tenant_id,
        owner_user_id=bob,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        content="Bob private diary",
    )

    call_counts: dict[str, int] = {"fts": 0, "vector": 0, "graph": 0, "temporal": 0}
    barrier = threading.Barrier(2, timeout=2.0)

    class _StubBranch:
        def __init__(
            self,
            name: str,
            *,
            result: BranchResult | None = None,
            exc: Exception | None = None,
            use_barrier: bool = False,
        ) -> None:
            self.name = name
            self._result = result
            self._exc = exc
            self._use_barrier = use_barrier

        def retrieve_authorized(self, **kwargs):
            del kwargs
            call_counts[self.name] += 1
            if self._use_barrier:
                barrier.wait()
            if self._exc is not None:
                raise self._exc
            assert self._result is not None
            return self._result

    # 1. Selective activation (non-temporal query skips graph & temporal) + true concurrent execution of FTS & Vector.
    retriever_conc = HybridMemoryRetriever(
        fts_branch=_StubBranch(
            "fts",
            result=BranchResult(
                "fts",
                (
                    BranchCandidate(u1.memory_unit_id, "fts", 1, 0.9, u1),
                    # Misbehaving branch injects foreign-tenant and another user's private unit -> MUST be stripped!
                    BranchCandidate(u_foreign_tenant.memory_unit_id, "fts", 2, 0.8, u_foreign_tenant),
                    BranchCandidate(u_bobs_private.memory_unit_id, "fts", 3, 0.7, u_bobs_private),
                ),
                policy_version=7,
            ),
            use_barrier=True,
        ),
        vector_branch=_StubBranch(
            "vector",
            result=BranchResult(
                "vector",
                (BranchCandidate(u1.memory_unit_id, "vector", 1, 0.88, u1),),
                policy_version=7,
            ),
            use_barrier=True,
        ),
        graph_branch=_StubBranch("graph", result=BranchResult("graph", ())),
        temporal_branch=_StubBranch("temporal", result=BranchResult("temporal", ())),
        max_concurrency=4,
    )

    res_spotify = retriever_conc.retrieve(
        query="What is my Spotify playlist naming convention?",
        auth_ctx=ctx_alice,
    )
    assert not res_spotify.failed_closed
    assert not res_spotify.degraded
    assert res_spotify.activated_branches == ("fts", "vector")
    assert call_counts == {"fts": 1, "vector": 1, "graph": 0, "temporal": 0}
    assert [c.memory_unit_id for c in res_spotify.items] == [u1.memory_unit_id]
    assert res_spotify.items[0].contributing_branches == ("fts", "vector")
    assert res_spotify.policy_version == 7

    # 2. Provider degradation (vector returns degraded=True or raises non-authz error) preserves FTS + Graph results.
    retriever_degraded = HybridMemoryRetriever(
        fts_branch=_StubBranch(
            "fts",
            result=BranchResult("fts", (BranchCandidate(u2.memory_unit_id, "fts", 1, 0.9, u2),)),
        ),
        vector_branch=_StubBranch(
            "vector",
            result=BranchResult("vector", (), degraded=True, reason="EMBEDDING_UNAVAILABLE"),
        ),
        graph_branch=_StubBranch(
            "graph",
            exc=RuntimeError("transient graph query timeout"),
        ),
    )
    res_deg = retriever_degraded.retrieve(
        query="Which contractor fixed the kitchen plumbing we discussed with Priya?",
        auth_ctx=ctx_alice,
    )
    assert res_deg.failed_closed is False
    assert res_deg.degraded is True
    assert set(res_deg.degraded_branches) == {"vector", "graph"}
    assert [c.memory_unit_id for c in res_deg.items] == [u2.memory_unit_id]

    # 3. Authorization failure (BranchResult.failed_closed=True) MUST fail closed entire retrieval — NOT degrade!
    retriever_fc_result = HybridMemoryRetriever(
        fts_branch=_StubBranch(
            "fts",
            result=BranchResult("fts", (BranchCandidate(u1.memory_unit_id, "fts", 1, 0.9, u1),)),
        ),
        vector_branch=_StubBranch(
            "vector",
            result=BranchResult("vector", (), failed_closed=True, reason="OPENFGA_UNAVAILABLE"),
        ),
    )
    res_fc1 = retriever_fc_result.retrieve(query="Spotify playlists", auth_ctx=ctx_alice)
    assert res_fc1.failed_closed is True
    assert res_fc1.degraded is False
    assert res_fc1.items == ()
    assert res_fc1.graph_traversal is None

    # 4. Authorization exception raised by any branch MUST also fail closed entire retrieval.
    for authz_exc in (
        MemoryAuthorizationUnavailableError("OpenFGA timeout"),
        MemoryAuthorizationError("access revoked"),
    ):
        retriever_fc_exc = HybridMemoryRetriever(
            fts_branch=_StubBranch(
                "fts",
                result=BranchResult("fts", (BranchCandidate(u1.memory_unit_id, "fts", 1, 0.9, u1),)),
            ),
            vector_branch=_StubBranch("vector", exc=authz_exc),
        )
        res_fc2 = retriever_fc_exc.retrieve(query="Spotify playlists", auth_ctx=ctx_alice)
        assert res_fc2.failed_closed is True
        assert res_fc2.degraded is False
        assert res_fc2.items == ()


def test_m6_3_stage5_end_to_end_four_branch_hybrid_retrieval_privacy_tombstones_and_outage(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """End-to-end 4-branch HybridMemoryRetriever test against live PostgreSQL, pgvector, and OpenFGA."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m63s5e2e",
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
        store_name=f"orbi-m63s5-e2e-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s5")
    authz.register_entity_tuples(
        writes=[
            TupleKey(user=f"user:{uid_alice}", relation="admin", object=f"tenant:{tenant_id}"),
            TupleKey(user=f"user:{uid_bob}", relation="member", object=f"tenant:{tenant_id}"),
        ],
        actor="test:m6_3_s5",
    )

    stub_embed = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v1")
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub_embed,
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    retriever = HybridMemoryRetriever.from_store(
        db_pools,
        store=store,
        embedding_adapter=stub_embed,
        final_limit=10,
    )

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
        # 1. 2-hop graph + temporal + FTS + vector memories for 2023 kitchen plumbing repair.
        t_2023_may = datetime(2023, 5, 1, tzinfo=timezone.utc)
        m_priya_rec = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Priya plumber recommendation",
            content="In 2023 Priya recommended Ramesh as our neighborhood kitchen plumbing contractor.",
            valid_from=t_2023_may,
            graph_entities=(
                GraphEntityAssertionInput("person:priya", "person", "priya", "Priya"),
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", "Ramesh"),
            ),
            graph_edges=(GraphEdgeInput("person:priya", "recommended", "person:ramesh"),),
        )
        m_ramesh_fix = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Kitchen sink repair 2023",
            content="Ramesh fixed the leaking kitchen plumbing sink pipe in May 2023.",
            valid_from=t_2023_may,
            graph_entities=(
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", "Ramesh"),
                GraphEntityAssertionInput("item:kitchen_sink", "item", "kitchen_sink", "Kitchen Sink"),
            ),
            graph_edges=(GraphEdgeInput("person:ramesh", "fixed", "item:kitchen_sink"),),
        )

        # 2. Identical content in PRIVATE_USER and SHARED_TENANT scopes (MUST remain separate by memory_unit_id!).
        same_text = "Emergency backup keycode alpha-7788 is stored inside the kitchen safe."
        m_same_private = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Emergency backup keycode",
            content=same_text,
        )
        m_same_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Emergency backup keycode",
            content=same_text,
        )
        assert m_same_private.content_hash == m_same_shared.content_hash
        assert m_same_private.memory_unit_id != m_same_shared.memory_unit_id

        # 3. Quarantined candidate MUST NEVER appear in hybrid retrieval.
        q_res = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Unverified plumber rumor",
                content="Unverified rumor that Vikram fixed the kitchen plumbing sink in 2023.",
                subject_entity_ids=("item:kitchen_sink",),
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.4,
                valid_from=t_2023_may,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION

        # Reconcile any remaining pending embeddings and verify all 4 units are indexed in pgvector.
        store.reconcile_pending_embeddings(
            embedding_adapter=stub_embed,
            tenant_id=tenant_id,
            batch_size=20,
        )
        for u in (m_priya_rec, m_ramesh_fix, m_same_private, m_same_shared):
            assert (
                store.get_memory_embedding(
                    tenant_id=tenant_id,
                    memory_unit_id=u.memory_unit_id,
                    identity=stub_embed.identity,
                )
                is not None
            )

        # A. All 4 branches activated end-to-end (FTS + Vector + Graph + Temporal).
        res_4branch = retriever.retrieve(
            query="Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
            auth_ctx=ctx_alice,
            now_utc=datetime(2026, 6, 1, tzinfo=timezone.utc),
        )
        assert not res_4branch.failed_closed
        assert not res_4branch.degraded
        assert res_4branch.activated_branches == ("fts", "vector", "graph", "temporal")
        top_ids = [c.memory_unit_id for c in res_4branch.items]
        assert m_priya_rec.memory_unit_id in top_ids
        assert m_ramesh_fix.memory_unit_id in top_ids
        # Multi-branch corroboration preserved on fused candidates + intact graph provenance.
        ramesh_cand = next(c for c in res_4branch.items if c.memory_unit_id == m_ramesh_fix.memory_unit_id)
        assert len(ramesh_cand.contributing_branches) >= 3
        assert "graph" in ramesh_cand.contributing_branches
        assert res_4branch.graph_traversal is not None
        assert any(len(p.edges) == 2 for p in res_4branch.graph_traversal.paths)
        # Quarantined rumor MUST NOT appear.
        assert all("Vikram" not in (c.unit.content or "") for c in res_4branch.items)

        # B. Identical content in private & shared scopes: Alice sees BOTH separately; Bob sees ONLY shared!
        res_alice_dup = retriever.retrieve(
            query="Emergency backup keycode alpha-7788 kitchen safe",
            auth_ctx=ctx_alice,
        )
        assert res_alice_dup.activated_branches == ("fts", "vector")
        alice_dup_ids = {c.memory_unit_id for c in res_alice_dup.items}
        assert m_same_private.memory_unit_id in alice_dup_ids
        assert m_same_shared.memory_unit_id in alice_dup_ids

        res_bob_dup = retriever.retrieve(
            query="Emergency backup keycode alpha-7788 kitchen safe",
            auth_ctx=ctx_bob,
        )
        bob_dup_ids = {c.memory_unit_id for c in res_bob_dup.items}
        assert m_same_shared.memory_unit_id in bob_dup_ids
        assert m_same_private.memory_unit_id not in bob_dup_ids

        # C. Provider degradation on vector branch preserves authorized FTS/Graph/Temporal results.
        degraded_retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=_FailingQueryAdapter(),
            final_limit=10,
        )
        res_vec_deg = degraded_retriever.retrieve(
            query="Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
            auth_ctx=ctx_bob,
            now_utc=datetime(2026, 6, 1, tzinfo=timezone.utc),
        )
        assert res_vec_deg.failed_closed is False
        assert res_vec_deg.degraded is True
        assert res_vec_deg.degraded_branches == ("vector",)
        deg_ids = {c.memory_unit_id for c in res_vec_deg.items}
        assert m_ramesh_fix.memory_unit_id in deg_ids
        assert m_priya_rec.memory_unit_id in deg_ids

        # D. Immediate tombstone suppression blocks memory across ALL 4 branches before deletion cleanup runs.
        store.mark_memory_pending_deletion(
            auth_ctx=ctx_alice,
            memory_unit_id=m_ramesh_fix.memory_unit_id,
        )
        res_post_tombstone = retriever.retrieve(
            query="Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
            auth_ctx=ctx_alice,
            now_utc=datetime(2026, 6, 1, tzinfo=timezone.utc),
        )
        assert not res_post_tombstone.failed_closed
        assert m_ramesh_fix.memory_unit_id not in {c.memory_unit_id for c in res_post_tombstone.items}
        assert m_priya_rec.memory_unit_id in {c.memory_unit_id for c in res_post_tombstone.items}

        # E. OpenFGA outage fails closed across the entire hybrid retriever (NEVER degraded fallback).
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
            embedding_adapter=stub_embed,
        )
        broken_retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=broken_store,
            embedding_adapter=stub_embed,
        )
        res_outage = broken_retriever.retrieve(
            query="Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
            auth_ctx=ctx_alice,
            now_utc=datetime(2026, 6, 1, tzinfo=timezone.utc),
        )
        assert res_outage.failed_closed is True
        assert res_outage.degraded is False
        assert res_outage.items == ()
        assert res_outage.graph_traversal is None
        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)
