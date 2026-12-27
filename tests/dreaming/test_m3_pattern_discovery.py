"""Milestone 3: Unit tests for MOD-11 Pattern Discovery."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from orbi.modules.mod10_memory.embeddings import EmbeddingSpaceIdentity
from orbi.modules.mod10_memory.errors import EmbeddingValidationError
from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryUnit,
    ResolutionOrigin,
    SyncState,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    Episode,
    EpisodeFormer,
    Experience,
    ExperienceSourceType,
    PatternDiscoverer,
    PatternDiscoveryConfig,
    PatternKind,
)


def _auth(principal: str = "user:alice") -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal=principal,
    )


def _now() -> datetime:
    return datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def _exp(
    auth: MemoryAuthContext,
    *,
    summary: str,
    offset_hours: int = 0,
    source_type: ExperienceSourceType = ExperienceSourceType.CONVERSATION_TURN,
    trust_tier: TrustTier = TrustTier.USER_INFERRED,
    outcome_status: str | None = None,
    subject_entity_ids: tuple[str, ...] = (),
    is_sensitive: bool = False,
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER,
    content_hash: str | None = None,
) -> Experience:
    ts = _now() - timedelta(hours=48) + timedelta(hours=offset_hours)
    return Experience(
        experience_id=uuid4(),
        tenant_id=auth.tenant_id,
        actor_user_id=auth.actor_user_id,
        actor_principal=auth.actor_principal,
        source_type=source_type,
        source_record_id=f"rec:{offset_hours}:{uuid4()}",
        occurred_at=ts,
        summary=summary,
        content_hash=content_hash or f"h:{summary.lower()}:{offset_hours}",
        visibility_scope=visibility_scope,
        is_sensitive=is_sensitive,
        trust_tier=trust_tier,
        subject_entity_ids=subject_entity_ids,
        outcome_status=outcome_status,
    )


def _ep(auth: MemoryAuthContext, exps: list[Experience], *, dup_ids: tuple = ()) -> Episode:
    return Episode(
        episode_id=uuid4(),
        tenant_id=auth.tenant_id,
        actor_user_id=auth.actor_user_id,
        actor_principal=auth.actor_principal,
        title=exps[0].summary[:40],
        summary=" | ".join(e.summary for e in exps),
        experience_ids=tuple(e.experience_id for e in exps),
        started_at=min(e.occurred_at for e in exps),
        ended_at=max(e.occurred_at for e in exps),
        visibility_scope=exps[0].visibility_scope,
        is_sensitive=any(e.is_sensitive for e in exps),
        subject_entity_ids=tuple(sorted({s for e in exps for s in e.subject_entity_ids})),
        duplicate_experience_ids=dup_ids,
    )


class _StubParaphraseEmbeddings:
    """Deterministic stub embedding port mapping paraphrase pairs to identical vectors."""

    def __init__(self, groups: dict[str, list[float]]) -> None:
        self._groups = groups
        self._identity = EmbeddingSpaceIdentity(
            provider="stub", model="stub-test", dimensions=1024, config_hash="abc123"
        )

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._identity

    def embed_documents(self, texts):
        vecs = []
        for t in texts:
            matched = None
            for key, vec in self._groups.items():
                if key in t.lower():
                    matched = vec
                    break
            vecs.append(matched or [1.0] + [0.0] * 1023)
        return vecs

    def embed_query(self, text: str):
        return self.embed_documents([text])[0]


def test_recurring_preference_across_multiple_episodes() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers concise markdown tables", offset_hours=1)
    e2 = _exp(auth, summary="User prefers concise markdown tables", offset_hours=10)
    e3 = _exp(auth, summary="User prefers concise markdown tables", offset_hours=20)
    episodes = [_ep(auth, [e1]), _ep(auth, [e2]), _ep(auth, [e3])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=episodes, experiences=[e1, e2, e3], now_utc=_now()
    )
    assert len(res.patterns) == 1
    p = res.patterns[0]
    assert p.kind == PatternKind.PREFERENCE
    assert p.is_recurring
    assert p.score.recurrence_count == 3
    assert set(p.supporting_episode_ids) == {ep.episode_id for ep in episodes}
    assert p.discovery_method == "deterministic"


def test_similar_experiences_with_different_wording_via_semantic_embeddings() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="I prefer short bulleted replies", offset_hours=1)
    e2 = _exp(auth, summary="Keep responses compact with crisp points", offset_hours=12)
    # Force both into PREFERENCE via explicit cue or same kind:
    e2 = _exp(auth, summary="I prefer compact responses with crisp points", offset_hours=12)
    episodes = [_ep(auth, [e1]), _ep(auth, [e2])]

    vec_a = [0.9, 0.43588989] + [0.0] * 1022
    stub_emb = _StubParaphraseEmbeddings({"bulleted": vec_a, "compact": vec_a})

    res = PatternDiscoverer(embedding_port=stub_emb).discover_patterns(
        auth_ctx=auth, episodes=episodes, experiences=[e1, e2], now_utc=_now()
    )
    assert len(res.patterns) == 1
    assert res.patterns[0].discovery_method == "semantic_embedding"
    assert res.patterns[0].score.recurrence_count == 2
    assert res.semantic_status == "applied"


def test_unrelated_experiences_with_generic_vocabulary_do_not_merge() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="Please help me use the file today for work", offset_hours=1)
    e2 = _exp(auth, summary="Can you help me check this code file today", offset_hours=12)
    episodes = [_ep(auth, [e1]), _ep(auth, [e2])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=episodes, experiences=[e1, e2], now_utc=_now()
    )
    assert res.patterns == ()
    assert res.single_observation_count == 2


def test_single_observation_does_not_become_recurring_pattern() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers green tea", offset_hours=1)
    episodes = [_ep(auth, [e1])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=episodes, experiences=[e1], now_utc=_now()
    )
    assert res.patterns == ()
    assert res.single_observation_count == 1


def test_duplicate_experiences_do_not_inflate_recurrence() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers pytest", offset_hours=1, content_hash="same_hash")
    e_dup = _exp(auth, summary="User prefers pytest", offset_hours=1, content_hash="same_hash")
    # Even if two experiences are in the same episode or marked duplicate
    ep1 = _ep(auth, [e1], dup_ids=(e_dup.experience_id,))

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=[ep1], experiences=[e1, e_dup], now_utc=_now()
    )
    assert res.patterns == ()
    assert res.duplicate_evidence_ignored >= 1


def test_patterns_supported_by_different_source_types() -> None:
    auth = _auth()
    e1 = _exp(
        auth,
        summary="Always run pytest before committing",
        offset_hours=1,
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        subject_entity_ids=("project:orbi",),
    )
    e2 = _exp(
        auth,
        summary="Always run pytest before committing",
        offset_hours=10,
        source_type=ExperienceSourceType.TASK_EXECUTION,
        outcome_status="SUCCEEDED",
        subject_entity_ids=("project:orbi",),
    )
    episodes = [_ep(auth, [e1]), _ep(auth, [e2])]
    # Align topic key via same kind (both project_knowledge or workflow)
    e2_same = _exp(
        auth,
        summary="User prefers running pytest before committing",
        offset_hours=10,
        source_type=ExperienceSourceType.USER_CORRECTION,
        subject_entity_ids=("project:orbi",),
    )
    e1_pref = _exp(
        auth,
        summary="User prefers running pytest before committing",
        offset_hours=1,
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        subject_entity_ids=("project:orbi",),
    )
    episodes = [_ep(auth, [e1_pref]), _ep(auth, [e2_same])]
    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=episodes, experiences=[e1_pref, e2_same], now_utc=_now()
    )
    # One is REPEATED_CORRECTION and one is PREFERENCE unless both are same kind;
    # let's test multi-source within TASK_EXECUTION + VERIFICATION_OUTCOME:
    w1 = _exp(
        auth,
        summary="Deploy alembic migration to staging",
        offset_hours=1,
        source_type=ExperienceSourceType.TASK_EXECUTION,
        outcome_status="SUCCEEDED",
        subject_entity_ids=("project:orbi",),
    )
    w2 = _exp(
        auth,
        summary="Deploy alembic migration to staging",
        offset_hours=12,
        source_type=ExperienceSourceType.VERIFICATION_OUTCOME,
        outcome_status="VERIFIED",
        subject_entity_ids=("project:orbi",),
    )
    w_eps = [_ep(auth, [w1]), _ep(auth, [w2])]
    w_res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=w_eps, experiences=[w1, w2], now_utc=_now()
    )
    assert len(w_res.patterns) == 1
    assert w_res.patterns[0].kind == PatternKind.WORKFLOW_SUCCESS
    assert "sources=2" in w_res.patterns[0].score.explanation


def test_successful_and_unsuccessful_workflow_patterns() -> None:
    auth = _auth()
    s1 = _exp(auth, summary="Run unit test suite", offset_hours=1, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="SUCCEEDED")
    s2 = _exp(auth, summary="Run unit test suite", offset_hours=5, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="SUCCEEDED")
    f1 = _exp(auth, summary="Connect docker redis cache", offset_hours=2, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="FAILED")
    f2 = _exp(auth, summary="Connect docker redis cache", offset_hours=8, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="FAILED")
    eps = [_ep(auth, [s1]), _ep(auth, [s2]), _ep(auth, [f1]), _ep(auth, [f2])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[s1, s2, f1, f2], now_utc=_now()
    )
    kinds = {p.kind for p in res.patterns}
    assert kinds == {PatternKind.WORKFLOW_SUCCESS, PatternKind.WORKFLOW_FAILURE}


def test_explicit_vs_inferred_preferences() -> None:
    auth = _auth()
    exp1 = _exp(auth, summary="I prefer uv for python packaging", offset_hours=1, trust_tier=TrustTier.USER_EXPLICIT)
    exp2 = _exp(auth, summary="I prefer uv for python packaging", offset_hours=10, trust_tier=TrustTier.USER_EXPLICIT)
    inf1 = _exp(auth, summary="User prefers dark terminal theme", offset_hours=2, trust_tier=TrustTier.USER_INFERRED)
    inf2 = _exp(auth, summary="User prefers dark terminal theme", offset_hours=12, trust_tier=TrustTier.USER_INFERRED)
    eps = [_ep(auth, [exp1]), _ep(auth, [exp2]), _ep(auth, [inf1]), _ep(auth, [inf2])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[exp1, exp2, inf1, inf2], now_utc=_now()
    )
    by_stmt = {p.statement: p for p in res.patterns}
    p_exp = by_stmt["I prefer uv for python packaging"]
    p_inf = by_stmt["User prefers dark terminal theme"]
    assert p_exp.trust_tier == TrustTier.USER_EXPLICIT
    assert p_inf.trust_tier == TrustTier.USER_INFERRED
    assert p_exp.score.confidence > p_inf.score.confidence


def test_changing_preferences_over_time_and_contradictory_evidence() -> None:
    auth = _auth()
    now = _now()
    c1 = _exp(auth, summary="User prefers concise output", offset_hours=1)
    c2 = _exp(auth, summary="User prefers concise output", offset_hours=10)
    v1 = _exp(auth, summary="User prefers verbose output", offset_hours=20)
    v2 = _exp(auth, summary="User prefers verbose output", offset_hours=30)
    eps = [_ep(auth, [c1]), _ep(auth, [c2]), _ep(auth, [v1]), _ep(auth, [v2])]

    existing = MemoryUnit(
        memory_unit_id=uuid4(),
        tenant_id=auth.tenant_id,
        created_by_user_id=auth.actor_user_id,
        owner_principal=auth.actor_principal,
        subject_entity_ids=(),
        visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None,
        is_sensitive=False,
        content="User prefers verbose explanations",
        summary="Verbose explanations",
        content_hash="mem_h1",
        source_provenance="user:direct",
        corroborating_provenance=(),
        confirmation_count=1,
        last_confirmed_at=now - timedelta(days=5),
        trust_tier=TrustTier.USER_EXPLICIT,
        confidence=0.9,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=now - timedelta(days=5),
        valid_to=None,
        recorded_from=now - timedelta(days=5),
        recorded_to=None,
        superseded_by=None,
        deletion_state=DeletionState.ACTIVE,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=now - timedelta(days=5),
        updated_at=now - timedelta(days=5),
    )

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth,
        episodes=eps,
        experiences=[c1, c2, v1, v2],
        existing_memories=[existing],
        now_utc=now,
    )
    assert any(p.kind == PatternKind.PREFERENCE_SHIFT for p in res.patterns)
    assert any(p.trend == "shifting" and len(p.contradictions) >= 1 for p in res.patterns)
    assert any(p.score.contradiction_penalty > 0.0 for p in res.patterns)


def test_tenant_user_isolation_and_sensitive_filtering() -> None:
    alice = _auth("user:alice")
    bob = MemoryAuthContext(tenant_id=alice.tenant_id, actor_user_id=uuid4(), actor_principal="user:bob")
    other_tenant = _auth("user:alice")

    a1 = _exp(alice, summary="User prefers pytest", offset_hours=1)
    a2 = _exp(alice, summary="User prefers pytest", offset_hours=10)
    b1 = _exp(bob, summary="User prefers pytest", offset_hours=2)
    t1 = _exp(other_tenant, summary="User prefers pytest", offset_hours=3)
    s1 = _exp(alice, summary="My bank password is secret", offset_hours=4, is_sensitive=True)
    s2 = _exp(alice, summary="My bank password is secret", offset_hours=14, is_sensitive=True)

    eps = [_ep(alice, [a1]), _ep(alice, [a2]), _ep(bob, [b1]), _ep(other_tenant, [t1]), _ep(alice, [s1]), _ep(alice, [s2])]
    res = PatternDiscoverer().discover_patterns(
        auth_ctx=alice,
        episodes=eps,
        experiences=[a1, a2, b1, t1, s1, s2],
        include_sensitive=False,
        now_utc=_now(),
    )
    assert len(res.patterns) == 1
    assert res.filtered_unauthorized_count == 4  # 2 episodes + 2 experiences (bob & other_tenant)
    assert res.filtered_sensitive_count == 4  # 2 episodes + 2 experiences

    # Even with include_sensitive=True, unauthorized records are still blocked and raw sensitive text is hidden
    res_sens = PatternDiscoverer().discover_patterns(
        auth_ctx=alice,
        episodes=eps,
        experiences=[a1, a2, b1, t1, s1, s2],
        include_sensitive=True,
        now_utc=_now(),
    )
    assert res_sens.filtered_unauthorized_count == 4
    for p in res_sens.patterns:
        assert "secret" not in p.statement.lower()


def test_semantic_discovery_failure_falls_back_gracefully() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers concise output", offset_hours=1)
    e2 = _exp(auth, summary="User prefers concise output", offset_hours=10)
    e3 = _exp(auth, summary="User prefers pytest runner", offset_hours=12)
    eps = [_ep(auth, [e1]), _ep(auth, [e2]), _ep(auth, [e3])]

    class _FailingEmbeddings:
        identity = EmbeddingSpaceIdentity(provider="stub", model="fail", dimensions=1024, config_hash="x")

        def embed_documents(self, texts):
            raise RuntimeError("embedding service unreachable")

        def embed_query(self, text):
            raise RuntimeError("embedding service unreachable")

    res = PatternDiscoverer(embedding_port=_FailingEmbeddings()).discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[e1, e2, e3], now_utc=_now()
    )
    assert res.semantic_status == "unavailable_fallback"
    assert res.semantic_error == "RuntimeError"
    assert len(res.patterns) == 1
    assert res.patterns[0].discovery_method == "deterministic"


def test_deterministic_repeatability_and_empty_or_unlinked_inputs() -> None:
    auth = _auth()
    now = _now()
    assert PatternDiscoverer().discover_patterns(auth_ctx=auth, episodes=(), experiences=(), now_utc=now).patterns == ()

    # Unlinked experience (not in any episode) is safely ignored
    orphan = _exp(auth, summary="User prefers vim", offset_hours=1)
    e1 = _exp(auth, summary="User prefers black formatting", offset_hours=2)
    e2 = _exp(auth, summary="User prefers black formatting", offset_hours=8)
    eps = [_ep(auth, [e1]), _ep(auth, [e2])]

    r1 = PatternDiscoverer().discover_patterns(auth_ctx=auth, episodes=eps, experiences=[orphan, e1, e2], now_utc=now)
    r2 = PatternDiscoverer().discover_patterns(auth_ctx=auth, episodes=list(reversed(eps)), experiences=[e2, e1, orphan], now_utc=now)
    assert r1.patterns == r2.patterns


def test_confidence_is_independent_of_recency_and_conservative_for_two_inferred() -> None:
    auth = _auth()
    now = _now()
    e1 = _exp(auth, summary="User prefers dark mode", offset_hours=1, trust_tier=TrustTier.USER_INFERRED)
    e2 = _exp(auth, summary="User prefers dark mode", offset_hours=2, trust_tier=TrustTier.USER_INFERRED)
    eps = [_ep(auth, [e1]), _ep(auth, [e2])]

    recent = PatternDiscoverer().discover_patterns(auth_ctx=auth, episodes=eps, experiences=[e1, e2], now_utc=now)
    old = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[e1, e2], now_utc=now + timedelta(days=60)
    )
    assert len(recent.patterns) == 1 and len(old.patterns) == 1
    assert recent.patterns[0].score.confidence < 0.65
    assert recent.patterns[0].score.confidence == old.patterns[0].score.confidence
    assert recent.patterns[0].score.recency > old.patterns[0].score.recency
    assert old.patterns[0].trend == "weakening"


def test_shared_project_without_domain_overlap_and_distinct_workflows_stay_separate() -> None:
    auth = _auth()
    # Two experiences sharing project:orbi with only generic words must not merge
    g1 = _exp(auth, summary="Work on file today", offset_hours=1, subject_entity_ids=("project:orbi",))
    g2 = _exp(auth, summary="Check code task now", offset_hours=5, subject_entity_ids=("project:orbi",))
    # Two distinct workflows on same project
    w1 = _exp(auth, summary="Deploy alembic migration", offset_hours=2, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="SUCCEEDED", subject_entity_ids=("project:orbi",))
    w2 = _exp(auth, summary="Restart redis worker", offset_hours=6, source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="FAILED", subject_entity_ids=("project:orbi",))
    eps = [_ep(auth, [g1]), _ep(auth, [g2]), _ep(auth, [w1]), _ep(auth, [w2])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[g1, g2, w1, w2], now_utc=_now()
    )
    assert res.patterns == ()


def test_shared_tenant_allowed_while_deleted_or_custom_acl_memories_excluded() -> None:
    alice = _auth("user:alice")
    bob = MemoryAuthContext(tenant_id=alice.tenant_id, actor_user_id=uuid4(), actor_principal="user:bob")
    now = _now()

    e1 = _exp(alice, summary="User prefers concise output", offset_hours=1, visibility_scope=VisibilityScope.SHARED_TENANT)
    e2 = _exp(alice, summary="User prefers concise output", offset_hours=10, visibility_scope=VisibilityScope.SHARED_TENANT)
    eps = [_ep(alice, [e1]), _ep(alice, [e2])]

    def _mem(scope: VisibilityScope, owner: str, deletion: DeletionState = DeletionState.ACTIVE) -> MemoryUnit:
        return MemoryUnit(
            memory_unit_id=uuid4(),
            tenant_id=alice.tenant_id,
            created_by_user_id=alice.actor_user_id,
            owner_principal=owner,
            subject_entity_ids=(),
            visibility_scope=scope,
            sharing_basis=None,
            is_sensitive=False,
            content="User prefers verbose output",
            summary="Verbose",
            content_hash=f"h:{scope.value}:{owner}",
            source_provenance="user:direct",
            corroborating_provenance=(),
            confirmation_count=1,
            last_confirmed_at=now,
            trust_tier=TrustTier.USER_EXPLICIT,
            confidence=0.9,
            source_task_id=None,
            resolution_origin=ResolutionOrigin.CREATE,
            valid_from=now - timedelta(days=2),
            valid_to=None,
            recorded_from=now - timedelta(days=2),
            recorded_to=None,
            superseded_by=None,
            deletion_state=deletion,
            deleted_at=None,
            deletion_request_id=None,
            sync_state=SyncState.SYNCED,
            created_at=now - timedelta(days=2),
            updated_at=now - timedelta(days=2),
        )

    # Deleted or other-user CUSTOM_ACL memory must NOT cause contradictions for Bob
    deleted_mem = _mem(VisibilityScope.SHARED_TENANT, "user:alice", deletion=DeletionState.COMPLETED)
    custom_mem = _mem(VisibilityScope.CUSTOM_ACL, "user:alice")
    res_bob = PatternDiscoverer().discover_patterns(
        auth_ctx=bob,
        episodes=eps,
        experiences=[e1, e2],
        existing_memories=[deleted_mem, custom_mem],
        now_utc=now,
    )
    assert len(res_bob.patterns) == 1
    assert res_bob.patterns[0].contradictions == ()


def test_invalid_embedding_vector_degrades_while_programming_error_raises() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers concise diffs", offset_hours=1)
    e2 = _exp(auth, summary="User prefers pytest runner", offset_hours=5)
    eps = [_ep(auth, [e1]), _ep(auth, [e2])]

    class _BadDimEmbeddings:
        identity = EmbeddingSpaceIdentity(provider="stub", model="bad", dimensions=1024, config_hash="x")

        def embed_documents(self, texts):
            # Wrong dimension triggers EmbeddingValidationError when validated
            from orbi.modules.mod10_memory.embeddings import validate_embedding_vector
            return [validate_embedding_vector([1.0, 2.0], expected_dim=1024) for _ in texts]

        def embed_query(self, text):
            return [0.0] * 1024

    res = PatternDiscoverer(embedding_port=_BadDimEmbeddings()).discover_patterns(
        auth_ctx=auth, episodes=eps, experiences=[e1, e2], now_utc=_now()
    )
    assert res.semantic_status == "unavailable_fallback"
    assert res.semantic_error == "EmbeddingValidationError"

    class _BuggyEmbeddings:
        identity = EmbeddingSpaceIdentity(provider="stub", model="bug", dimensions=1024, config_hash="x")

        def embed_documents(self, texts):
            raise TypeError("internal bug in caller")

        def embed_query(self, text):
            return [0.0] * 1024

    import pytest
    with pytest.raises(TypeError, match="internal bug"):
        PatternDiscoverer(embedding_port=_BuggyEmbeddings()).discover_patterns(
            auth_ctx=auth, episodes=eps, experiences=[e1, e2], now_utc=_now()
        )


def test_trend_precedence_shifting_beats_weakening_and_explicit_correction_vs_inferred() -> None:
    auth = _auth()
    now = _now()
    # Old inferred preference (45 days ago -> would be weakening)
    old_inf1 = _exp(auth, summary="User prefers verbose output", offset_hours=1, trust_tier=TrustTier.USER_INFERRED)
    old_inf2 = _exp(auth, summary="User prefers verbose output", offset_hours=2, trust_tier=TrustTier.USER_INFERRED)
    # Newer explicit correction (45 days later)
    new_exp1 = _exp(auth, summary="I prefer concise output", offset_hours=1080, trust_tier=TrustTier.USER_EXPLICIT)
    new_exp2 = _exp(auth, summary="I prefer concise output", offset_hours=1081, trust_tier=TrustTier.USER_EXPLICIT)
    eps = [_ep(auth, [old_inf1]), _ep(auth, [old_inf2]), _ep(auth, [new_exp1]), _ep(auth, [new_exp2])]

    res = PatternDiscoverer().discover_patterns(
        auth_ctx=auth,
        episodes=eps,
        experiences=[old_inf1, old_inf2, new_exp1, new_exp2],
        now_utc=now + timedelta(days=45),
    )
    by_stmt = {p.statement: p for p in res.patterns}
    p_old = by_stmt["User prefers verbose output"]
    p_new = by_stmt["I prefer concise output"]
    assert p_old.trend == "shifting"  # shifting beats weakening
    assert p_new.trend == "shifting"
    assert p_new.trust_tier == TrustTier.USER_EXPLICIT
    assert p_old.trust_tier == TrustTier.USER_INFERRED
    assert p_new.score.confidence > p_old.score.confidence
