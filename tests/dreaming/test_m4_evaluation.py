"""Milestone 4: Unit tests for MOD-11 Pattern Evaluation & Contradiction Handling."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryCategory,
    MemorySearchResult,
    MemoryUnit,
    ResolutionOrigin,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    AuthorizedMemoryBundle,
    ContradictionType,
    EvidenceReference,
    ExperienceSourceType,
    InterpretationStatus,
    MemoryRelationship,
    Pattern,
    PatternEvaluator,
    PatternKind,
    ScoreBreakdown,
)


def _auth(principal: str = "user:alice") -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal=principal,
    )


def _now() -> datetime:
    return datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def _pattern(
    auth: MemoryAuthContext,
    *,
    statement: str,
    kind: PatternKind = PatternKind.PREFERENCE,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    confidence: float = 0.85,
    recency: float = 0.95,
    recurrence_count: int = 3,
    start_days_ago: int = 10,
    end_days_ago: int = 1,
    contextual_scope: str | None = None,
    subject_entity_ids: tuple[str, ...] = (),
) -> Pattern:
    now = _now()
    first = now - timedelta(days=start_days_ago)
    last = now - timedelta(days=end_days_ago)
    exp_ids = tuple(uuid4() for _ in range(recurrence_count))
    ep_ids = tuple(uuid4() for _ in range(recurrence_count))
    refs = tuple(
        EvidenceReference(
            experience_id=eid,
            episode_id=ep_ids[idx],
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id=f"conv:{idx}",
            occurred_at=first if idx == 0 else last,
            excerpt=statement[:120],
        )
        for idx, eid in enumerate(exp_ids)
    )
    return Pattern(
        pattern_id=uuid4(),
        tenant_id=auth.tenant_id,
        actor_user_id=auth.actor_user_id,
        kind=kind,
        statement=statement,
        supporting_experience_ids=exp_ids,
        supporting_episode_ids=ep_ids,
        evidence_references=refs,
        score=ScoreBreakdown(
            importance=0.8,
            confidence=confidence,
            recency=recency,
            recurrence_count=recurrence_count,
            source_reliability=0.9 if trust_tier == TrustTier.USER_EXPLICIT else 0.6,
        ),
        first_observed_at=first,
        last_observed_at=last,
        category=MemoryCategory.PREFERENCE,
        trust_tier=trust_tier,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        contextual_scope=contextual_scope,
        subject_entity_ids=subject_entity_ids,
    )


def _mem(
    auth: MemoryAuthContext,
    *,
    content: str,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER,
    owner_principal: str | None = None,
    deletion_state: DeletionState = DeletionState.ACTIVE,
    recorded_to: datetime | None = None,
    subject_entity_ids: tuple[str, ...] = (),
    updated_days_ago: int = 15,
) -> MemoryUnit:
    now = _now()
    ts = now - timedelta(days=updated_days_ago)
    return MemoryUnit(
        memory_unit_id=uuid4(),
        tenant_id=auth.tenant_id,
        created_by_user_id=auth.actor_user_id,
        owner_principal=owner_principal or auth.actor_principal,
        subject_entity_ids=subject_entity_ids,
        visibility_scope=visibility_scope,
        sharing_basis=None,
        is_sensitive=False,
        content=content,
        summary=content[:80],
        content_hash=f"h:{uuid4()}",
        source_provenance="user:direct",
        corroborating_provenance=(),
        confirmation_count=1,
        last_confirmed_at=ts,
        trust_tier=trust_tier,
        confidence=0.9,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=ts,
        valid_to=None,
        recorded_from=ts,
        recorded_to=recorded_to,
        superseded_by=None,
        deletion_state=deletion_state,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=ts,
        updated_at=ts,
    )


class _SpyReadOnlyMemoryGateway:
    """Spy gateway verifying M4 only reads and never mutates MOD-10."""

    def __init__(self, items: tuple[MemoryUnit, ...] = (), *, failed_closed: bool = False) -> None:
        self._items = items
        self._failed_closed = failed_closed
        self.propose_calls = 0
        self.retire_calls = 0

    def search_existing_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids=(),
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        limit: int = 20,
    ) -> MemorySearchResult:
        if self._failed_closed:
            return MemorySearchResult(
                items=(), temporal_mode=temporal_mode, failed_closed=True, reason="OPENFGA_UNAVAILABLE"
            )
        return MemorySearchResult(items=self._items[:limit], temporal_mode=temporal_mode)

    def propose_candidate(self, *, auth_ctx, candidate, idempotency_key):
        self.propose_calls += 1
        raise AssertionError("M4 must never call propose_candidate")

    def retire_memory(self, *, auth_ctx, candidate, idempotency_key):
        self.retire_calls += 1
        raise AssertionError("M4 must never call retire_memory")


def test_preference_shift_vs_factual_correction_and_historical_preservation() -> None:
    auth = _auth()
    # A. Preference shift: January Python -> June TypeScript (both preserved!)
    p_old_py = _pattern(
        auth,
        statement="User preferred Python for backend",
        start_days_ago=180,
        end_days_ago=120,
        contextual_scope="backend",
    )
    p_new_ts = _pattern(
        auth,
        statement="User now prefers TypeScript for backend",
        start_days_ago=10,
        end_days_ago=1,
        contextual_scope="backend",
    )
    res_shift = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_old_py, p_new_ts], now_utc=_now())
    by_id = {e.pattern_id: e for e in res_shift.evaluations}

    assert by_id[p_old_py.pattern_id].interpretation_status == InterpretationStatus.HISTORICAL_SUPERSEDED
    assert by_id[p_old_py.pattern_id].superseded_by_pattern_id == p_new_ts.pattern_id
    assert by_id[p_old_py.pattern_id].provenance_experience_ids == p_old_py.supporting_experience_ids
    assert by_id[p_old_py.pattern_id].current_preference_confidence < 0.2

    assert by_id[p_new_ts.pattern_id].interpretation_status == InterpretationStatus.CONFIRMED_CURRENT
    assert p_old_py.pattern_id in by_id[p_new_ts.pattern_id].historical_pattern_ids
    assert any(c.contradiction_type == ContradictionType.PREFERENCE_SHIFT for c in by_id[p_new_ts.pattern_id].contradictions)

    # B. Factual correction: "I never preferred Python. I actually prefer TypeScript."
    p_corr = _pattern(
        auth,
        statement="I never preferred Python, I actually prefer TypeScript",
        kind=PatternKind.REPEATED_CORRECTION,
        start_days_ago=2,
        end_days_ago=0,
    )
    res_corr = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_old_py, p_corr], now_utc=_now())
    corr_by_id = {e.pattern_id: e for e in res_corr.evaluations}
    assert corr_by_id[p_corr.pattern_id].interpretation_status == InterpretationStatus.CONFIRMED_CURRENT
    assert any(c.contradiction_type == ContradictionType.FACTUAL_CORRECTION for c in corr_by_id[p_corr.pattern_id].contradictions)
    assert corr_by_id[p_old_py.pattern_id].interpretation_status == InterpretationStatus.HISTORICAL_SUPERSEDED


def test_explicit_correction_overrides_older_inferred_observation() -> None:
    auth = _auth()
    p_inf = _pattern(
        auth,
        statement="User prefers verbose logs",
        trust_tier=TrustTier.USER_INFERRED,
        confidence=0.58,
        start_days_ago=20,
        end_days_ago=10,
    )
    p_exp = _pattern(
        auth,
        statement="I prefer concise logs",
        trust_tier=TrustTier.USER_EXPLICIT,
        confidence=0.88,
        start_days_ago=2,
        end_days_ago=1,
    )
    res = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_inf, p_exp], now_utc=_now())
    by_id = {e.pattern_id: e for e in res.evaluations}
    assert by_id[p_exp.pattern_id].interpretation_status == InterpretationStatus.CONFIRMED_CURRENT
    assert by_id[p_inf.pattern_id].interpretation_status == InterpretationStatus.HISTORICAL_SUPERSEDED


def test_same_project_different_contexts_coexist_while_missing_context_preserves_uncertainty() -> None:
    auth = _auth()
    # Same project:orbi, different explicit contexts (automation vs frontend) -> CONTEXT_DEPENDENT
    p_auto = _pattern(
        auth,
        statement="User prefers Python for automation",
        subject_entity_ids=("project:orbi",),
        contextual_scope="automation",
        start_days_ago=20,
        end_days_ago=2,
    )
    p_fe = _pattern(
        auth,
        statement="User prefers TypeScript for frontend",
        subject_entity_ids=("project:orbi",),
        contextual_scope="frontend",
        start_days_ago=15,
        end_days_ago=1,
    )
    res_ctx = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_auto, p_fe], now_utc=_now())
    assert all(e.interpretation_status == InterpretationStatus.CONTEXT_DEPENDENT for e in res_ctx.evaluations)
    assert all(e.context_compatibility == "disjoint" for e in res_ctx.evaluations)

    # Missing context on both sides + overlapping explicit statements -> AMBIGUOUS_CONFLICT
    p_a = _pattern(auth, statement="User prefers Python", subject_entity_ids=("project:orbi",), start_days_ago=10, end_days_ago=2)
    p_b = _pattern(auth, statement="User prefers TypeScript", subject_entity_ids=("project:orbi",), start_days_ago=8, end_days_ago=1)
    res_amb = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_a, p_b], now_utc=_now())
    assert all(e.interpretation_status == InterpretationStatus.AMBIGUOUS_CONFLICT for e in res_amb.evaluations)
    assert all(e.requires_clarification for e in res_amb.evaluations)


def test_temporary_exception_does_not_override_established_explicit_preference() -> None:
    auth = _auth()
    p_main = _pattern(auth, statement="User prefers concise replies", trust_tier=TrustTier.USER_EXPLICIT, recurrence_count=4, start_days_ago=30, end_days_ago=5)
    p_exc = _pattern(auth, statement="User asked for detailed explanation", trust_tier=TrustTier.USER_INFERRED, recurrence_count=1, start_days_ago=1, end_days_ago=0)

    res = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_main, p_exc], now_utc=_now())
    by_id = {e.pattern_id: e for e in res.evaluations}
    assert by_id[p_main.pattern_id].interpretation_status == InterpretationStatus.CONFIRMED_CURRENT
    assert by_id[p_exc.pattern_id].interpretation_status == InterpretationStatus.TEMPORARY_EXCEPTION
    assert by_id[p_exc.pattern_id].current_preference_confidence < 0.25


def test_workflow_success_followed_by_regression() -> None:
    auth = _auth()
    p_succ = _pattern(
        auth,
        statement="Staging deploy workflow succeeded",
        kind=PatternKind.WORKFLOW_SUCCESS,
        subject_entity_ids=("project:orbi",),
        start_days_ago=20,
        end_days_ago=10,
    )
    p_fail = _pattern(
        auth,
        statement="Staging deploy workflow failed",
        kind=PatternKind.WORKFLOW_FAILURE,
        subject_entity_ids=("project:orbi",),
        start_days_ago=3,
        end_days_ago=0,
    )
    res = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_succ, p_fail], now_utc=_now())
    by_id = {e.pattern_id: e for e in res.evaluations}
    assert by_id[p_fail.pattern_id].interpretation_status == InterpretationStatus.WORKFLOW_REGRESSED
    assert by_id[p_succ.pattern_id].interpretation_status == InterpretationStatus.HISTORICAL_SUPERSEDED
    assert any(c.contradiction_type == ContradictionType.WORKFLOW_REGRESSION for c in by_id[p_fail.pattern_id].contradictions)


def test_mod10_comparisons_read_only_and_missing_memory_not_negative() -> None:
    auth = _auth()
    m_support = _mem(auth, content="User prefers pytest for testing", contextual_scope_unused=None) if False else _mem(auth, content="User prefers pytest for testing")
    m_outdated = _mem(auth, content="User prefers verbose replies", trust_tier=TrustTier.USER_INFERRED, updated_days_ago=40)
    m_conflict = _mem(auth, content="User prefers light theme in ui", trust_tier=TrustTier.USER_EXPLICIT)
    m_ctx = _mem(auth, content="User prefers spaces in frontend")

    p_support = _pattern(auth, statement="User prefers pytest for testing", contextual_scope="testing")
    p_shift = _pattern(auth, statement="I now prefer concise replies", contextual_scope="general")
    p_conflict = _pattern(auth, statement="User prefers dark theme in ui", contextual_scope="ui")
    p_ctx = _pattern(auth, statement="User prefers tabs in backend", contextual_scope="backend")
    p_novel = _pattern(auth, statement="User prefers uv package manager")

    gw = _SpyReadOnlyMemoryGateway(items=(m_support, m_outdated, m_conflict, m_ctx))
    res = PatternEvaluator().evaluate(
        auth_ctx=auth,
        patterns=[p_support, p_shift, p_conflict, p_ctx, p_novel],
        memory_gateway=gw,
        now_utc=_now(),
    )
    assert gw.propose_calls == 0 and gw.retire_calls == 0
    by_id = {e.pattern_id: e for e in res.evaluations}
    assert any(mc.relationship == MemoryRelationship.SUPPORTING for mc in by_id[p_support.pattern_id].memory_comparisons)
    assert any(mc.relationship == MemoryRelationship.OUTDATED for mc in by_id[p_shift.pattern_id].memory_comparisons)
    assert any(mc.relationship == MemoryRelationship.CONTRADICTING for mc in by_id[p_conflict.pattern_id].memory_comparisons)
    assert by_id[p_conflict.pattern_id].requires_clarification is True
    assert any(mc.relationship == MemoryRelationship.CONTEXT_COMPLEMENT for mc in by_id[p_ctx.pattern_id].memory_comparisons)
    # Missing memory for p_novel is NOT negative evidence
    assert by_id[p_novel.pattern_id].interpretation_status == InterpretationStatus.CONFIRMED_CURRENT


def test_authorization_fail_closed_shared_tenant_and_deleted_excluded() -> None:
    alice = _auth("user:alice")
    bob = MemoryAuthContext(tenant_id=alice.tenant_id, actor_user_id=uuid4(), actor_principal="user:bob")

    p_alice = _pattern(alice, statement="User prefers dark theme")
    p_bob = _pattern(bob, statement="User prefers light theme")

    # Gateway fail-closed -> memory_authz_failed_closed=True, no memory comparisons invented
    gw_fail = _SpyReadOnlyMemoryGateway(failed_closed=True)
    res_fail = PatternEvaluator().evaluate(auth_ctx=alice, patterns=[p_alice, p_bob], memory_gateway=gw_fail, now_utc=_now())
    assert res_fail.memory_authz_failed_closed is True
    assert res_fail.filtered_unauthorized_count == 1
    assert len(res_fail.evaluations) == 1

    # Pre-fetched bundle with mismatched auth_ctx fails closed
    bad_bundle = AuthorizedMemoryBundle(auth_ctx=bob, memories=(_mem(bob, content="User prefers light theme"),))
    res_bad_bundle = PatternEvaluator().evaluate(
        auth_ctx=alice, patterns=[p_alice], authorized_memory_bundle=bad_bundle, now_utc=_now()
    )
    assert res_bad_bundle.memory_authz_failed_closed is True

    # Shared tenant allowed; deleted, superseded, and other-user private memories excluded
    m_shared = _mem(bob, content="User prefers dark theme", visibility_scope=VisibilityScope.SHARED_TENANT)
    m_deleted = _mem(alice, content="User prefers light theme", deletion_state=DeletionState.COMPLETED)
    m_superseded = _mem(alice, content="User prefers light theme", recorded_to=_now())
    m_bob_priv = _mem(bob, content="User prefers light theme", visibility_scope=VisibilityScope.PRIVATE_USER)
    good_bundle = AuthorizedMemoryBundle(auth_ctx=alice, memories=(m_shared, m_deleted, m_superseded, m_bob_priv))
    res_good = PatternEvaluator().evaluate(
        auth_ctx=alice, patterns=[p_alice], authorized_memory_bundle=good_bundle, now_utc=_now()
    )
    assert len(res_good.evaluations[0].memory_comparisons) == 1
    assert res_good.evaluations[0].memory_comparisons[0].relationship == MemoryRelationship.SUPPORTING
    assert res_good.filtered_unauthorized_count == 3


def test_deterministic_evaluation_and_empty_input() -> None:
    auth = _auth()
    assert PatternEvaluator().evaluate(auth_ctx=auth, patterns=(), now_utc=_now()).evaluations == ()

    p1 = _pattern(auth, statement="User prefers pytest", start_days_ago=10, end_days_ago=1)
    p2 = _pattern(auth, statement="User prefers uv", start_days_ago=8, end_days_ago=2)
    r1 = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p1, p2], now_utc=_now())
    r2 = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p1, p2], now_utc=_now())
    assert r1 == r2
