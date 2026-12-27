"""Milestone 5: Unit & M1-M5 pipeline integration tests for Candidate Generation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemoryCategory,
    MemorySearchResult,
    MemoryUnit,
    ResolutionOrigin,
    ResolutionOutcome,
    DeletionState,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    AuthorizedMemoryBundle,
    CandidateBuilder,
    CandidateOperation,
    EpisodeFormer,
    EvaluationBatchResult,
    EvidenceReference,
    Experience,
    ExperienceSourceType,
    InterpretationStatus,
    MemoryComparison,
    MemoryRelationship,
    Pattern,
    PatternDiscoverer,
    PatternEvaluation,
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
    category: MemoryCategory = MemoryCategory.PREFERENCE,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    confidence: float = 0.85,
    recency: float = 0.95,
    recurrence_count: int = 3,
    start_days_ago: int = 10,
    end_days_ago: int = 1,
    contextual_scope: str | None = None,
    subject_entity_ids: tuple[str, ...] = (),
    sensitive: bool = False,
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
            excerpt=None if sensitive else statement[:120],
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
        category=category,
        trust_tier=trust_tier,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        contextual_scope=contextual_scope,
        subject_entity_ids=subject_entity_ids,
        is_sensitive=sensitive,
    )


def _mem(auth: MemoryAuthContext, *, content: str, trust_tier: TrustTier = TrustTier.USER_EXPLICIT) -> MemoryUnit:
    now = _now()
    ts = now - timedelta(days=20)
    return MemoryUnit(
        memory_unit_id=uuid4(),
        tenant_id=auth.tenant_id,
        created_by_user_id=auth.actor_user_id,
        owner_principal=auth.actor_principal,
        subject_entity_ids=(),
        visibility_scope=VisibilityScope.PRIVATE_USER,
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
        recorded_to=None,
        superseded_by=None,
        deletion_state=DeletionState.ACTIVE,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=ts,
        updated_at=ts,
    )


def test_new_memory_candidate_generation_and_provenance_and_dimensions() -> None:
    auth = _auth()
    cycle_id = uuid4()
    p = _pattern(auth, statement="I prefer concise bulleted summaries", confidence=0.88, recency=0.92)
    ev_res = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p], now_utc=_now())
    gen = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p], evaluation_result=ev_res, now_utc=_now()
    )
    assert len(gen.proposals) == 1
    cand = gen.proposals[0]
    assert cand.operation == CandidateOperation.CREATE
    assert cand.content == "User prefers concise bulleted summaries"
    assert cand.provenance.cycle_id == cycle_id
    assert cand.provenance.source_experience_ids == p.supporting_experience_ids
    assert cand.provenance.source_episode_ids == p.supporting_episode_ids
    assert cand.provenance.pattern_id == p.pattern_id
    # All 4 M4 dimensions preserved distinctly
    assert cand.pattern_existence_confidence == 0.88
    assert cand.interpretation_confidence is not None
    assert cand.current_preference_confidence is not None
    assert cand.recency == 0.92
    assert cand.to_mod10_candidate_input().proposed_outcome == ResolutionOutcome.CREATE


def test_existing_memory_update_and_merge_consolidation_and_redundant_rejection() -> None:
    auth = _auth()
    cycle_id = uuid4()
    m1 = _mem(auth, content="User prefers pytest", trust_tier=TrustTier.USER_INFERRED)
    m2 = _mem(auth, content="User prefers pytest for testing", trust_tier=TrustTier.USER_EXPLICIT)

    # 1. Outdated memory -> UPDATE
    p_upd = _pattern(auth, statement="I now prefer unittest for testing", contextual_scope="testing")
    ev_upd = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p_upd.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.88,
                recency=0.95,
                explanation="outdated_mem",
                memory_comparisons=(
                    MemoryComparison(
                        memory_unit_id=m1.memory_unit_id,
                        relationship=MemoryRelationship.OUTDATED,
                        description="Outdated",
                        confidence=0.85,
                    ),
                ),
                provenance_experience_ids=p_upd.supporting_experience_ids,
                provenance_episode_ids=p_upd.supporting_episode_ids,
                evidence_references=p_upd.evidence_references,
            ),
        )
    )
    res_upd = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_upd], evaluation_result=ev_upd, now_utc=_now()
    )
    assert res_upd.proposals[0].operation == CandidateOperation.UPDATE
    assert res_upd.proposals[0].target_memory_unit_id == m1.memory_unit_id

    # 2. Two supporting memories -> MERGE (quarantined in MOD-10 via NEEDS_CLARIFICATION)
    p_merge = _pattern(auth, statement="User prefers pytest for testing", trust_tier=TrustTier.USER_INFERRED)
    ev_merge = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p_merge.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.80,
                interpretation_confidence=0.80,
                current_preference_confidence=0.80,
                recency=0.90,
                explanation="merge_two",
                memory_comparisons=(
                    MemoryComparison(memory_unit_id=m1.memory_unit_id, relationship=MemoryRelationship.SUPPORTING, description="s1", confidence=0.8),
                    MemoryComparison(memory_unit_id=m2.memory_unit_id, relationship=MemoryRelationship.SUPPORTING, description="s2", confidence=0.8),
                ),
                provenance_experience_ids=p_merge.supporting_experience_ids,
                provenance_episode_ids=p_merge.supporting_episode_ids,
                evidence_references=p_merge.evidence_references,
            ),
        )
    )
    res_merge = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_merge], evaluation_result=ev_merge, now_utc=_now()
    )
    assert res_merge.proposals[0].operation == CandidateOperation.MERGE
    assert res_merge.proposals[0].merged_memory_unit_ids == (m1.memory_unit_id, m2.memory_unit_id)
    assert res_merge.proposals[0].to_mod10_candidate_input().proposed_outcome == ResolutionOutcome.NEEDS_CLARIFICATION

    # 3. Single supporting memory with low recurrence -> REJECT redundant
    p_red = _pattern(auth, statement="User prefers pytest", recurrence_count=2)
    ev_red = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p_red.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.7,
                interpretation_confidence=0.7,
                current_preference_confidence=0.7,
                recency=0.9,
                explanation="single_support",
                memory_comparisons=(
                    MemoryComparison(memory_unit_id=m2.memory_unit_id, relationship=MemoryRelationship.SUPPORTING, description="s", confidence=0.8),
                ),
                provenance_experience_ids=p_red.supporting_experience_ids,
                provenance_episode_ids=p_red.supporting_episode_ids,
                evidence_references=p_red.evidence_references,
            ),
        )
    )
    res_red = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_red], evaluation_result=ev_red, now_utc=_now()
    )
    assert res_red.proposals == ()
    assert res_red.rejected[0].operation == CandidateOperation.REJECT
    assert res_red.rejected[0].reason == "redundant_with_existing_memory"


def test_preference_shift_factual_correction_and_historical_preservation() -> None:
    auth = _auth()
    cycle_id = uuid4()
    p_old = _pattern(auth, statement="User preferred Python for backend", start_days_ago=120, end_days_ago=60, contextual_scope="backend")
    p_new = _pattern(auth, statement="I now prefer TypeScript for backend", start_days_ago=10, end_days_ago=1, contextual_scope="backend")
    ev_shift = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_old, p_new], now_utc=_now())
    res_shift = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_old, p_new], evaluation_result=ev_shift, now_utc=_now()
    )
    assert len(res_shift.proposals) == 1
    assert res_shift.proposals[0].operation == CandidateOperation.CREATE
    assert "TypeScript" in res_shift.proposals[0].content
    assert p_old.pattern_id in res_shift.proposals[0].historical_pattern_ids
    assert len(res_shift.rejected) == 1
    assert res_shift.rejected[0].superseded_by_pattern_id == p_new.pattern_id

    # Factual correction
    p_corr = _pattern(auth, statement="I never preferred Python, I actually prefer TypeScript", kind=PatternKind.REPEATED_CORRECTION, start_days_ago=2, end_days_ago=0)
    ev_corr = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_old, p_corr], now_utc=_now())
    res_corr = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_old, p_corr], evaluation_result=ev_corr, now_utc=_now()
    )
    assert len(res_corr.proposals) == 1
    assert "TypeScript" in res_corr.proposals[0].content
    assert p_old.pattern_id in res_corr.proposals[0].historical_pattern_ids


def test_context_dependent_ambiguous_temporary_and_insufficient_evidence() -> None:
    auth = _auth()
    cycle_id = uuid4()

    # Context-dependent -> both preserved as separate CREATEs
    p_auto = _pattern(auth, statement="User prefers Python for automation", contextual_scope="automation")
    p_fe = _pattern(auth, statement="User prefers TypeScript for frontend", contextual_scope="frontend")
    ev_ctx = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_auto, p_fe], now_utc=_now())
    res_ctx = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_auto, p_fe], evaluation_result=ev_ctx, now_utc=_now()
    )
    assert len(res_ctx.proposals) == 2

    # Ambiguous conflict (no existing memory) -> deferred (REJECT with requires_clarification=True)
    p_a = _pattern(auth, statement="User prefers Python", start_days_ago=10, end_days_ago=2)
    p_b = _pattern(auth, statement="User prefers TypeScript", start_days_ago=8, end_days_ago=1)
    ev_amb = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_a, p_b], now_utc=_now())
    res_amb = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_a, p_b], evaluation_result=ev_amb, now_utc=_now()
    )
    assert res_amb.proposals == ()
    assert all(c.requires_clarification for c in res_amb.rejected)

    # Temporary exception & insufficient evidence -> REJECT
    p_exc = _pattern(auth, statement="User asked for detailed explanation", trust_tier=TrustTier.USER_INFERRED, recurrence_count=1, start_days_ago=1, end_days_ago=0)
    p_main = _pattern(auth, statement="User prefers concise explanation", trust_tier=TrustTier.USER_EXPLICIT, recurrence_count=4, start_days_ago=20, end_days_ago=5)
    ev_exc = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_main, p_exc], now_utc=_now())
    res_exc = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_main, p_exc], evaluation_result=ev_exc, now_utc=_now()
    )
    assert len(res_exc.proposals) == 1
    assert res_exc.rejected[0].reason == "temporary_exception_not_promoted"

    p_low = _pattern(auth, statement="User might like rust", trust_tier=TrustTier.USER_INFERRED, confidence=0.30, recurrence_count=2)
    ev_low = PatternEvaluator().evaluate(auth_ctx=auth, patterns=[p_low], now_utc=_now())
    res_low = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_low], evaluation_result=ev_low, now_utc=_now()
    )
    assert res_low.proposals == ()
    assert res_low.rejected[0].operation == CandidateOperation.REJECT


def test_duplicate_prevention_authz_sensitivity_and_end_to_end_m2_to_m5() -> None:
    alice = _auth("user:alice")
    bob = _auth("user:bob")
    cycle_id = uuid4()
    now = _now()

    # Duplicate patterns in input -> deduplicated
    p1 = _pattern(alice, statement="User prefers uv")
    p2 = _pattern(alice, statement="User prefers uv")
    p_bob = _pattern(bob, statement="User prefers poetry")
    p_sens = _pattern(alice, statement="Recurring sensitive preference pattern", sensitive=True)

    ev_res = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p1.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="ok",
                provenance_experience_ids=p1.supporting_experience_ids,
                provenance_episode_ids=p1.supporting_episode_ids,
                evidence_references=p1.evidence_references,
            ),
            PatternEvaluation(
                pattern_id=p2.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="dup",
                provenance_experience_ids=p2.supporting_experience_ids,
                provenance_episode_ids=p2.supporting_episode_ids,
                evidence_references=p2.evidence_references,
            ),
            PatternEvaluation(
                pattern_id=p_bob.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="unauth",
                provenance_experience_ids=p_bob.supporting_experience_ids,
                provenance_episode_ids=p_bob.supporting_episode_ids,
                evidence_references=p_bob.evidence_references,
            ),
            PatternEvaluation(
                pattern_id=p_sens.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="sens",
                provenance_experience_ids=p_sens.supporting_experience_ids,
                provenance_episode_ids=p_sens.supporting_episode_ids,
                evidence_references=p_sens.evidence_references,
            ),
        )
    )
    gen1 = CandidateBuilder().build_candidates(
        auth_ctx=alice, cycle_id=cycle_id, patterns=[p1, p2, p_bob, p_sens], evaluation_result=ev_res, now_utc=now
    )
    gen2 = CandidateBuilder().build_candidates(
        auth_ctx=alice, cycle_id=cycle_id, patterns=[p1, p2, p_bob, p_sens], evaluation_result=ev_res, now_utc=now
    )
    assert gen1 == gen2  # Deterministic
    assert len(gen1.proposals) == 1
    assert gen1.deduplicated_count == 1
    assert gen1.filtered_unauthorized_count == 1
    assert gen1.filtered_sensitive_count == 1

    # End-to-end M2 -> M3 -> M4 -> M5 pipeline check
    exps = [
        Experience(
            experience_id=uuid4(),
            tenant_id=alice.tenant_id,
            actor_user_id=alice.actor_user_id,
            actor_principal=alice.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id=f"c:{i}",
            occurred_at=now - timedelta(days=5 - i),
            summary="I prefer pytest with -ra",
            content_hash="h_pytest_ra",
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        for i in range(3)
    ]
    ep_res = EpisodeFormer().form_episodes(exps, auth_ctx=alice)
    pat_res = PatternDiscoverer().discover_patterns(
        auth_ctx=alice, episodes=ep_res.episodes, experiences=exps, now_utc=now
    )
    eval_res = PatternEvaluator().evaluate(
        auth_ctx=alice,
        patterns=pat_res.patterns,
        authorized_memory_bundle=AuthorizedMemoryBundle(auth_ctx=alice, memories=()),
        now_utc=now,
    )
    cand_res = CandidateBuilder().build_candidates(
        auth_ctx=alice, cycle_id=cycle_id, patterns=pat_res.patterns, evaluation_result=eval_res, now_utc=now
    )
    assert len(cand_res.proposals) == 1
    assert cand_res.proposals[0].operation == CandidateOperation.CREATE
    assert cand_res.proposals[0].trust_tier == TrustTier.USER_EXPLICIT


def test_m51_fail_closed_on_mod10_authz_failure() -> None:
    auth = _auth()
    p = _pattern(auth, statement="User prefers pytest")
    ev_failed = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.9,
                interpretation_confidence=0.9,
                current_preference_confidence=0.9,
                recency=0.95,
                explanation="failed_closed",
                provenance_experience_ids=p.supporting_experience_ids,
                provenance_episode_ids=p.supporting_episode_ids,
                evidence_references=p.evidence_references,
            ),
        ),
        memory_authz_failed_closed=True,
        memory_authz_reason="OPENFGA_UNAVAILABLE",
    )
    gen = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=uuid4(), patterns=[p], evaluation_result=ev_failed, now_utc=_now()
    )
    assert gen.proposals == ()
    assert gen.rejected == ()
    assert gen.memory_authz_failed_closed is True
    assert gen.memory_authz_reason == "OPENFGA_UNAVAILABLE"


def test_m51_deduplication_respects_subject_entities_and_ordering() -> None:
    auth = _auth()
    cycle_id = uuid4()
    p_alpha = _pattern(auth, statement="User prefers Python", subject_entity_ids=("project:alpha",))
    p_beta = _pattern(auth, statement="User prefers Python", subject_entity_ids=("project:beta",))
    p_ab1 = _pattern(auth, statement="User prefers uv", subject_entity_ids=("project:beta", "project:alpha"))
    p_ab2 = _pattern(auth, statement="User prefers uv", subject_entity_ids=("project:alpha", "project:beta"))

    ev_res = PatternEvaluator().evaluate(
        auth_ctx=auth, patterns=[p_alpha, p_beta, p_ab1, p_ab2], now_utc=_now()
    )
    gen = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=cycle_id, patterns=[p_alpha, p_beta, p_ab1, p_ab2], evaluation_result=ev_res, now_utc=_now()
    )
    # p_alpha and p_beta retained separately; p_ab1 and p_ab2 deduplicated regardless of subject ordering
    assert len(gen.proposals) == 3
    assert gen.deduplicated_count == 1


def test_m51_explicit_is_sensitive_metadata_and_authz_boundaries() -> None:
    import json
    alice = _auth("user:alice")
    bob = _auth("user:bob")
    # Statement has NO "sensitive" keyword, but explicit is_sensitive=True
    p_sens = _pattern(alice, statement="Account routing number 998877", sensitive=True)
    p_bob = _pattern(bob, statement="Account routing number 112233", sensitive=True)

    # Serialization round-trip preserves is_sensitive
    p_roundtrip = Pattern.from_dict(json.loads(json.dumps(p_sens.to_dict())))
    assert p_roundtrip.is_sensitive is True

    ev_res = EvaluationBatchResult(
        evaluations=(
            PatternEvaluation(
                pattern_id=p_sens.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="ok",
                provenance_experience_ids=p_sens.supporting_experience_ids,
                provenance_episode_ids=p_sens.supporting_episode_ids,
                evidence_references=p_sens.evidence_references,
            ),
            PatternEvaluation(
                pattern_id=p_bob.pattern_id,
                interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                pattern_existence_confidence=0.85,
                interpretation_confidence=0.85,
                current_preference_confidence=0.85,
                recency=0.95,
                explanation="bob",
                provenance_experience_ids=p_bob.supporting_experience_ids,
                provenance_episode_ids=p_bob.supporting_episode_ids,
                evidence_references=p_bob.evidence_references,
            ),
        )
    )
    # include_sensitive=False filters p_sens and blocks p_bob
    gen_false = CandidateBuilder().build_candidates(
        auth_ctx=alice, cycle_id=uuid4(), patterns=[p_sens, p_bob], evaluation_result=ev_res, include_sensitive=False, now_utc=_now()
    )
    assert gen_false.proposals == ()
    assert gen_false.filtered_sensitive_count == 1
    assert gen_false.filtered_unauthorized_count == 1

    # include_sensitive=True STILL blocks unauthorized p_bob
    gen_true = CandidateBuilder().build_candidates(
        auth_ctx=alice, cycle_id=uuid4(), patterns=[p_sens, p_bob], evaluation_result=ev_res, include_sensitive=True, now_utc=_now()
    )
    assert len(gen_true.proposals) == 1
    assert gen_true.proposals[0].is_sensitive is True
    assert gen_true.filtered_unauthorized_count == 1


def test_m51_default_disables_standalone_archive_proposals() -> None:
    auth = _auth()
    m_old = _mem(auth, content="User preferred Python for backend")
    p_old = _pattern(auth, statement="User preferred Python for backend", start_days_ago=120, end_days_ago=60, contextual_scope="backend")
    p_new = _pattern(auth, statement="I now prefer TypeScript for backend", start_days_ago=10, end_days_ago=1, contextual_scope="backend")

    ev_res = PatternEvaluator().evaluate(
        auth_ctx=auth,
        patterns=[p_old, p_new],
        authorized_memory_bundle=AuthorizedMemoryBundle(auth_ctx=auth, memories=(m_old,)),
        now_utc=_now(),
    )
    # Default config: NO standalone ARCHIVE proposal generated for historical preference
    gen_default = CandidateBuilder().build_candidates(
        auth_ctx=auth, cycle_id=uuid4(), patterns=[p_old, p_new], evaluation_result=ev_res, now_utc=_now()
    )
    assert not any(c.operation == CandidateOperation.ARCHIVE for c in gen_default.proposals)
    assert any(
        c.operation == CandidateOperation.UPDATE
        and c.target_memory_unit_id == m_old.memory_unit_id
        and "TypeScript" in c.content
        for c in gen_default.proposals
    )

    # Explicitly enabling archive proposes ARCHIVE (never mutating MOD-10)
    from orbi.modules.mod11_dreaming import CandidateBuilderConfig
    gen_arch = CandidateBuilder(CandidateBuilderConfig(propose_archive_for_outdated_memories=True)).build_candidates(
        auth_ctx=auth, cycle_id=uuid4(), patterns=[p_old, p_new], evaluation_result=ev_res, now_utc=_now()
    )
    assert any(c.operation == CandidateOperation.ARCHIVE and c.target_memory_unit_id == m_old.memory_unit_id for c in gen_arch.proposals)
