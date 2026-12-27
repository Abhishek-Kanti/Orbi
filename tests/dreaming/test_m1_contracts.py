"""Milestone 1: Unit tests for MOD-11 Dreaming Engine contracts, ports, and MOD-10 compatibility."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from uuid import uuid4

import pytest

from orbi.modules.mod10_memory.models import (
    MemoryCandidateInput,
    MemoryCategory,
    MemorySearchResult,
    ResolutionOutcome,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    ConsolidationResult,
    Contradiction,
    ContradictionType,
    CycleState,
    CycleStorePort,
    DreamingCycle,
    Episode,
    EvidenceReference,
    Experience,
    ExperienceSourcePort,
    ExperienceSourceType,
    MemoryCandidate,
    MemoryGatewayPort,
    Pattern,
    PatternExtractorPort,
    PatternKind,
    Provenance,
    ScoreBreakdown,
)


def _now() -> datetime:
    return datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def _make_evidence(*, exp_id=None, ep_id=None, occurred_at=None) -> EvidenceReference:
    return EvidenceReference(
        experience_id=exp_id or uuid4(),
        episode_id=ep_id or uuid4(),
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        source_record_id="conv-1:turn-4",
        occurred_at=occurred_at or _now(),
        excerpt="User prefers concise bulleted summaries.",
        content_hash="sha256:abc123",
    )


def _make_provenance(*, cycle_id=None, exp_ids=None, ev_refs=None) -> Provenance:
    now = _now()
    e1 = uuid4()
    exp_tuple = tuple(exp_ids) if exp_ids is not None else (e1,)
    refs = tuple(ev_refs) if ev_refs is not None else (_make_evidence(exp_id=exp_tuple[0] if exp_tuple else e1, occurred_at=now),)
    return Provenance(
        cycle_id=cycle_id or uuid4(),
        source_experience_ids=exp_tuple,
        source_episode_ids=(uuid4(),),
        evidence_references=refs,
        source_types=(ExperienceSourceType.CONVERSATION_TURN,),
        earliest_observed_at=now - timedelta(hours=2),
        latest_observed_at=now,
        consolidation_timestamp=now,
        pattern_id=uuid4(),
    )


def test_experience_and_episode_validation_and_roundtrip() -> None:
    now = _now()
    exp = Experience(
        experience_id=uuid4(),
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal="user:alice",
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        source_record_id="conv-1:turn-1",
        occurred_at=now,
        summary="Asked for concise TypeScript diffs.",
        content_hash="sha256:111",
        visibility_scope=VisibilityScope.PRIVATE_USER,
        is_sensitive=False,
        trust_tier=TrustTier.USER_INFERRED,
        conversation_id=uuid4(),
        subject_entity_ids=("user:alice",),
    )
    exp_roundtrip = Experience.from_dict(json.loads(json.dumps(exp.to_dict())))
    assert exp_roundtrip == exp

    ep = Episode(
        episode_id=uuid4(),
        tenant_id=exp.tenant_id,
        actor_user_id=exp.actor_user_id,
        actor_principal=exp.actor_principal,
        title="TypeScript review session",
        summary="User reviewed TS diffs and asked for concise output.",
        experience_ids=(exp.experience_id,),
        started_at=now - timedelta(minutes=10),
        ended_at=now,
        subject_entity_ids=("user:alice",),
    )
    ep_roundtrip = Episode.from_dict(json.loads(json.dumps(ep.to_dict())))
    assert ep_roundtrip == ep

    with pytest.raises(ValueError, match="ended_at must be >= started_at"):
        Episode(
            episode_id=uuid4(),
            tenant_id=exp.tenant_id,
            actor_user_id=exp.actor_user_id,
            actor_principal="user:alice",
            title="Invalid",
            summary="Inverted window",
            experience_ids=(exp.experience_id,),
            started_at=now,
            ended_at=now - timedelta(seconds=1),
        )


def test_evidence_and_provenance_requirements() -> None:
    now = _now()
    # Naive datetime rejected
    with pytest.raises(ValueError, match="timezone-aware"):
        EvidenceReference(
            experience_id=uuid4(),
            source_type=ExperienceSourceType.TASK_EXECUTION,
            source_record_id="task-1",
            occurred_at=datetime(2026, 12, 25, 12, 0, 0),
        )

    # Empty source_record_id rejected
    with pytest.raises(ValueError, match="source_record_id"):
        EvidenceReference(
            experience_id=uuid4(),
            source_type=ExperienceSourceType.TASK_EXECUTION,
            source_record_id="   ",
            occurred_at=now,
        )

    # Overly long excerpt rejected (avoid copying raw conversation dumps)
    with pytest.raises(ValueError, match="<= 512"):
        EvidenceReference(
            experience_id=uuid4(),
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="conv-1:1",
            occurred_at=now,
            excerpt="x" * 513,
        )

    # Unredacted Tier-A secret rejected in excerpt
    with pytest.raises(ValueError, match="Tier-A secrets"):
        EvidenceReference(
            experience_id=uuid4(),
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="conv-1:2",
            occurred_at=now,
            excerpt="My key is sk-testsecretkey1234567890",
        )

    # Provenance requires non-empty experience IDs and evidence references
    with pytest.raises(ValueError, match="source_experience_ids"):
        _make_provenance(exp_ids=())

    with pytest.raises(ValueError, match="evidence_references"):
        _make_provenance(ev_refs=())

    # Evidence experience_id must be in source_experience_ids
    with pytest.raises(ValueError, match="source_experience_ids"):
        _make_provenance(exp_ids=(uuid4(),), ev_refs=(_make_evidence(exp_id=uuid4()),))


def test_confidence_importance_and_pattern_recurrence_boundaries() -> None:
    now = _now()
    with pytest.raises(ValueError, match="between 0.0 and 1.0"):
        ScoreBreakdown(
            importance=1.1,
            confidence=0.8,
            recency=0.9,
            recurrence_count=2,
            source_reliability=0.8,
        )
    with pytest.raises(ValueError, match="between 0.0 and 1.0"):
        ScoreBreakdown(
            importance=0.5,
            confidence=-0.01,
            recency=0.9,
            recurrence_count=2,
            source_reliability=0.8,
        )
    with pytest.raises(ValueError, match="recurrence_count must be >= 1"):
        ScoreBreakdown(
            importance=0.5,
            confidence=0.5,
            recency=0.9,
            recurrence_count=0,
            source_reliability=0.8,
        )

    ev = _make_evidence(occurred_at=now)
    single_obs_pattern = Pattern(
        pattern_id=uuid4(),
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        kind=PatternKind.PREFERENCE,
        statement="User mentioned preferring dark mode once.",
        supporting_experience_ids=(ev.experience_id,),
        supporting_episode_ids=(uuid4(),),
        evidence_references=(ev,),
        score=ScoreBreakdown(
            importance=0.4,
            confidence=0.5,
            recency=1.0,
            recurrence_count=1,
            source_reliability=0.7,
        ),
        first_observed_at=now,
        last_observed_at=now,
        category=MemoryCategory.PREFERENCE,
    )
    assert not single_obs_pattern.is_recurring
    assert Pattern.from_dict(json.loads(json.dumps(single_obs_pattern.to_dict()))) == single_obs_pattern


def test_candidate_operation_invariants_and_single_observation_guard() -> None:
    prov = _make_provenance()
    tenant_id = uuid4()
    user_id = uuid4()

    # CREATE cannot set target_memory_unit_id
    with pytest.raises(ValueError, match="CREATE candidate must not set target_memory_unit_id"):
        MemoryCandidate(
            candidate_id=uuid4(),
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal="user:alice",
            operation=CandidateOperation.CREATE,
            content="User works on Orbi.",
            summary="Works on Orbi",
            category=MemoryCategory.PROJECT,
            confidence=0.85,
            importance=0.8,
            provenance=prov,
            reason="Recurring project work across 3 episodes.",
            target_memory_unit_id=uuid4(),
            recurrence_count=3,
        )

    # UPDATE / ARCHIVE / EXPIRE require target_memory_unit_id
    for op in (CandidateOperation.UPDATE, CandidateOperation.ARCHIVE, CandidateOperation.EXPIRE):
        with pytest.raises(ValueError, match="requires target_memory_unit_id"):
            MemoryCandidate(
                candidate_id=uuid4(),
                tenant_id=tenant_id,
                actor_user_id=user_id,
                actor_principal="user:alice",
                operation=op,
                content="Obsolete preference",
                summary="Obsolete",
                category=MemoryCategory.PREFERENCE,
                confidence=0.8,
                importance=0.6,
                provenance=prov,
                reason="Superseded by newer behavior.",
                recurrence_count=2,
            )

    # MERGE requires target or >= 2 merged_memory_unit_ids
    with pytest.raises(ValueError, match="MERGE candidate requires"):
        MemoryCandidate(
            candidate_id=uuid4(),
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal="user:alice",
            operation=CandidateOperation.MERGE,
            content="Merged fact",
            summary="Merged",
            category=MemoryCategory.FACT,
            confidence=0.9,
            importance=0.7,
            provenance=prov,
            reason="Duplicate facts.",
            merged_memory_unit_ids=(uuid4(),),
            recurrence_count=2,
        )

    # Single unconfirmed observation cannot create a permanent PREFERENCE
    with pytest.raises(ValueError, match="single unconfirmed observation"):
        MemoryCandidate(
            candidate_id=uuid4(),
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal="user:alice",
            operation=CandidateOperation.CREATE,
            content="User prefers tea.",
            summary="Prefers tea",
            category=MemoryCategory.PREFERENCE,
            confidence=0.6,
            importance=0.5,
            provenance=prov,
            reason="Observed once.",
            explicit_user_confirmation=False,
            recurrence_count=1,
        )


def test_mod10_translation_compatibility() -> None:
    now = _now()
    prov = _make_provenance()
    tenant_id = uuid4()
    user_id = uuid4()

    # 1. Recurring CREATE translates to MemoryCandidateInput with CREATE hint and allow_auto_supersede=False
    cand_create = MemoryCandidate(
        candidate_id=uuid4(),
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal="user:alice",
        operation=CandidateOperation.CREATE,
        content="User prefers pytest with -ra.",
        summary="Prefers pytest -ra",
        category=MemoryCategory.PREFERENCE,
        confidence=0.88,
        importance=0.75,
        provenance=prov,
        reason="Observed across 3 coding episodes.",
        recurrence_count=3,
    )
    mod10_input = cand_create.to_mod10_candidate_input()
    assert isinstance(mod10_input, MemoryCandidateInput)
    assert mod10_input.proposed_outcome == ResolutionOutcome.CREATE
    assert mod10_input.allow_auto_supersede is False
    assert mod10_input.category == MemoryCategory.PREFERENCE.value
    assert mod10_input.source_provenance == f"dreaming:cycle:{prov.cycle_id}:cand:{cand_create.candidate_id}"

    # 1b. Multi-unit MERGE quarantines via NEEDS_CLARIFICATION (never auto-retires secondaries)
    primary_id = uuid4()
    secondary_id = uuid4()
    cand_merge = MemoryCandidate(
        candidate_id=uuid4(),
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal="user:alice",
        operation=CandidateOperation.MERGE,
        content="Consolidated project fact.",
        summary="Consolidated fact",
        category=MemoryCategory.PROJECT,
        confidence=0.85,
        importance=0.8,
        provenance=prov,
        reason="Two overlapping project notes.",
        target_memory_unit_id=primary_id,
        merged_memory_unit_ids=(primary_id, secondary_id),
        recurrence_count=2,
    )
    mod10_merge = cand_merge.to_mod10_candidate_input()
    assert mod10_merge.proposed_outcome == ResolutionOutcome.NEEDS_CLARIFICATION
    assert mod10_merge.allow_auto_supersede is False

    # 2. Contradictory UPDATE translates to NEEDS_CLARIFICATION hint
    target_id = uuid4()
    contradiction = Contradiction(
        contradiction_id=uuid4(),
        contradiction_type=ContradictionType.PREFERENCE_SHIFT,
        description="Conflicts with earlier preference for verbose output.",
        severity=0.8,
        detected_at=now,
        conflicting_memory_unit_id=target_id,
    )
    cand_conflict = MemoryCandidate(
        candidate_id=uuid4(),
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal="user:alice",
        operation=CandidateOperation.UPDATE,
        content="User now prefers concise output.",
        summary="Prefers concise output",
        category=MemoryCategory.PREFERENCE,
        confidence=0.78,
        importance=0.8,
        provenance=prov,
        reason="Recent episodes contradict stored verbose preference.",
        target_memory_unit_id=target_id,
        contradictions=(contradiction,),
        recurrence_count=2,
    )
    mod10_conflict = cand_conflict.to_mod10_candidate_input()
    assert mod10_conflict.proposed_outcome == ResolutionOutcome.NEEDS_CLARIFICATION
    assert mod10_conflict.target_memory_unit_id == target_id
    assert MemoryCandidate.from_dict(json.loads(json.dumps(cand_conflict.to_dict()))) == cand_conflict

    # 3. ARCHIVE / EXPIRE / REJECT cannot be translated to MemoryCandidateInput
    cand_archive = MemoryCandidate(
        candidate_id=uuid4(),
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal="user:alice",
        operation=CandidateOperation.ARCHIVE,
        content="Old project context",
        summary="Old project",
        category=MemoryCategory.PROJECT,
        confidence=0.9,
        importance=0.4,
        provenance=prov,
        reason="Project completed 90 days ago.",
        target_memory_unit_id=target_id,
        recurrence_count=2,
    )
    with pytest.raises(ValueError, match="cannot be translated"):
        cand_archive.to_mod10_candidate_input()


def test_cycle_state_transitions_and_consolidation_result_roundtrip() -> None:
    now = _now()
    cycle = DreamingCycle(
        cycle_id=uuid4(),
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal="user:alice",
        state=CycleState.PENDING,
        trigger="scheduled",
        window_start=now - timedelta(days=1),
        window_end=now,
        idempotency_key="dream:tenant:alice:2026-12-25",
        created_at=now,
        updated_at=now,
    )

    c1 = cycle.transition_to(CycleState.INITIALIZING, now_utc=now + timedelta(seconds=1))
    c2 = c1.transition_to(CycleState.INGESTING, now_utc=now + timedelta(seconds=2))
    c_fail = c2.transition_to(
        CycleState.FAILED,
        now_utc=now + timedelta(seconds=3),
        error_code="TRANSIENT_DB",
        error_message="connection reset",
    )
    assert c_fail.error_code == "TRANSIENT_DB"
    assert c_fail.checkpoint_stage == CycleState.INGESTING.value

    # Resumable recovery from FAILED directly back to failed stage
    c_retry = c_fail.transition_to(CycleState.INGESTING, now_utc=now + timedelta(seconds=4))
    assert c_retry.error_code is None

    # Invalid transition rejected
    with pytest.raises(ValueError, match="Invalid dreaming cycle transition"):
        cycle.transition_to(CycleState.COMPLETED)

    res = ConsolidationResult(
        candidate_id=uuid4(),
        cycle_id=cycle.cycle_id,
        operation=CandidateOperation.CREATE,
        status=ConsolidationOutcomeStatus.QUARANTINED_NEEDS_CLARIFICATION,
        processed_at=now,
        mod10_resolution_outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
        quarantined_candidate_id=uuid4(),
        reason="USER_INFERRED_CONFLICT",
    )
    assert ConsolidationResult.from_dict(json.loads(json.dumps(res.to_dict()))) == res

    completed = DreamingCycle(
        cycle_id=cycle.cycle_id,
        tenant_id=cycle.tenant_id,
        actor_user_id=cycle.actor_user_id,
        actor_principal=cycle.actor_principal,
        state=CycleState.COMPLETED,
        trigger=cycle.trigger,
        window_start=cycle.window_start,
        window_end=cycle.window_end,
        idempotency_key=cycle.idempotency_key,
        created_at=cycle.created_at,
        updated_at=now + timedelta(seconds=10),
        completed_at=now + timedelta(seconds=10),
        consolidation_results=(res,),
    )
    assert DreamingCycle.from_dict(json.loads(json.dumps(completed.to_dict()))) == completed


def test_port_protocols_are_runtime_checkable() -> None:
    class _FakeExpSource:
        def fetch_experiences(self, *, auth_ctx, window_start, window_end, include_sensitive=False, limit=500):
            return ()

    class _FakeMemGateway:
        def search_existing_memories(self, *, auth_ctx, query=None, subject_entity_ids=(), temporal_mode=TemporalQueryMode.CURRENT, limit=20):
            return MemorySearchResult(items=(), temporal_mode=temporal_mode)

        def propose_candidate(self, *, auth_ctx, candidate, idempotency_key):
            raise NotImplementedError

        def retire_memory(self, *, auth_ctx, candidate, idempotency_key):
            raise NotImplementedError

    from orbi.modules.mod11_dreaming import InMemoryCycleStore

    class _FakePatternExtractor:
        def discover_patterns(self, *, auth_ctx, episodes, existing_memories):
            return ()

    assert isinstance(_FakeExpSource(), ExperienceSourcePort)
    assert isinstance(_FakeMemGateway(), MemoryGatewayPort)
    assert isinstance(InMemoryCycleStore(), CycleStorePort)
    assert isinstance(_FakePatternExtractor(), PatternExtractorPort)
