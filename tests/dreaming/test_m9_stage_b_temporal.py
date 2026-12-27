"""Tests for MOD-11 M9 Stage B: Temporal Intelligence & Pattern Stability (M9.3)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, MemoryCategory, TrustTier
from orbi.modules.mod11_dreaming import (
    DEFAULT_CATEGORY_HALF_LIFE_DAYS,
    CandidateBuilder,
    CandidateBuilderConfig,
    CandidateOperation,
    Contradiction,
    ContradictionType,
    EvaluationBatchResult,
    EvidenceReference,
    ExperienceSourceType,
    InterpretationStatus,
    LearningQualityEvaluator,
    Pattern,
    PatternEvaluation,
    PatternKind,
    ScoreBreakdown,
    TemporalClassification,
    TemporalStabilityAnalyzer,
    build_full_golden_dataset,
    build_temporal_golden_dataset,
    compute_half_life_decay,
)

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m9b:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m9b:user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal="user:m9b")


def _make_pattern(
    key: str,
    *,
    hours_ago_list: tuple[float, ...],
    category: MemoryCategory = MemoryCategory.PREFERENCE,
    trust_tier: TrustTier = TrustTier.USER_INFERRED,
    kind: PatternKind = PatternKind.PREFERENCE,
    confidence: float = 0.65,
    contradictions: tuple[Contradiction, ...] = (),
) -> Pattern:
    sorted_hours = sorted(hours_ago_list, reverse=True)
    refs = []
    exp_ids = []
    ep_ids = []
    for i, h in enumerate(sorted_hours):
        eid = uuid5(NAMESPACE_URL, f"m9b:{key}:exp:{i}")
        epid = uuid5(NAMESPACE_URL, f"m9b:{key}:ep:{i}")
        exp_ids.append(eid)
        ep_ids.append(epid)
        refs.append(
            EvidenceReference(
                experience_id=eid,
                source_type=ExperienceSourceType.CONVERSATION_TURN,
                source_record_id=f"{key}-{i}",
                occurred_at=_NOW - timedelta(hours=h),
                episode_id=epid,
            )
        )
    first_at = refs[0].occurred_at
    last_at = refs[-1].occurred_at
    return Pattern(
        pattern_id=uuid5(NAMESPACE_URL, f"m9b:{key}:pat"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        kind=kind,
        statement="User prefers concise bullet summaries.",
        supporting_experience_ids=tuple(exp_ids),
        supporting_episode_ids=tuple(ep_ids),
        evidence_references=tuple(refs),
        score=ScoreBreakdown(
            importance=0.7,
            confidence=confidence,
            recency=0.8,
            recurrence_count=len(ep_ids),
            source_reliability=0.7,
        ),
        first_observed_at=first_at,
        last_observed_at=last_at,
        category=category,
        trust_tier=trust_tier,
        contradictions=contradictions,
    )


def test_half_life_decay_and_category_defaults() -> None:
    assert DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.PREFERENCE] == 90.0
    assert DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.CONSTRAINT] == 90.0
    assert DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.PROJECT] == 30.0
    assert DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.WORK] == 30.0
    assert DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.EVENT] == 7.0

    assert compute_half_life_decay(0.0, 90.0) == 1.0
    assert compute_half_life_decay(90.0, 90.0) == 0.5
    assert compute_half_life_decay(180.0, 90.0) == 0.25
    assert compute_half_life_decay(7.0, 7.0) == 0.5
    assert compute_half_life_decay(14.0, 7.0) == 0.25

    with pytest.raises(ValueError):
        compute_half_life_decay(10.0, 0.0)


def test_burstiness_regularity_and_dispersion_distinguish_burst_from_routine() -> None:
    analyzer = TemporalStabilityAnalyzer()

    # 4 observations in 4 hours on a single day -> burst
    burst_pat = _make_pattern("burst", hours_ago_list=(6.0, 4.5, 3.0, 2.0))
    burst_prof = analyzer.analyze_pattern(burst_pat, now_utc=_NOW)
    assert burst_prof.burstiness == 1.0
    assert burst_prof.evidence_concentration == 1.0
    assert burst_prof.temporal_dispersion < 0.05
    assert burst_prof.classification == TemporalClassification.SHORT_LIVED_BURST

    # 4 observations spaced exactly 7 days apart -> recurring routine / durable preference
    routine_pat = _make_pattern(
        "routine",
        hours_ago_list=(528.0, 360.0, 192.0, 24.0),
        category=MemoryCategory.WORK,
        kind=PatternKind.WORKFLOW_SUCCESS,
    )
    routine_prof = analyzer.analyze_pattern(routine_pat, now_utc=_NOW)
    assert routine_prof.burstiness < 0.2
    assert routine_prof.regularity == 1.0
    assert routine_prof.temporal_dispersion > 0.8
    assert routine_prof.window_stability == 1.0
    assert routine_prof.observation_frequency_per_week > 1.0
    assert routine_prof.classification == TemporalClassification.RECURRING_ROUTINE


def test_category_aware_decay_and_classifications() -> None:
    analyzer = TemporalStabilityAnalyzer()

    # Insufficient data (single inferred observation)
    insuff_pat = _make_pattern("insuff", hours_ago_list=(12.0,), trust_tier=TrustTier.USER_INFERRED)
    assert analyzer.analyze_pattern(insuff_pat, now_utc=_NOW).classification == TemporalClassification.INSUFFICIENT_DATA

    # One-off explicit observation
    one_off_pat = _make_pattern("oneoff", hours_ago_list=(12.0,), trust_tier=TrustTier.USER_EXPLICIT)
    assert analyzer.analyze_pattern(one_off_pat, now_utc=_NOW).classification == TemporalClassification.ONE_OFF

    # EVENT at 20 days ago -> age > 2 * 7d half-life -> STALE
    stale_event = _make_pattern(
        "stale_event",
        hours_ago_list=(528.0, 480.0),
        category=MemoryCategory.EVENT,
    )
    event_prof = analyzer.analyze_pattern(stale_event, now_utc=_NOW)
    assert event_prof.category_recency < 0.25
    assert event_prof.classification == TemporalClassification.STALE

    # PREFERENCE at same 20 days ago -> age < 90d half-life -> still healthy recency & STABLE_PATTERN
    pref_same_age = _make_pattern(
        "pref_20d",
        hours_ago_list=(600.0, 480.0),
        category=MemoryCategory.PREFERENCE,
    )
    pref_prof = analyzer.analyze_pattern(pref_same_age, now_utc=_NOW)
    assert pref_prof.category_recency > 0.8
    assert pref_prof.classification == TemporalClassification.STABLE_PATTERN

    # Contradicted pattern -> AMBIGUOUS
    contr = Contradiction(
        contradiction_id=uuid5(NAMESPACE_URL, "m9b:contr"),
        contradiction_type=ContradictionType.DIRECT_CONFLICT,
        description="Conflicting verbosity",
        severity=0.8,
        detected_at=_NOW,
        conflicting_pattern_id=uuid5(NAMESPACE_URL, "m9b:other"),
    )
    ambig_pat = _make_pattern("ambig", hours_ago_list=(240.0, 24.0), contradictions=(contr,))
    assert analyzer.analyze_pattern(ambig_pat, now_utc=_NOW).classification == TemporalClassification.AMBIGUOUS


def test_candidate_builder_temporal_gating_respects_explicit_and_rejects_stale_burst_event() -> None:
    builder = CandidateBuilder()
    cycle_id = uuid5(NAMESPACE_URL, "m9b:cycle")

    def _eval_for(p: Pattern) -> EvaluationBatchResult:
        return EvaluationBatchResult(
            evaluations=(
                PatternEvaluation(
                    pattern_id=p.pattern_id,
                    interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
                    pattern_existence_confidence=p.score.confidence,
                    interpretation_confidence=0.8,
                    current_preference_confidence=0.75,
                    recency=p.score.recency,
                    explanation="test",
                    provenance_experience_ids=p.supporting_experience_ids,
                    provenance_episode_ids=p.supporting_episode_ids,
                    evidence_references=p.evidence_references,
                ),
            )
        )

    # 1. Stale unreinforced inferred pattern (75 days old) -> REJECT
    old_inferred = _make_pattern("old_inf", hours_ago_list=(1850.0, 1800.0), trust_tier=TrustTier.USER_INFERRED)
    res_old = builder.build_candidates(
        auth_ctx=_AUTH,
        cycle_id=cycle_id,
        patterns=(old_inferred,),
        evaluation_result=_eval_for(old_inferred),
        now_utc=_NOW,
    )
    assert len(res_old.proposals) == 0
    assert len(res_old.rejected) == 1
    assert res_old.rejected[0].reason == "low_temporal_recency_unreinforced"

    # 2. Explicit user statement at same 75 days -> preserved (not silently rejected)
    old_explicit = _make_pattern("old_exp", hours_ago_list=(1850.0, 1800.0), trust_tier=TrustTier.USER_EXPLICIT)
    res_exp = builder.build_candidates(
        auth_ctx=_AUTH,
        cycle_id=cycle_id,
        patterns=(old_explicit,),
        evaluation_result=_eval_for(old_explicit),
        now_utc=_NOW,
    )
    assert len(res_exp.proposals) == 1
    assert res_exp.proposals[0].operation == CandidateOperation.CREATE

    # 3. Short-lived inferred burst -> REJECT
    burst = _make_pattern("burst_cb", hours_ago_list=(6.0, 4.0, 2.0), trust_tier=TrustTier.USER_INFERRED)
    res_burst = builder.build_candidates(
        auth_ctx=_AUTH,
        cycle_id=cycle_id,
        patterns=(burst,),
        evaluation_result=_eval_for(burst),
        now_utc=_NOW,
    )
    assert len(res_burst.proposals) == 0
    assert res_burst.rejected[0].reason == "short_lived_burst_insufficient_spread"

    # 4. Transient stale EVENT -> REJECT
    stale_ev = _make_pattern("ev_stale", hours_ago_list=(528.0, 480.0), category=MemoryCategory.EVENT, trust_tier=TrustTier.USER_EXPLICIT)
    res_ev = builder.build_candidates(
        auth_ctx=_AUTH,
        cycle_id=cycle_id,
        patterns=(stale_ev,),
        evaluation_result=_eval_for(stale_ev),
        now_utc=_NOW,
    )
    assert len(res_ev.proposals) == 0
    assert res_ev.rejected[0].reason == "transient_event_not_promoted"


def test_temporal_analyzer_is_deterministic() -> None:
    analyzer = TemporalStabilityAnalyzer()
    pat = _make_pattern("det", hours_ago_list=(360.0, 180.0, 24.0))
    assert analyzer.analyze_pattern(pat, now_utc=_NOW) == analyzer.analyze_pattern(pat, now_utc=_NOW)


def test_extended_temporal_golden_benchmark_passes() -> None:
    temporal_scenarios = build_temporal_golden_dataset()
    assert len(temporal_scenarios) == 10

    full_scenarios = build_full_golden_dataset()
    assert len(full_scenarios) == 22

    evaluator = LearningQualityEvaluator()
    report = evaluator.evaluate_golden_dataset(full_scenarios, evaluated_at=_NOW)
    assert report.total_scenarios == 22
    assert report.failed_scenarios == 0, f"Failed: {[(r.scenario_id, r.failure_reasons) for r in report.scenario_results if not r.passed]}"
    assert report.passed_scenarios == 22
    assert report.candidate_precision == 1.0
    assert report.candidate_recall == 1.0
    assert report.false_positive_inference_rate == 0.0
    assert report.temporal_classification_accuracy == 1.0
    assert report.mean_persistence_score is not None and 0.0 < report.mean_persistence_score <= 1.0
