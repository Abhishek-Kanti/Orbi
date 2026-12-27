"""Tests for MOD-11 M9 Stage A: Learning Quality Evaluation Harness (M9.1)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, TrustTier
from orbi.modules.mod11_dreaming import (
    CandidateBuilder,
    CandidateGenerationResult,
    CandidateOperation,
    ContradictionType,
    EvaluationBatchResult,
    ExpectedCandidateSpec,
    Experience,
    ExperienceSourceType,
    GoldenScenario,
    LearningQualityEvaluator,
    MetricCategory,
    ProposalReviewRecord,
    ReviewDecisionState,
    SubmissionState,
    build_golden_dataset,
)

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)


def test_golden_dataset_covers_all_12_required_categories_and_passes() -> None:
    scenarios = build_golden_dataset()
    assert len(scenarios) == 12
    categories = {s.category for s in scenarios}
    assert categories == {
        "repeated_stable_preference",
        "one_off_observation",
        "duplicate_experiences",
        "temporary_behavioral_pattern",
        "durable_behavioral_pattern",
        "factual_correction",
        "preference_shift",
        "direct_contradiction",
        "context_dependent_preferences",
        "insufficient_evidence",
        "ambiguous_evidence",
        "outdated_observations",
    }

    evaluator = LearningQualityEvaluator()
    report = evaluator.evaluate_golden_dataset(scenarios, evaluated_at=_NOW)

    assert report.mode == "golden_benchmark"
    assert report.total_scenarios == 12
    assert report.failed_scenarios == 0, f"Failed scenarios: {[(r.scenario_id, r.failure_reasons) for r in report.scenario_results if not r.passed]}"
    assert report.passed_scenarios == 12
    assert report.candidate_precision == 1.0
    assert report.candidate_recall == 1.0
    assert report.false_positive_inference_rate == 0.0
    assert report.contradiction_recall == 1.0
    assert report.contradiction_precision is not None and 0.0 < report.contradiction_precision <= 1.0
    assert report.contradiction_f1 is not None and 0.0 < report.contradiction_f1 <= 1.0
    assert report.duplicate_detection_effectiveness == 1.0
    assert report.evidence_sufficiency_rate == 1.0

    # Synthetic labels must never claim empirical calibration
    for dim in ("pattern_existence_confidence", "interpretation_confidence", "current_preference_confidence"):
        dim_eval = report.confidence_evaluations[dim]
        assert dim_eval.supports_calibration is True
        assert dim_eval.is_empirical_calibration is False
        assert dim_eval.label_source == "synthetic_ground_truth"

    # Recency is a temporal decay signal, not a probability
    recency_eval = report.confidence_evaluations["recency"]
    assert recency_eval.supports_calibration is False
    assert recency_eval.ece is None


def test_benchmark_execution_is_deterministic() -> None:
    scenarios = build_golden_dataset()
    evaluator = LearningQualityEvaluator()
    r1 = evaluator.evaluate_golden_dataset(scenarios, evaluated_at=_NOW)
    r2 = evaluator.evaluate_golden_dataset(scenarios, evaluated_at=_NOW)
    assert r1 == r2


def test_empty_dataset_and_empty_bins_handled_cleanly() -> None:
    evaluator = LearningQualityEvaluator()
    empty_report = evaluator.evaluate_golden_dataset((), evaluated_at=_NOW)
    assert empty_report.total_scenarios == 0
    assert empty_report.passed_scenarios == 0
    assert empty_report.candidate_precision is None
    assert empty_report.candidate_recall is None
    assert empty_report.contradiction_f1 is None
    assert empty_report.false_positive_inference_rate is None

    # ECE on empty samples
    empty_ece = evaluator.compute_ece_for_samples(
        (),
        dimension="pattern_existence_confidence",
        label_source="none",
        num_bins=5,
    )
    assert empty_ece.total_samples == 0
    assert empty_ece.ece is None
    assert empty_ece.brier_score is None
    assert empty_ece.is_empirical_calibration is False
    assert len(empty_ece.bins) == 5
    assert all(b.sample_count == 0 and b.avg_confidence is None for b in empty_ece.bins)


def test_ece_math_with_sparse_and_boundary_bins() -> None:
    evaluator = LearningQualityEvaluator()
    # 2 samples in bin 0 ([0.0, 0.2)): conf=0.1, label=0.0; conf=0.1, label=0.0 -> gap=0.1
    # 1 sample in bin 4 ([0.8, 1.0]): conf=1.0, label=1.0 -> gap=0.0
    # Bins 1, 2, 3 are empty.
    # Weighted ECE = (2/3)*0.1 + (1/3)*0.0 = 0.0667
    res = evaluator.compute_ece_for_samples(
        [(0.1, 0.0), (0.1, 0.0), (1.0, 1.0)],
        dimension="interpretation_confidence",
        label_source="user_review_outcome",
        num_bins=5,
    )
    assert res.total_samples == 3
    assert res.is_empirical_calibration is True
    assert res.ece == pytest.approx(0.0667, abs=1e-4)
    assert res.bins[0].sample_count == 2
    assert res.bins[1].sample_count == 0
    assert res.bins[2].sample_count == 0
    assert res.bins[3].sample_count == 0
    assert res.bins[4].sample_count == 1
    assert res.bins[4].calibration_gap == 0.0


def test_regression_detection_flags_false_positive_and_missing_candidate() -> None:
    tenant_id = uuid5(NAMESPACE_URL, "orbi:m9:reg:tenant")
    user_id = uuid5(NAMESPACE_URL, "orbi:m9:reg:user")
    auth_ctx = MemoryAuthContext(tenant_id=tenant_id, actor_user_id=user_id, actor_principal="user:reg")

    # Scenario expects no promotion, but we feed 2 explicit episodes -> triggers FP regression
    reg_scenario = GoldenScenario(
        scenario_id="reg_fp",
        title="Regression FP check",
        category="one_off_observation",
        rationale="Should detect unexpected promotion as a regression.",
        auth_ctx=auth_ctx,
        evaluation_now=_NOW,
        experiences=(
            Experience(
                experience_id=uuid5(NAMESPACE_URL, "reg:e1"),
                tenant_id=tenant_id,
                actor_user_id=user_id,
                actor_principal="user:reg",
                source_type=ExperienceSourceType.CONVERSATION_TURN,
                source_record_id="r1",
                occurred_at=_NOW - timedelta(days=2),
                summary="I prefer concise responses.",
                content_hash="h1",
                trust_tier=TrustTier.USER_EXPLICIT,
            ),
            Experience(
                experience_id=uuid5(NAMESPACE_URL, "reg:e2"),
                tenant_id=tenant_id,
                actor_user_id=user_id,
                actor_principal="user:reg",
                source_type=ExperienceSourceType.CONVERSATION_TURN,
                source_record_id="r2",
                occurred_at=_NOW - timedelta(days=1),
                summary="I prefer concise responses.",
                content_hash="h1",
                trust_tier=TrustTier.USER_EXPLICIT,
            ),
        ),
        expected_no_promotion=True,
    )
    missing_scenario = GoldenScenario(
        scenario_id="reg_fn",
        title="Regression FN check",
        category="repeated_stable_preference",
        rationale="Should detect missing expected candidate.",
        auth_ctx=auth_ctx,
        evaluation_now=_NOW,
        experiences=(),
        expected_candidates=(
            ExpectedCandidateSpec(
                expected_operation=CandidateOperation.CREATE,
                content_keywords=("nonexistent",),
            ),
        ),
    )

    evaluator = LearningQualityEvaluator()
    report = evaluator.evaluate_golden_dataset((reg_scenario, missing_scenario), evaluated_at=_NOW)
    assert report.passed_scenarios == 0
    assert report.failed_scenarios == 2
    assert report.failed_scenario_ids == ("reg_fp", "reg_fn")
    assert report.false_positive_inference_rate == 1.0
    assert report.candidate_recall == 0.0


def test_online_telemetry_isolation_and_metric_categorization() -> None:
    evaluator = LearningQualityEvaluator()
    report = evaluator.evaluate_pipeline_outputs(
        candidate_results=(CandidateGenerationResult(proposals=(), rejected=()),),
        evaluation_results=(EvaluationBatchResult(evaluations=()),),
        review_records=(),
        evaluated_at=_NOW,
    )
    assert report.mode == "online_telemetry"
    assert report.candidate_recall is None
    assert report.approval_rate is None
    assert report.confidence_evaluations["current_preference_confidence"].label_source == "none"

    by_name = {m.name: m for m in report.metric_definitions}
    assert by_name["candidate_precision"].category == MetricCategory.DIRECTLY_MEASURABLE
    assert by_name["candidate_rejection_ratio"].category == MetricCategory.PROXY
    assert by_name["approval_rate"].category == MetricCategory.REQUIRES_USER_FEEDBACK
