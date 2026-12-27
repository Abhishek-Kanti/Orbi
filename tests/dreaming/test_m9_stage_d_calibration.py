"""Tests for MOD-11 M9 Stage D: Confidence Calibration (M9.4)."""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, MemoryCategory, TrustTier
from orbi.modules.mod11_dreaming import (
    CalibrationLeakageError,
    CalibrationSample,
    CandidateOperation,
    ConfidenceCalibrator,
    ConfidenceDimension,
    CorrectionKind,
    EvidenceReference,
    ExperienceSourceType,
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackSource,
    FeedbackType,
    LabelProvenance,
    LearningQualityEvaluator,
    MemoryCandidate,
    Provenance,
    TemporalClassification,
    build_all_golden_datasets,
    build_calibration_samples_benchmark,
    compute_claim_content_hash,
    extract_calibration_samples_from_feedback,
)

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m9d:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m9d:user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal="user:m9d")


def _cand(idx: int, *, pe: float = 0.75, interp: float = 0.80, cur: float = 0.70) -> MemoryCandidate:
    cid = uuid5(NAMESPACE_URL, f"m9d:cand:{idx}")
    eid1 = uuid5(NAMESPACE_URL, f"m9d:exp:{idx}:1")
    eid2 = uuid5(NAMESPACE_URL, f"m9d:exp:{idx}:2")
    return MemoryCandidate(
        candidate_id=cid,
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        operation=CandidateOperation.CREATE,
        content=f"User prefers option {idx}.",
        summary=f"User prefers option {idx}.",
        category=MemoryCategory.PREFERENCE,
        confidence=cur,
        importance=0.7,
        provenance=Provenance(
            cycle_id=uuid5(NAMESPACE_URL, "m9d:cyc"),
            source_experience_ids=(eid1, eid2),
            source_episode_ids=(uuid5(NAMESPACE_URL, f"m9d:ep:{idx}"),),
            evidence_references=(
                EvidenceReference(
                    experience_id=eid1,
                    source_type=ExperienceSourceType.CONVERSATION_TURN,
                    source_record_id=f"r-{idx}-1",
                    occurred_at=_NOW,
                ),
                EvidenceReference(
                    experience_id=eid2,
                    source_type=ExperienceSourceType.CONVERSATION_TURN,
                    source_record_id=f"r-{idx}-2",
                    occurred_at=_NOW,
                ),
            ),
            source_types=(ExperienceSourceType.CONVERSATION_TURN,),
            earliest_observed_at=_NOW,
            latest_observed_at=_NOW,
            consolidation_timestamp=_NOW,
        ),
        reason="test",
        recurrence_count=2,
        pattern_existence_confidence=pe,
        interpretation_confidence=interp,
        current_preference_confidence=cur,
        recency=0.95,
    )


def test_dimension_separation_and_recency_excluded() -> None:
    samples = build_calibration_samples_benchmark()
    evaluator = LearningQualityEvaluator()
    diag = evaluator.evaluate_calibration_diagnostics(samples)

    assert set(diag.keys()) == {
        "pattern_existence_confidence",
        "interpretation_confidence",
        "current_preference_confidence",
    }
    assert "recency" not in diag
    assert diag["pattern_existence_confidence"].is_sufficient_sample is True
    assert diag["pattern_existence_confidence"].eligible_samples == 30
    assert diag["interpretation_confidence"].eligible_samples == 22
    assert diag["current_preference_confidence"].eligible_samples == 20


def test_sparse_insufficient_data_and_empty_bins_handled_safely() -> None:
    calibrator = ConfidenceCalibrator(num_bins=5, min_samples_required=20)
    few_samples = tuple(
        CalibrationSample(
            sample_id=f"s-{i}",
            tenant_id=_TENANT,
            actor_user_id=_USER,
            dimension=ConfidenceDimension.PATTERN_EXISTENCE,
            predicted_confidence=0.85,
            outcome_label=1.0,
            label_provenance=LabelProvenance.EXPLICIT_USER_CONFIRMATION,
            trust_tier=TrustTier.USER_EXPLICIT,
            evidence_sufficient=True,
            split="train",
        )
        for i in range(5)
    )

    diag = calibrator.evaluate_dimension(
        dimension=ConfidenceDimension.PATTERN_EXISTENCE,
        samples=few_samples,
    )
    assert diag.status == "insufficient_data"
    assert diag.is_sufficient_sample is False
    assert diag.eligible_samples == 5
    assert sum(1 for b in diag.bins if b.sample_count == 0) == 4

    model = calibrator.fit_calibrator(
        dimension=ConfidenceDimension.PATTERN_EXISTENCE,
        train_samples=few_samples,
        fitted_at=_NOW,
    )
    assert model.is_active is False
    res = model.calibrate(0.85)
    assert res.raw_confidence == 0.85
    assert res.calibrated_confidence == 0.85
    assert res.was_adjusted is False


def test_split_leakage_prevention_and_bounded_monotonic_calibrator() -> None:
    samples = build_calibration_samples_benchmark()
    calibrator = ConfidenceCalibrator(num_bins=5, min_samples_required=20, min_bin_samples=3, max_delta=0.15)

    # Passing eval-split samples to fit_calibrator must raise CalibrationLeakageError
    with pytest.raises(CalibrationLeakageError):
        calibrator.fit_calibrator(
            dimension=ConfidenceDimension.PATTERN_EXISTENCE,
            train_samples=samples,  # contains split="eval"
        )

    train_only = tuple(s for s in samples if s.split == "train")
    model = calibrator.fit_calibrator(
        dimension=ConfidenceDimension.INTERPRETATION,
        train_samples=train_only,
        fitted_at=_NOW,
    )
    assert model.is_active is True
    assert model.train_sample_count == 22

    # Overconfident 0.85 (observed 0.50) is adjusted downward, capped at max_delta=0.15
    adj = model.calibrate(0.85)
    assert adj.raw_confidence == 0.85
    assert adj.calibrated_confidence == 0.70
    assert adj.was_adjusted is True
    assert 0.0 <= adj.calibrated_confidence <= 1.0

    # Empty bin falls back to raw score
    empty_bin_res = model.calibrate(0.10)
    assert empty_bin_res.calibrated_confidence == 0.10
    assert empty_bin_res.was_adjusted is False

    # Deterministic
    assert model.calibrate(0.85) == model.calibrate(0.85)


def test_feedback_extraction_dedup_supersession_isolation_and_rejection_semantics() -> None:
    c1 = _cand(1)
    c2 = _cand(2)
    other_tenant = uuid5(NAMESPACE_URL, "other_t")
    events = (
        # Rejection on c1: must NOT label PATTERN_EXISTENCE as 0.0
        FeedbackEvent(
            feedback_id=uuid5(NAMESPACE_URL, "m9d:f1"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            proposal_id=c1.candidate_id,
            feedback_type=FeedbackType.REJECTED,
            feedback_source=FeedbackSource.M8_PROPOSAL_REVIEW,
            occurred_at=_NOW,
            idempotency_key="k1",
            proposal_snapshot_hash="h1",
            category=MemoryCategory.PREFERENCE,
            content_hash=compute_claim_content_hash(c1.content),
        ),
        # Superseded event on c2 -> excluded
        FeedbackEvent(
            feedback_id=uuid5(NAMESPACE_URL, "m9d:f2_old"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            proposal_id=c2.candidate_id,
            feedback_type=FeedbackType.APPROVED,
            feedback_source=FeedbackSource.M8_PROPOSAL_REVIEW,
            occurred_at=_NOW,
            idempotency_key="k2_old",
            proposal_snapshot_hash="h2",
            category=MemoryCategory.PREFERENCE,
            content_hash=compute_claim_content_hash(c2.content),
            lifecycle_status=FeedbackLifecycleStatus.SUPERSEDED,
        ),
        # Active post-approval correction on c2 -> negative for INTERPRETATION & CURRENT_PREFERENCE, excluded for PATTERN_EXISTENCE
        FeedbackEvent(
            feedback_id=uuid5(NAMESPACE_URL, "m9d:f2_new"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            proposal_id=c2.candidate_id,
            feedback_type=FeedbackType.POST_APPROVAL_CORRECTION,
            feedback_source=FeedbackSource.USER_EXPLICIT_FEEDBACK,
            occurred_at=_NOW,
            idempotency_key="k2_new",
            proposal_snapshot_hash="h2",
            category=MemoryCategory.PREFERENCE,
            content_hash=compute_claim_content_hash(c2.content),
            corrected_value="other",
            correction_kind=CorrectionKind.INCORRECT_INTERPRETATION,
        ),
        # Cross-tenant feedback -> isolated
        FeedbackEvent(
            feedback_id=uuid5(NAMESPACE_URL, "m9d:f_other"),
            tenant_id=other_tenant,
            actor_user_id=_USER,
            actor_principal="user:other",
            proposal_id=c1.candidate_id,
            feedback_type=FeedbackType.APPROVED,
            feedback_source=FeedbackSource.M8_PROPOSAL_REVIEW,
            occurred_at=_NOW,
            idempotency_key="k_other",
            proposal_snapshot_hash="h1",
            category=MemoryCategory.PREFERENCE,
            content_hash=compute_claim_content_hash(c1.content),
        ),
    )

    samples = extract_calibration_samples_from_feedback(
        auth_ctx=_AUTH,
        candidates=(c1, c2),
        feedback_events=events,
        temporal_by_candidate={c2.candidate_id: TemporalClassification.DURABLE_PREFERENCE},
    )
    by_id = {s.sample_id: s for s in samples}
    # c1 rejection does not disprove pattern existence
    assert by_id[f"{c1.candidate_id}:pattern_existence_confidence"].is_eligible is False
    assert (
        by_id[f"{c1.candidate_id}:pattern_existence_confidence"].excluded_reason
        == "rejection_does_not_disprove_pattern_existence"
    )
    # c2 post-approval correction gives 0.0 for interpretation and current_preference, excluded for pattern_existence
    assert by_id[f"{c2.candidate_id}:interpretation_confidence"].outcome_label == 0.0
    assert by_id[f"{c2.candidate_id}:current_preference_confidence"].outcome_label == 0.0
    assert by_id[f"{c2.candidate_id}:pattern_existence_confidence"].is_eligible is False
    assert by_id[f"{c2.candidate_id}:interpretation_confidence"].temporal_classification == TemporalClassification.DURABLE_PREFERENCE


def test_stratified_diagnostics_and_existing_40_benchmark_intact() -> None:
    samples = build_calibration_samples_benchmark()
    diag = LearningQualityEvaluator().evaluate_calibration_diagnostics(samples)
    pe = diag["pattern_existence_confidence"]
    assert "user_explicit" in pe.by_trust_tier
    assert "user_inferred" in pe.by_trust_tier
    assert "sufficient" in pe.by_evidence_sufficiency
    assert "short_lived_burst" in pe.by_temporal_class
    assert "synthetic_benchmark" in pe.by_label_provenance

    # Verify M9-A/B/C 40-scenario benchmark remains 100% green
    report = LearningQualityEvaluator().evaluate_golden_dataset(build_all_golden_datasets(), evaluated_at=_NOW)
    assert report.total_scenarios == 40
    assert report.passed_scenarios == 40
    assert report.failed_scenarios == 0
