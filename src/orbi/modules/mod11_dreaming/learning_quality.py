"""MOD-11 M9.1: Deterministic Learning Quality Evaluation Harness.

Measures Dreaming's discovery, evaluation, contradiction-handling, and candidate-generation
quality using deterministic golden datasets and read-only pipeline telemetry.

This module is strictly evaluation-only: it never mutates MOD-10 memories, never submits
proposals, and never alters production confidence scores or thresholds.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import MemoryAuthContext, MemoryUnit, TrustTier
from orbi.modules.mod11_dreaming.calibration import (
    CalibrationSample,
    ConfidenceCalibrator,
    ConfidenceDimension,
    DimensionCalibrationDiagnostics,
    LabelProvenance,
    extract_calibration_samples_from_feedback,
)
from orbi.modules.mod11_dreaming.candidate_builder import (
    CandidateBuilder,
    CandidateBuilderConfig,
    CandidateGenerationResult,
)
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    ContradictionType,
    EvaluationBatchResult,
    Experience,
    InterpretationStatus,
    MemoryCandidate,
    PatternEvaluation,
)
from orbi.modules.mod11_dreaming.episode_former import EpisodeFormationConfig, EpisodeFormer
from orbi.modules.mod11_dreaming.evaluator import (
    AuthorizedMemoryBundle,
    EvaluatorConfig,
    PatternEvaluator,
)
from orbi.modules.mod11_dreaming.feedback import (
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackSignalKind,
    FeedbackType,
)
from orbi.modules.mod11_dreaming.pattern_discoverer import (
    PatternDiscoverer,
    PatternDiscoveryConfig,
)
from orbi.modules.mod11_dreaming.review_service import ProposalReviewRecord, ReviewDecisionState
from orbi.modules.mod11_dreaming.temporal import (
    TemporalClassification,
    TemporalStabilityAnalyzer,
)


class MetricCategory(StrEnum):
    """Epistemic classification of a learning-quality metric."""

    DIRECTLY_MEASURABLE = "directly_measurable"
    PROXY = "proxy"
    REQUIRES_USER_FEEDBACK = "requires_user_feedback"
    REQUIRES_MANUAL_GROUND_TRUTH = "requires_manual_ground_truth"


@dataclass(frozen=True)
class MetricDefinition:
    """Self-documenting metadata describing a metric's formula and limitations."""

    name: str
    category: MetricCategory
    description: str
    formula: str
    limitation: str


@dataclass(frozen=True)
class ConfidenceBinStats:
    """Calibration statistics for a single equal-width confidence bin."""

    bin_index: int
    lower_bound: float
    upper_bound: float
    sample_count: int
    avg_confidence: float | None
    empirical_accuracy: float | None
    calibration_gap: float | None


@dataclass(frozen=True)
class ConfidenceDimensionEvaluation:
    """Independent evaluation of a single M4 confidence/recency dimension."""

    dimension: str
    supports_calibration: bool
    label_source: str  # "synthetic_ground_truth" | "user_review_outcome" | "none"
    is_empirical_calibration: bool
    total_samples: int
    ece: float | None
    brier_score: float | None
    bins: tuple[ConfidenceBinStats, ...]
    notes: str


@dataclass(frozen=True)
class ExpectedCandidateSpec:
    """Expected positive candidate outcome for a deterministic golden scenario."""

    expected_operation: CandidateOperation
    content_keywords: tuple[str, ...]
    expected_status: InterpretationStatus | None = None
    expected_requires_clarification: bool | None = None


@dataclass(frozen=True)
class ExpectedContradictionSpec:
    """Expected contradiction outcome for a deterministic golden scenario."""

    contradiction_type: ContradictionType
    description_keywords: tuple[str, ...] = ()


@dataclass(frozen=True)
class GoldenScenario:
    """Deterministic, self-contained evaluation scenario with explicit ground-truth rationale."""

    scenario_id: str
    title: str
    category: str
    rationale: str
    auth_ctx: MemoryAuthContext
    evaluation_now: datetime
    experiences: tuple[Experience, ...]
    existing_memories: tuple[MemoryUnit, ...] = ()
    expected_candidates: tuple[ExpectedCandidateSpec, ...] = ()
    expected_no_promotion: bool = False
    expected_contradictions: tuple[ExpectedContradictionSpec, ...] = ()
    expected_duplicate_count: int = 0
    expected_pattern_exists: bool | None = None
    expected_interpretation_status: InterpretationStatus | None = None
    expected_is_current: bool | None = None
    expected_temporal_classification: TemporalClassification | None = None
    feedback_events: tuple[FeedbackEvent, ...] = ()
    expected_feedback_signal: FeedbackSignalKind | None = None
    include_sensitive: bool = False


@dataclass(frozen=True)
class ScenarioEvaluationResult:
    """Detailed per-scenario outcome for regression diagnosis."""

    scenario_id: str
    title: str
    category: str
    passed: bool
    failure_reasons: tuple[str, ...]
    episode_count: int
    pattern_count: int
    proposal_count: int
    rejected_count: int
    detected_duplicates: int
    tp_candidates: int
    fp_candidates: int
    fn_candidates: int
    tp_contradictions: int
    fp_contradictions: int
    fn_contradictions: int
    evidence_sufficient_proposals: int
    total_proposals_evaluated: int
    confidence_samples: tuple[dict[str, Any], ...] = ()
    temporal_classification_matches: int = 0
    temporal_classification_total: int = 0
    persistence_scores: tuple[float, ...] = ()
    feedback_signal_matches: int = 0
    feedback_signal_total: int = 0


@dataclass(frozen=True)
class LearningQualityReport:
    """Comprehensive M9.1 learning-quality evaluation report."""

    evaluated_at: datetime
    mode: str  # "golden_benchmark" | "online_telemetry"
    total_scenarios: int
    passed_scenarios: int
    failed_scenarios: int
    failed_scenario_ids: tuple[str, ...]
    # Directly measurable metrics (None when denominator is 0 or ground truth absent)
    candidate_precision: float | None
    candidate_recall: float | None
    false_positive_inference_rate: float | None
    contradiction_precision: float | None
    contradiction_recall: float | None
    contradiction_f1: float | None
    duplicate_detection_effectiveness: float | None
    evidence_sufficiency_rate: float | None
    # Proxy metrics (computable without ground truth)
    candidate_rejection_ratio: float | None
    clarification_rate: float | None
    ambiguous_conflict_rate: float | None
    # Feedback-dependent metrics (None unless ProposalReviewRecords are supplied)
    approval_rate: float | None
    rejection_rate: float | None
    post_approval_correction_rate: float | None
    candidate_stability_rate: float | None
    # Per-dimension confidence evaluation
    confidence_evaluations: dict[str, ConfidenceDimensionEvaluation]
    sample_counts: dict[str, int]
    metric_definitions: tuple[MetricDefinition, ...]
    scenario_results: tuple[ScenarioEvaluationResult, ...] = ()
    temporal_classification_accuracy: float | None = None
    mean_persistence_score: float | None = None
    correction_rate: float | None = None
    feedback_coverage: float | None = None
    feedback_attribution_accuracy: float | None = None
    feedback_label_source: str = "none"
    calibration_diagnostics: dict[str, DimensionCalibrationDiagnostics] | None = None
    ground_truth_disclaimer: str = (
        "Synthetic golden-dataset labels measure deterministic pipeline behaviour, not real-world "
        "user-learning accuracy or empirical calibration."
    )


METRIC_DEFINITIONS: tuple[MetricDefinition, ...] = (
    MetricDefinition(
        name="candidate_precision",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Fraction of proposed candidates matching expected ground-truth candidates.",
        formula="TP / (TP + FP)",
        limitation="Requires labeled ground truth; unavailable on unlabeled production cycles.",
    ),
    MetricDefinition(
        name="candidate_recall",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Fraction of expected ground-truth candidates successfully proposed.",
        formula="TP / (TP + FN)",
        limitation="Requires manual ground truth to know missed patterns in real interactions.",
    ),
    MetricDefinition(
        name="false_positive_inference_rate",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Fraction of negative-expectation scenarios that produced an actionable proposal.",
        formula="FP_negative_scenarios / total_negative_scenarios",
        limitation="Requires labeled negative scenarios or manual review.",
    ),
    MetricDefinition(
        name="contradiction_f1",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Harmonic mean of contradiction precision and recall by ContradictionType.",
        formula="2 * P_c * R_c / (P_c + R_c)",
        limitation="Requires labeled contradiction expectations.",
    ),
    MetricDefinition(
        name="duplicate_detection_effectiveness",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Ratio of detected duplicate experiences to expected duplicates.",
        formula="min(1.0, detected_duplicates / expected_duplicates)",
        limitation="Requires scenarios with known duplicate counts.",
    ),
    MetricDefinition(
        name="evidence_sufficiency_rate",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Fraction of proposals backed by >= 2 experiences or explicit user confirmation.",
        formula="sufficient_proposals / total_proposals",
        limitation="Measures structural sufficiency, not semantic truth.",
    ),
    MetricDefinition(
        name="expected_calibration_error",
        category=MetricCategory.DIRECTLY_MEASURABLE,
        description="Weighted absolute gap between bin average confidence and outcome accuracy.",
        formula="sum((n_b / N) * |acc_b - conf_b|)",
        limitation="Empirical calibration requires real user review outcomes; synthetic labels are non-empirical.",
    ),
    MetricDefinition(
        name="candidate_rejection_ratio",
        category=MetricCategory.PROXY,
        description="Share of evaluated candidates filtered out as REJECT by CandidateBuilder.",
        formula="rejected / (proposals + rejected)",
        limitation="Proxy for selectivity; high rejection can indicate noisy discovery or strict thresholds.",
    ),
    MetricDefinition(
        name="clarification_rate",
        category=MetricCategory.PROXY,
        description="Share of evaluations/proposals flagged with requires_clarification=True.",
        formula="clarification_flagged / total_evaluations",
        limitation="Proxy for ambiguity; does not measure whether clarification was justified.",
    ),
    MetricDefinition(
        name="approval_rate",
        category=MetricCategory.REQUIRES_USER_FEEDBACK,
        description="Share of reviewed proposals approved by the user.",
        formula="approved_reviews / (approved_reviews + rejected_reviews)",
        limitation="Requires M8 ProposalReviewRecord decisions.",
    ),
    MetricDefinition(
        name="candidate_stability_rate",
        category=MetricCategory.REQUIRES_USER_FEEDBACK,
        description="Share of approved proposals not later invalidated by factual corrections.",
        formula="1 - (post_approval_corrections / approved_reviews)",
        limitation="Requires longitudinal user feedback after approval.",
    ),
)


def _safe_div(num: float, den: float) -> float | None:
    if den <= 0:
        return None
    return round(num / den, 4)


def _candidate_matches_spec(cand: MemoryCandidate, spec: ExpectedCandidateSpec) -> bool:
    if cand.operation != spec.expected_operation:
        return False
    haystack = f"{cand.content} {cand.summary}".lower()
    if not all(kw.lower() in haystack for kw in spec.content_keywords):
        return False
    if spec.expected_status is not None and cand.interpretation_status != spec.expected_status:
        return False
    if (
        spec.expected_requires_clarification is not None
        and cand.requires_clarification != spec.expected_requires_clarification
    ):
        return False
    return True


def _extract_detected_contradictions(
    eval_batch: EvaluationBatchResult,
) -> list[tuple[ContradictionType, str]]:
    found: list[tuple[ContradictionType, str]] = []
    for ev in eval_batch.evaluations:
        for c in ev.contradictions:
            found.append((c.contradiction_type, c.description))
        for mc in ev.memory_comparisons:
            if mc.contradiction_type is not None:
                found.append((mc.contradiction_type, mc.description))
    return found


def _contradiction_matches_spec(
    detected: tuple[ContradictionType, str],
    spec: ExpectedContradictionSpec,
) -> bool:
    ctype, desc = detected
    if ctype != spec.contradiction_type:
        return False
    if spec.description_keywords:
        lower = desc.lower()
        return all(kw.lower() in lower for kw in spec.description_keywords)
    return True


def _is_evidence_sufficient(cand: MemoryCandidate) -> bool:
    has_multi_exp = len(cand.provenance.source_experience_ids) >= 2
    is_explicit = cand.explicit_user_confirmation or cand.trust_tier in (
        TrustTier.USER_EXPLICIT,
        TrustTier.SYSTEM_VERIFIED,
    )
    return has_multi_exp or is_explicit


class LearningQualityEvaluator:
    """Deterministic evaluator for MOD-11 Dreaming learning quality (M9.1)."""

    def __init__(
        self,
        *,
        episode_config: EpisodeFormationConfig | None = None,
        discovery_config: PatternDiscoveryConfig | None = None,
        evaluator_config: EvaluatorConfig | None = None,
        candidate_config: CandidateBuilderConfig | None = None,
    ) -> None:
        self._episode_former = EpisodeFormer(episode_config)
        self._pattern_discoverer = PatternDiscoverer(discovery_config)
        self._pattern_evaluator = PatternEvaluator(evaluator_config)
        self._candidate_builder = CandidateBuilder(candidate_config)
        self._temporal_analyzer = TemporalStabilityAnalyzer()
        self._calibrator = ConfidenceCalibrator()

    def evaluate_calibration_diagnostics(
        self,
        samples: Sequence[CalibrationSample],
        *,
        auth_ctx: MemoryAuthContext | None = None,
    ) -> dict[str, DimensionCalibrationDiagnostics]:
        """Evaluate all 3 confidence dimensions independently using ``ConfidenceCalibrator``."""
        return {
            dim.value: self._calibrator.evaluate_dimension(
                dimension=dim,
                samples=samples,
                auth_ctx=auth_ctx,
            )
            for dim in ConfidenceDimension
        }

    @staticmethod
    def compute_ece_for_samples(
        samples: Sequence[tuple[float, float]],
        *,
        dimension: str,
        label_source: str,
        supports_calibration: bool = True,
        num_bins: int = 5,
        notes: str = "",
    ) -> ConfidenceDimensionEvaluation:
        """Compute equal-width binned ECE and Brier score, handling empty bins safely."""
        if num_bins < 1:
            raise ValueError("num_bins must be >= 1")

        bin_width = 1.0 / num_bins
        buckets: list[list[tuple[float, float]]] = [[] for _ in range(num_bins)]
        for conf, label in samples:
            if not (0.0 <= conf <= 1.0):
                raise ValueError(f"Confidence {conf} out of [0.0, 1.0]")
            if not (0.0 <= label <= 1.0):
                raise ValueError(f"Label {label} out of [0.0, 1.0]")
            idx = min(num_bins - 1, int(conf / bin_width))
            buckets[idx].append((conf, label))

        bin_stats: list[ConfidenceBinStats] = []
        total = len(samples)
        ece_acc = 0.0
        brier_acc = 0.0

        for idx, items in enumerate(buckets):
            lo = round(idx * bin_width, 4)
            hi = round((idx + 1) * bin_width, 4)
            cnt = len(items)
            if cnt == 0:
                bin_stats.append(
                    ConfidenceBinStats(
                        bin_index=idx,
                        lower_bound=lo,
                        upper_bound=hi,
                        sample_count=0,
                        avg_confidence=None,
                        empirical_accuracy=None,
                        calibration_gap=None,
                    )
                )
                continue

            avg_conf = sum(c for c, _ in items) / cnt
            emp_acc = sum(y for _, y in items) / cnt
            gap = abs(emp_acc - avg_conf)
            ece_acc += (cnt / total) * gap
            brier_acc += sum((c - y) ** 2 for c, y in items)
            bin_stats.append(
                ConfidenceBinStats(
                    bin_index=idx,
                    lower_bound=lo,
                    upper_bound=hi,
                    sample_count=cnt,
                    avg_confidence=round(avg_conf, 4),
                    empirical_accuracy=round(emp_acc, 4),
                    calibration_gap=round(gap, 4),
                )
            )

        ece = round(ece_acc, 4) if (supports_calibration and total > 0) else None
        brier = round(brier_acc / total, 4) if (supports_calibration and total > 0) else None
        is_empirical = supports_calibration and total > 0 and label_source == "user_review_outcome"

        return ConfidenceDimensionEvaluation(
            dimension=dimension,
            supports_calibration=supports_calibration,
            label_source=label_source,
            is_empirical_calibration=is_empirical,
            total_samples=total,
            ece=ece,
            brier_score=brier,
            bins=tuple(bin_stats),
            notes=notes,
        )

    def evaluate_scenario(self, scenario: GoldenScenario) -> ScenarioEvaluationResult:
        """Run M2->M5 deterministically in-memory on one ``GoldenScenario`` without side effects."""
        ep_res = self._episode_former.form_episodes(
            scenario.experiences,
            auth_ctx=scenario.auth_ctx,
            include_sensitive=scenario.include_sensitive,
        )
        pat_res = self._pattern_discoverer.discover_patterns(
            auth_ctx=scenario.auth_ctx,
            episodes=ep_res.episodes,
            experiences=scenario.experiences,
            existing_memories=scenario.existing_memories,
            include_sensitive=scenario.include_sensitive,
            now_utc=scenario.evaluation_now,
        )
        bundle = AuthorizedMemoryBundle(
            auth_ctx=scenario.auth_ctx,
            memories=scenario.existing_memories,
            verified_by="m9_golden_benchmark",
        )
        eval_res = self._pattern_evaluator.evaluate(
            auth_ctx=scenario.auth_ctx,
            patterns=pat_res.patterns,
            authorized_memory_bundle=bundle,
            include_sensitive=scenario.include_sensitive,
            now_utc=scenario.evaluation_now,
        )
        cycle_id = uuid5(NAMESPACE_URL, f"orbi:dreaming:m9:eval:{scenario.scenario_id}")
        cand_res = self._candidate_builder.build_candidates(
            auth_ctx=scenario.auth_ctx,
            cycle_id=cycle_id,
            patterns=pat_res.patterns,
            evaluation_result=eval_res,
            include_sensitive=scenario.include_sensitive,
            feedback_events=scenario.feedback_events,
            now_utc=scenario.evaluation_now,
        )

        failures: list[str] = []

        # Match candidates against expected specs
        tp_cand = 0
        fp_cand = 0
        fn_cand = 0
        matched_proposal_indices: set[int] = set()

        if scenario.expected_no_promotion:
            fp_cand = len(cand_res.proposals)
            if fp_cand > 0:
                ops = [f"{p.operation.value}:{p.content[:40]}" for p in cand_res.proposals]
                failures.append(f"expected_no_promotion violated; got proposals={ops}")
        else:
            for spec in scenario.expected_candidates:
                matched_idx = None
                for idx, cand in enumerate(cand_res.proposals):
                    if idx in matched_proposal_indices:
                        continue
                    if _candidate_matches_spec(cand, spec):
                        matched_idx = idx
                        break
                if matched_idx is not None:
                    matched_proposal_indices.add(matched_idx)
                    tp_cand += 1
                else:
                    fn_cand += 1
                    failures.append(
                        f"missing expected {spec.expected_operation.value} candidate with keywords={spec.content_keywords}"
                    )
            fp_cand = len(cand_res.proposals) - len(matched_proposal_indices)
            if fp_cand > 0 and scenario.expected_candidates:
                unmatched = [
                    f"{c.operation.value}:{c.content[:40]}"
                    for i, c in enumerate(cand_res.proposals)
                    if i not in matched_proposal_indices
                ]
                failures.append(f"unexpected extra proposals={unmatched}")

        # Match contradictions
        detected_contradictions = _extract_detected_contradictions(eval_res)
        tp_contr = 0
        matched_contr_indices: set[int] = set()
        for cspec in scenario.expected_contradictions:
            matched_idx = None
            for idx, det in enumerate(detected_contradictions):
                if idx in matched_contr_indices:
                    continue
                if _contradiction_matches_spec(det, cspec):
                    matched_idx = idx
                    break
            if matched_idx is not None:
                matched_contr_indices.add(matched_idx)
                tp_contr += 1
            else:
                failures.append(
                    f"missing expected contradiction {cspec.contradiction_type.value}"
                )
        fn_contr = len(scenario.expected_contradictions) - tp_contr
        fp_contr = len(detected_contradictions) - len(matched_contr_indices)

        detected_dups = ep_res.duplicate_experiences_detected + pat_res.duplicate_evidence_ignored
        if scenario.expected_duplicate_count > 0 and detected_dups < scenario.expected_duplicate_count:
            failures.append(
                f"expected >= {scenario.expected_duplicate_count} duplicates, detected={detected_dups}"
            )

        sufficient = sum(1 for p in cand_res.proposals if _is_evidence_sufficient(p))

        # M9.3 temporal stability evaluation
        t_profiles = [
            self._temporal_analyzer.analyze_pattern(p, now_utc=scenario.evaluation_now)
            for p in pat_res.patterns
        ]
        persistence_scores = tuple(tp.persistence_score for tp in t_profiles)
        t_matches = 0
        t_total = 0
        if scenario.expected_temporal_classification is not None:
            t_total = 1
            if any(tp.classification == scenario.expected_temporal_classification for tp in t_profiles):
                t_matches = 1
            else:
                got = [tp.classification.value for tp in t_profiles]
                failures.append(
                    f"expected temporal classification {scenario.expected_temporal_classification.value}, got={got}"
                )

        # Collect per-evaluation confidence samples for ECE
        conf_samples: list[dict[str, Any]] = []
        for ev in eval_res.evaluations:
            sample: dict[str, Any] = {
                "pattern_existence_confidence": ev.pattern_existence_confidence,
                "interpretation_confidence": ev.interpretation_confidence,
                "current_preference_confidence": ev.current_preference_confidence,
                "recency": ev.recency,
            }
            if scenario.expected_pattern_exists is not None:
                sample["label_existence"] = 1.0 if scenario.expected_pattern_exists else 0.0
            if scenario.expected_interpretation_status is not None:
                sample["label_interpretation"] = (
                    1.0 if ev.interpretation_status == scenario.expected_interpretation_status else 0.0
                )
            if scenario.expected_is_current is not None:
                sample["label_current"] = 1.0 if scenario.expected_is_current else 0.0
            conf_samples.append(sample)

        fb_matches = 0
        fb_total = 0
        if scenario.expected_feedback_signal is not None:
            fb_total = 1
            if any(inf.signal_kind == scenario.expected_feedback_signal for inf in cand_res.feedback_influences):
                fb_matches = 1
            else:
                got_fb = [inf.signal_kind.value for inf in cand_res.feedback_influences]
                failures.append(
                    f"expected feedback signal {scenario.expected_feedback_signal.value}, got={got_fb}"
                )

        return ScenarioEvaluationResult(
            scenario_id=scenario.scenario_id,
            title=scenario.title,
            category=scenario.category,
            passed=len(failures) == 0,
            failure_reasons=tuple(failures),
            episode_count=len(ep_res.episodes),
            pattern_count=len(pat_res.patterns),
            proposal_count=len(cand_res.proposals),
            rejected_count=len(cand_res.rejected),
            detected_duplicates=detected_dups,
            tp_candidates=tp_cand,
            fp_candidates=fp_cand,
            fn_candidates=fn_cand,
            tp_contradictions=tp_contr,
            fp_contradictions=fp_contr,
            fn_contradictions=fn_contr,
            evidence_sufficient_proposals=sufficient,
            total_proposals_evaluated=len(cand_res.proposals),
            confidence_samples=tuple(conf_samples),
            temporal_classification_matches=t_matches,
            temporal_classification_total=t_total,
            persistence_scores=persistence_scores,
            feedback_signal_matches=fb_matches,
            feedback_signal_total=fb_total,
        )

    def evaluate_golden_dataset(
        self,
        scenarios: Sequence[GoldenScenario],
        *,
        num_bins: int = 5,
        evaluated_at: datetime | None = None,
    ) -> LearningQualityReport:
        """Execute all deterministic ``GoldenScenario``s and aggregate quality metrics."""
        ts = evaluated_at or datetime.now(timezone.utc)
        results = tuple(self.evaluate_scenario(s) for s in scenarios)

        passed = sum(1 for r in results if r.passed)
        failed_ids = tuple(r.scenario_id for r in results if not r.passed)

        tp_c = sum(r.tp_candidates for r in results)
        fp_c = sum(r.fp_candidates for r in results)
        fn_c = sum(r.fn_candidates for r in results)

        neg_scenarios = [s for s in scenarios if s.expected_no_promotion]
        neg_fps = sum(
            r.fp_candidates
            for s, r in zip(scenarios, results, strict=True)
            if s.expected_no_promotion and r.fp_candidates > 0
        )

        tp_x = sum(r.tp_contradictions for r in results)
        fp_x = sum(r.fp_contradictions for r in results)
        fn_x = sum(r.fn_contradictions for r in results)

        c_prec = _safe_div(tp_c, tp_c + fp_c)
        c_rec = _safe_div(tp_c, tp_c + fn_c)
        fp_rate = _safe_div(neg_fps, len(neg_scenarios))

        x_prec = _safe_div(tp_x, tp_x + fp_x)
        x_rec = _safe_div(tp_x, tp_x + fn_x)
        x_f1 = (
            round(2 * x_prec * x_rec / (x_prec + x_rec), 4)
            if (x_prec is not None and x_rec is not None and (x_prec + x_rec) > 0)
            else None
        )

        expected_dups = sum(s.expected_duplicate_count for s in scenarios)
        detected_dups = sum(
            min(r.detected_duplicates, s.expected_duplicate_count)
            for s, r in zip(scenarios, results, strict=True)
            if s.expected_duplicate_count > 0
        )
        dup_eff = _safe_div(detected_dups, expected_dups)

        total_props = sum(r.total_proposals_evaluated for r in results)
        total_rej = sum(r.rejected_count for r in results)
        suff_props = sum(r.evidence_sufficient_proposals for r in results)

        # Build per-dimension confidence evaluations
        dim_specs = (
            ("pattern_existence_confidence", "label_existence", True, "Evaluated against expected_pattern_exists (synthetic)."),
            ("interpretation_confidence", "label_interpretation", True, "Evaluated against expected_interpretation_status (synthetic)."),
            ("current_preference_confidence", "label_current", True, "Evaluated against expected_is_current (synthetic)."),
            ("recency", "label_current", False, "Temporal decay signal, not a probability; ECE not applicable."),
        )
        conf_evals: dict[str, ConfidenceDimensionEvaluation] = {}
        for dim, label_key, supports_cal, notes in dim_specs:
            samples: list[tuple[float, float]] = []
            for r in results:
                for row in r.confidence_samples:
                    if label_key in row:
                        samples.append((float(row[dim]), float(row[label_key])))
            conf_evals[dim] = self.compute_ece_for_samples(
                samples,
                dimension=dim,
                label_source="synthetic_ground_truth" if samples else "none",
                supports_calibration=supports_cal,
                num_bins=num_bins,
                notes=notes,
            )

        t_matches = sum(r.temporal_classification_matches for r in results)
        t_total = sum(r.temporal_classification_total for r in results)
        all_persist = [ps for r in results for ps in r.persistence_scores]
        fb_matches = sum(r.feedback_signal_matches for r in results)
        fb_total = sum(r.feedback_signal_total for r in results)
        any_fb = any(bool(s.feedback_events) for s in scenarios)

        return LearningQualityReport(
            evaluated_at=ts,
            mode="golden_benchmark",
            total_scenarios=len(results),
            passed_scenarios=passed,
            failed_scenarios=len(failed_ids),
            failed_scenario_ids=failed_ids,
            candidate_precision=c_prec,
            candidate_recall=c_rec,
            false_positive_inference_rate=fp_rate,
            contradiction_precision=x_prec,
            contradiction_recall=x_rec,
            contradiction_f1=x_f1,
            duplicate_detection_effectiveness=dup_eff,
            evidence_sufficiency_rate=_safe_div(suff_props, total_props),
            candidate_rejection_ratio=_safe_div(total_rej, total_props + total_rej),
            clarification_rate=None,
            ambiguous_conflict_rate=None,
            approval_rate=None,
            rejection_rate=None,
            post_approval_correction_rate=None,
            candidate_stability_rate=None,
            confidence_evaluations=conf_evals,
            sample_counts={
                "scenarios": len(results),
                "proposals": total_props,
                "rejected": total_rej,
                "expected_positives": tp_c + fn_c,
                "negative_scenarios": len(neg_scenarios),
                "expected_contradictions": tp_x + fn_x,
                "expected_duplicates": expected_dups,
            },
            metric_definitions=METRIC_DEFINITIONS,
            scenario_results=results,
            temporal_classification_accuracy=_safe_div(t_matches, t_total),
            mean_persistence_score=round(sum(all_persist) / len(all_persist), 4) if all_persist else None,
            feedback_attribution_accuracy=_safe_div(fb_matches, fb_total),
            feedback_label_source="synthetic_benchmark_feedback" if any_fb else "none",
        )

    def evaluate_pipeline_outputs(
        self,
        *,
        candidate_results: Sequence[CandidateGenerationResult],
        evaluation_results: Sequence[EvaluationBatchResult],
        review_records: Sequence[ProposalReviewRecord] = (),
        feedback_events: Sequence[FeedbackEvent] = (),
        num_bins: int = 5,
        evaluated_at: datetime | None = None,
    ) -> LearningQualityReport:
        """Compute read-only proxy & optional feedback metrics from existing pipeline outputs."""
        ts = evaluated_at or datetime.now(timezone.utc)
        all_proposals = [p for cr in candidate_results for p in cr.proposals]
        all_rejected = [r for cr in candidate_results for r in cr.rejected]
        all_evals: list[PatternEvaluation] = [
            ev for er in evaluation_results for ev in er.evaluations
        ]

        total_props = len(all_proposals)
        total_rej = len(all_rejected)
        suff_props = sum(1 for p in all_proposals if _is_evidence_sufficient(p))
        clar_count = sum(1 for ev in all_evals if ev.requires_clarification)
        ambig_count = sum(
            1 for ev in all_evals if ev.interpretation_status == InterpretationStatus.AMBIGUOUS_CONFLICT
        )

        decided = [
            rec
            for rec in review_records
            if rec.review_state in (ReviewDecisionState.APPROVED, ReviewDecisionState.REJECTED)
        ]
        approved = [rec for rec in decided if rec.review_state == ReviewDecisionState.APPROVED]
        rejected_rev = [rec for rec in decided if rec.review_state == ReviewDecisionState.REJECTED]

        approval_rate = _safe_div(len(approved), len(decided))
        rejection_rate = _safe_div(len(rejected_rev), len(decided))

        # Deduplicated feedback-event rates (counting distinct (proposal_id, feedback_type))
        unique_fb = {
            (ev.proposal_id, ev.feedback_type): ev
            for ev in feedback_events
            if ev.lifecycle_status != FeedbackLifecycleStatus.WITHDRAWN
        }
        fb_props = {ev.proposal_id for ev in unique_fb.values()}
        corr_cnt = sum(
            1
            for ev in unique_fb.values()
            if ev.feedback_type in (FeedbackType.CORRECTED, FeedbackType.POST_APPROVAL_CORRECTION)
        )
        post_corr_cnt = sum(
            1
            for ev in unique_fb.values()
            if ev.feedback_type == FeedbackType.POST_APPROVAL_CORRECTION
        )
        fb_app_cnt = sum(
            1 for ev in unique_fb.values() if ev.feedback_type == FeedbackType.APPROVED
        )
        fb_rej_cnt = sum(
            1 for ev in unique_fb.values() if ev.feedback_type == FeedbackType.REJECTED
        )
        if approval_rate is None and (fb_app_cnt + fb_rej_cnt) > 0:
            approval_rate = _safe_div(fb_app_cnt, fb_app_cnt + fb_rej_cnt)
            rejection_rate = _safe_div(fb_rej_cnt, fb_app_cnt + fb_rej_cnt)
        correction_rate = _safe_div(corr_cnt, len(fb_props))
        post_approval_correction_rate = _safe_div(post_corr_cnt, max(len(approved), fb_app_cnt))
        feedback_coverage = _safe_div(len(fb_props), total_props) if total_props > 0 else None

        # Confidence evaluation from review outcomes if available
        outcome_by_cand = {
            rec.candidate_id: (1.0 if rec.review_state == ReviewDecisionState.APPROVED else 0.0)
            for rec in decided
        }
        cur_samples: list[tuple[float, float]] = [
            (cand.current_preference_confidence, outcome_by_cand[cand.candidate_id])
            for cand in all_proposals
            if cand.candidate_id in outcome_by_cand and cand.current_preference_confidence is not None
        ]
        conf_evals = {
            "current_preference_confidence": self.compute_ece_for_samples(
                cur_samples,
                dimension="current_preference_confidence",
                label_source="user_review_outcome" if cur_samples else "none",
                supports_calibration=True,
                num_bins=num_bins,
                notes="Empirical review-outcome alignment (approval != full ground truth).",
            )
        }

        t_matches = 0
        t_total = 0
        all_persist: list[float] = []

        return LearningQualityReport(
            evaluated_at=ts,
            mode="online_telemetry",
            total_scenarios=0,
            passed_scenarios=0,
            failed_scenarios=0,
            failed_scenario_ids=(),
            candidate_precision=None,
            candidate_recall=None,
            false_positive_inference_rate=None,
            contradiction_precision=None,
            contradiction_recall=None,
            contradiction_f1=None,
            duplicate_detection_effectiveness=None,
            evidence_sufficiency_rate=_safe_div(suff_props, total_props),
            candidate_rejection_ratio=_safe_div(total_rej, total_props + total_rej),
            clarification_rate=_safe_div(clar_count, len(all_evals)),
            ambiguous_conflict_rate=_safe_div(ambig_count, len(all_evals)),
            approval_rate=approval_rate,
            rejection_rate=rejection_rate,
            post_approval_correction_rate=post_approval_correction_rate,
            candidate_stability_rate=(
                round(1.0 - post_approval_correction_rate, 4)
                if post_approval_correction_rate is not None
                else None
            ),
            correction_rate=correction_rate,
            feedback_coverage=feedback_coverage,
            feedback_label_source=(
                "user_explicit_feedback" if (decided or unique_fb) else "none"
            ),
            confidence_evaluations=conf_evals,
            sample_counts={
                "proposals": total_props,
                "rejected": total_rej,
                "evaluations": len(all_evals),
                "decided_reviews": len(decided),
            },
            metric_definitions=METRIC_DEFINITIONS,
            ground_truth_disclaimer=(
                "Online telemetry mode: recall and false-positive inference rate require manual "
                "ground truth; approval_rate reflects user review decisions only."
            ),
        )
