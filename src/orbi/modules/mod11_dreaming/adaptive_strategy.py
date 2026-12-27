"""MOD-11 M9.5: Adaptive Learning Strategy Selection, Bounds & Effectiveness Evaluation.

Selects deterministic, explainable, bounded learning strategies based on evidence
quality, M9-B temporal stability, M9-C feedback signals, M9-D calibration status,
M4 contradictions, and operational/governance constraints.

Strategies can never bypass MOD-10 governance, disable evidence sufficiency,
override trust tiers, or authorize autonomous memory writes/retirements.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import UUID

from orbi.modules.mod11_dreaming.feedback import FeedbackSignalKind
from orbi.modules.mod11_dreaming.temporal import TemporalClassification


class AdaptiveStrategyKind(StrEnum):
    """Supported bounded adaptive learning strategies."""

    STANDARD = "standard"
    CONSERVATIVE = "conservative"
    TEMPORAL_FOCUSED = "temporal_focused"
    FEEDBACK_AWARE = "feedback_aware"
    CONTRADICTION_FOCUSED = "contradiction_focused"
    CLARIFICATION_FIRST = "clarification_first"
    INSUFFICIENT_DATA = "insufficient_data"


class StrategyLifecycleState(StrEnum):
    """Lifecycle states of an adaptive strategy definition."""

    AVAILABLE = "available"
    SELECTED = "selected"
    EXECUTED = "executed"
    EVALUATED = "evaluated"
    DEPRECATED = "deprecated"
    DISABLED = "disabled"


# Hard safety bounds (cannot be overridden by configuration or effectiveness results)
MIN_EXISTENCE_CONF_RANGE: tuple[float, float] = (0.40, 0.80)
MIN_RECURRENCE_RANGE: tuple[int, int] = (2, 5)
MIN_CATEGORY_RECENCY_RANGE: tuple[float, float] = (0.40, 0.85)
CLARIFICATION_THRESHOLD_RANGE: tuple[float, float] = (0.30, 0.85)
CONTRADICTION_STRICTNESS_RANGE: tuple[float, float] = (0.50, 1.00)
MAX_OVERHEAD_MS_RANGE: tuple[int, int] = (10, 5000)


@dataclass(frozen=True)
class StrategyParameters:
    """Bounded, validated parameters applied to candidate evaluation."""

    min_existence_confidence: float = 0.45
    min_recurrence_for_inferred_preference: int = 2
    min_inferred_category_recency: float = 0.60
    clarification_threshold: float = 0.55
    contradiction_strictness: float = 0.70
    force_clarification_on_ambiguous: bool = False
    defer_unconfirmed_create: bool = False

    def __post_init__(self) -> None:
        if not (MIN_EXISTENCE_CONF_RANGE[0] <= self.min_existence_confidence <= MIN_EXISTENCE_CONF_RANGE[1]):
            raise ValueError(
                f"min_existence_confidence must be in {MIN_EXISTENCE_CONF_RANGE}, got {self.min_existence_confidence}"
            )
        if not (
            MIN_RECURRENCE_RANGE[0]
            <= self.min_recurrence_for_inferred_preference
            <= MIN_RECURRENCE_RANGE[1]
        ):
            raise ValueError(
                f"min_recurrence_for_inferred_preference must be in {MIN_RECURRENCE_RANGE}"
            )
        if not (MIN_CATEGORY_RECENCY_RANGE[0] <= self.min_inferred_category_recency <= MIN_CATEGORY_RECENCY_RANGE[1]):
            raise ValueError(
                f"min_inferred_category_recency must be in {MIN_CATEGORY_RECENCY_RANGE}"
            )
        if not (CLARIFICATION_THRESHOLD_RANGE[0] <= self.clarification_threshold <= CLARIFICATION_THRESHOLD_RANGE[1]):
            raise ValueError(
                f"clarification_threshold must be in {CLARIFICATION_THRESHOLD_RANGE}"
            )
        if not (CONTRADICTION_STRICTNESS_RANGE[0] <= self.contradiction_strictness <= CONTRADICTION_STRICTNESS_RANGE[1]):
            raise ValueError(
                f"contradiction_strictness must be in {CONTRADICTION_STRICTNESS_RANGE}"
            )


@dataclass(frozen=True)
class AdaptiveStrategyDefinition:
    """Versioned strategy definition in ``StrategyRegistry``."""

    kind: AdaptiveStrategyKind
    version: str
    lifecycle_state: StrategyLifecycleState
    parameters: StrategyParameters
    description: str


@dataclass(frozen=True)
class AdaptiveStrategyConfig:
    """User/tenant-scoped configuration for adaptive strategy selection."""

    enabled: bool = True
    default_strategy: AdaptiveStrategyKind = AdaptiveStrategyKind.STANDARD
    permitted_strategies: tuple[AdaptiveStrategyKind, ...] = tuple(AdaptiveStrategyKind)
    max_evaluation_overhead_ms: int = 250
    governance_restricted: bool = False

    def __post_init__(self) -> None:
        if not (MAX_OVERHEAD_MS_RANGE[0] <= self.max_evaluation_overhead_ms <= MAX_OVERHEAD_MS_RANGE[1]):
            raise ValueError(
                f"max_evaluation_overhead_ms must be in {MAX_OVERHEAD_MS_RANGE}"
            )
        if not self.permitted_strategies:
            raise ValueError("permitted_strategies must not be empty")


class StrategyRegistry:
    """Versioned registry of bounded adaptive strategies with deterministic reversibility."""

    REGISTRY_VERSION: str = "m9.5-registry-v1"

    def __init__(self) -> None:
        self._defs: dict[AdaptiveStrategyKind, AdaptiveStrategyDefinition] = {
            AdaptiveStrategyKind.STANDARD: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.STANDARD,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(),
                description="Baseline M5/M9-B/M9-C evaluation parameters.",
            ),
            AdaptiveStrategyKind.CONSERVATIVE: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.CONSERVATIVE,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.60,
                    min_recurrence_for_inferred_preference=3,
                    min_inferred_category_recency=0.70,
                    clarification_threshold=0.65,
                    contradiction_strictness=0.80,
                ),
                description="Requires stronger evidence and higher recency before promotion.",
            ),
            AdaptiveStrategyKind.TEMPORAL_FOCUSED: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.TEMPORAL_FOCUSED,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.50,
                    min_recurrence_for_inferred_preference=2,
                    min_inferred_category_recency=0.75,
                    clarification_threshold=0.55,
                    contradiction_strictness=0.70,
                ),
                description="Enforces stricter category recency and temporal spread checks.",
            ),
            AdaptiveStrategyKind.FEEDBACK_AWARE: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.FEEDBACK_AWARE,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.55,
                    min_recurrence_for_inferred_preference=2,
                    min_inferred_category_recency=0.60,
                    clarification_threshold=0.60,
                    contradiction_strictness=0.75,
                    force_clarification_on_ambiguous=True,
                ),
                description="Applies heightened scrutiny when prior rejections or corrections exist.",
            ),
            AdaptiveStrategyKind.CONTRADICTION_FOCUSED: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.CONTRADICTION_FOCUSED,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.55,
                    min_recurrence_for_inferred_preference=2,
                    min_inferred_category_recency=0.60,
                    clarification_threshold=0.70,
                    contradiction_strictness=0.90,
                    force_clarification_on_ambiguous=True,
                ),
                description="Heightens contradiction strictness and prefers clarification on conflicts.",
            ),
            AdaptiveStrategyKind.CLARIFICATION_FIRST: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.CLARIFICATION_FIRST,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.55,
                    min_recurrence_for_inferred_preference=2,
                    min_inferred_category_recency=0.60,
                    clarification_threshold=0.75,
                    contradiction_strictness=0.80,
                    force_clarification_on_ambiguous=True,
                    defer_unconfirmed_create=True,
                ),
                description="Prefers explicit clarification over promotion when ambiguity is material.",
            ),
            AdaptiveStrategyKind.INSUFFICIENT_DATA: AdaptiveStrategyDefinition(
                kind=AdaptiveStrategyKind.INSUFFICIENT_DATA,
                version="m9.5-v1",
                lifecycle_state=StrategyLifecycleState.AVAILABLE,
                parameters=StrategyParameters(
                    min_existence_confidence=0.65,
                    min_recurrence_for_inferred_preference=3,
                    min_inferred_category_recency=0.65,
                    clarification_threshold=0.60,
                    contradiction_strictness=0.75,
                    defer_unconfirmed_create=True,
                ),
                description="Preserves uncertainty and defers unconfirmed CREATE when evidence is sparse.",
            ),
        }

    def get(self, kind: AdaptiveStrategyKind) -> AdaptiveStrategyDefinition | None:
        return self._defs.get(kind)

    def set_lifecycle_state(
        self,
        kind: AdaptiveStrategyKind,
        state: StrategyLifecycleState,
    ) -> AdaptiveStrategyDefinition:
        if kind == AdaptiveStrategyKind.STANDARD and state in (
            StrategyLifecycleState.DEPRECATED,
            StrategyLifecycleState.DISABLED,
        ):
            raise ValueError("STANDARD baseline strategy cannot be disabled or deprecated")
        existing = self._defs[kind]
        updated = replace(existing, lifecycle_state=state)
        self._defs[kind] = updated
        return updated


@dataclass(frozen=True)
class StrategySelectionContext:
    """Validated input signals for deterministic strategy selection."""

    tenant_id: UUID
    actor_user_id: UUID
    evidence_count: int
    evidence_sufficient: bool
    explicit_user_confirmation: bool
    source_diversity_count: int = 1
    temporal_classification: TemporalClassification | None = None
    burstiness: float = 0.0
    category_recency: float = 1.0
    has_unresolved_contradiction: bool = False
    is_context_dependent: bool = False
    feedback_signal: FeedbackSignalKind = FeedbackSignalKind.INSUFFICIENT_FEEDBACK
    calibration_sufficient: bool = False
    calibration_disagreement: bool = False
    evaluation_budget_exhausted: bool = False
    config: AdaptiveStrategyConfig = AdaptiveStrategyConfig()

    def __post_init__(self) -> None:
        if self.evidence_count < 0:
            raise ValueError("evidence_count must be >= 0")
        if not (0.0 <= self.burstiness <= 1.0):
            raise ValueError("burstiness must be in [0.0, 1.0]")
        if not (0.0 <= self.category_recency <= 1.0):
            raise ValueError("category_recency must be in [0.0, 1.0]")


@dataclass(frozen=True)
class StrategySelectionDecision:
    """Explainable, reproducible outcome of adaptive strategy selection."""

    selected_strategy: AdaptiveStrategyKind
    strategy_version: str
    registry_version: str
    lifecycle_state: StrategyLifecycleState
    parameters: StrategyParameters
    fallback_applied: bool
    fallback_reason: str | None
    priority_rule: str
    explanation: str
    input_provenance: dict[str, Any]


class AdaptiveStrategySelector:
    """Deterministic, priority-ordered selector for M9.5 adaptive learning strategies."""

    def __init__(self, registry: StrategyRegistry | None = None) -> None:
        self._registry = registry or StrategyRegistry()

    @property
    def registry(self) -> StrategyRegistry:
        return self._registry

    def select(self, context: StrategySelectionContext) -> StrategySelectionDecision:
        """Select a bounded strategy deterministically according to explicit safety precedence."""
        cfg = context.config
        prov = {
            "tenant_id": str(context.tenant_id),
            "actor_user_id": str(context.actor_user_id),
            "evidence_count": context.evidence_count,
            "evidence_sufficient": context.evidence_sufficient,
            "explicit_user_confirmation": context.explicit_user_confirmation,
            "temporal_classification": (
                context.temporal_classification.value if context.temporal_classification else None
            ),
            "feedback_signal": context.feedback_signal.value,
            "calibration_sufficient": context.calibration_sufficient,
            "calibration_disagreement": context.calibration_disagreement,
            "has_unresolved_contradiction": context.has_unresolved_contradiction,
            "governance_restricted": cfg.governance_restricted,
            "adaptive_enabled": cfg.enabled,
        }

        # Precedence 1: Disabled or Governance Restriction
        if not cfg.enabled:
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.STANDARD,
                cfg=cfg,
                priority_rule="P1_ADAPTIVE_DISABLED",
                explanation="Adaptive selection disabled; using STANDARD baseline.",
                prov=prov,
                forced_fallback=True,
                forced_reason="adaptive_selection_disabled",
            )
        if cfg.governance_restricted:
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.CONSERVATIVE,
                cfg=cfg,
                priority_rule="P1_GOVERNANCE_OVERRIDE",
                explanation="Governance restriction active; enforcing CONSERVATIVE strategy.",
                prov=prov,
            )

        # Precedence 2: Evaluation budget exhausted or insufficient evidence
        if context.evaluation_budget_exhausted:
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.CONSERVATIVE,
                cfg=cfg,
                priority_rule="P2_BUDGET_EXHAUSTED",
                explanation="Evaluation budget exhausted; falling back to CONSERVATIVE.",
                prov=prov,
                forced_fallback=True,
                forced_reason="evaluation_budget_exhausted",
            )
        if not context.evidence_sufficient or (
            context.evidence_count < 2 and not context.explicit_user_confirmation
        ):
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.INSUFFICIENT_DATA,
                cfg=cfg,
                priority_rule="P2_INSUFFICIENT_EVIDENCE",
                explanation="Evidence insufficient or single unconfirmed observation; preserving uncertainty.",
                prov=prov,
            )

        # Precedence 3: Unresolved contradiction or ambiguous feedback
        if context.has_unresolved_contradiction:
            desired = (
                AdaptiveStrategyKind.CLARIFICATION_FIRST
                if (
                    context.feedback_signal == FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD
                    or context.calibration_disagreement
                )
                else AdaptiveStrategyKind.CONTRADICTION_FOCUSED
            )
            return self._resolve_with_fallback(
                desired=desired,
                cfg=cfg,
                priority_rule="P3_UNRESOLVED_CONTRADICTION",
                explanation="Unresolved contradiction detected; elevating contradiction/clarification scrutiny.",
                prov=prov,
            )
        if context.feedback_signal == FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD:
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.CLARIFICATION_FIRST,
                cfg=cfg,
                priority_rule="P3_AMBIGUOUS_FEEDBACK",
                explanation="Ambiguous feedback detected; preferring clarification over strong inference.",
                prov=prov,
            )

        # Precedence 4: Negative/corrective historical feedback
        if context.feedback_signal in (
            FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY,
            FeedbackSignalKind.REPEATED_SCOPE_DAMPENING,
            FeedbackSignalKind.EXACT_CLAIM_COOLDOWN,
        ):
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.FEEDBACK_AWARE,
                cfg=cfg,
                priority_rule="P4_FEEDBACK_SIGNAL",
                explanation=f"Historical feedback signal ({context.feedback_signal.value}) requires feedback-aware gating.",
                prov=prov,
            )

        # Precedence 5: Temporal instability
        if (
            context.temporal_classification
            in (
                TemporalClassification.SHORT_LIVED_BURST,
                TemporalClassification.STALE,
                TemporalClassification.DECLINING,
            )
            or context.burstiness >= 0.70
            or context.category_recency < 0.60
        ):
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.TEMPORAL_FOCUSED,
                cfg=cfg,
                priority_rule="P5_TEMPORAL_INSTABILITY",
                explanation="Temporal burstiness, staleness, or declining recency detected; applying TEMPORAL_FOCUSED.",
                prov=prov,
            )

        # Precedence 6: Calibration disagreement across dimensions
        if context.calibration_disagreement:
            return self._resolve_with_fallback(
                desired=AdaptiveStrategyKind.CONSERVATIVE,
                cfg=cfg,
                priority_rule="P6_CALIBRATION_DISAGREEMENT",
                explanation="Dimension-level calibration disagreement detected; selecting CONSERVATIVE.",
                prov=prov,
            )

        # Precedence 7: Default / baseline
        return self._resolve_with_fallback(
            desired=cfg.default_strategy,
            cfg=cfg,
            priority_rule="P7_BASELINE_DEFAULT",
            explanation="Consistent evidence and stability; applying configured baseline strategy.",
            prov=prov,
        )

    def _resolve_with_fallback(
        self,
        *,
        desired: AdaptiveStrategyKind,
        cfg: AdaptiveStrategyConfig,
        priority_rule: str,
        explanation: str,
        prov: dict[str, Any],
        forced_fallback: bool = False,
        forced_reason: str | None = None,
    ) -> StrategySelectionDecision:
        defn = self._registry.get(desired)
        fallback_applied = forced_fallback
        fallback_reason = forced_reason

        if (
            defn is None
            or defn.lifecycle_state in (StrategyLifecycleState.DEPRECATED, StrategyLifecycleState.DISABLED)
            or desired not in cfg.permitted_strategies
        ):
            fallback_applied = True
            if defn is None:
                fallback_reason = f"strategy_unknown:{desired.value}"
            elif desired not in cfg.permitted_strategies:
                fallback_reason = f"strategy_not_permitted:{desired.value}"
            else:
                fallback_reason = f"strategy_{defn.lifecycle_state.value}:{desired.value}"
            defn = self._registry.get(AdaptiveStrategyKind.STANDARD)
            assert defn is not None
            explanation = f"{explanation} Fallback to STANDARD ({fallback_reason})."

        return StrategySelectionDecision(
            selected_strategy=defn.kind,
            strategy_version=defn.version,
            registry_version=self._registry.REGISTRY_VERSION,
            lifecycle_state=StrategyLifecycleState.SELECTED,
            parameters=defn.parameters,
            fallback_applied=fallback_applied,
            fallback_reason=fallback_reason,
            priority_rule=priority_rule,
            explanation=explanation,
            input_provenance=prov,
        )


@dataclass(frozen=True)
class StrategyEffectivenessReport:
    """Comparison of a candidate strategy against the STANDARD baseline on identical inputs."""

    strategy: AdaptiveStrategyKind
    strategy_version: str
    label_source: str
    sample_count: int
    min_samples_required: int
    is_conclusive: bool
    verdict: str  # "improved" | "neutral" | "regressed" | "inconclusive"
    baseline_precision: float | None
    strategy_precision: float | None
    baseline_recall: float | None
    strategy_recall: float | None
    baseline_fp_rate: float | None
    strategy_fp_rate: float | None
    reason: str


class StrategyEffectivenessEvaluator:
    """Evaluates strategy effectiveness against STANDARD without circular feedback loops."""

    def __init__(self, *, min_samples_required: int = 10) -> None:
        self._min_samples_required = min_samples_required

    def compare_reports(
        self,
        *,
        strategy: AdaptiveStrategyKind,
        strategy_version: str,
        baseline_report: Any,
        strategy_report: Any,
        label_source: str,
    ) -> StrategyEffectivenessReport:
        """Compare ``strategy_report`` vs ``baseline_report`` (both ``LearningQualityReport``)."""
        n = int(getattr(strategy_report, "total_scenarios", 0))
        if n < self._min_samples_required:
            return StrategyEffectivenessReport(
                strategy=strategy,
                strategy_version=strategy_version,
                label_source=label_source,
                sample_count=n,
                min_samples_required=self._min_samples_required,
                is_conclusive=False,
                verdict="inconclusive",
                baseline_precision=baseline_report.candidate_precision,
                strategy_precision=strategy_report.candidate_precision,
                baseline_recall=baseline_report.candidate_recall,
                strategy_recall=strategy_report.candidate_recall,
                baseline_fp_rate=baseline_report.false_positive_inference_rate,
                strategy_fp_rate=strategy_report.false_positive_inference_rate,
                reason=f"insufficient_samples:{n}<{self._min_samples_required}",
            )

        b_p = baseline_report.candidate_precision or 0.0
        s_p = strategy_report.candidate_precision or 0.0
        b_r = baseline_report.candidate_recall or 0.0
        s_r = strategy_report.candidate_recall or 0.0
        b_fp = baseline_report.false_positive_inference_rate or 0.0
        s_fp = strategy_report.false_positive_inference_rate or 0.0

        # Guard against approving strategies that inflate precision solely by collapsing recall
        if s_p > b_p and s_r >= b_r - 0.05 and s_fp <= b_fp:
            verdict = "improved"
            reason = "precision_or_fp_improved_without_recall_collapse"
        elif s_p < b_p - 0.05 or s_r < b_r - 0.10 or s_fp > b_fp + 0.05:
            verdict = "regressed"
            reason = "precision_recall_or_fp_regressed"
        else:
            verdict = "neutral"
            reason = "equivalent_quality_within_tolerance"

        return StrategyEffectivenessReport(
            strategy=strategy,
            strategy_version=strategy_version,
            label_source=label_source,
            sample_count=n,
            min_samples_required=self._min_samples_required,
            is_conclusive=True,
            verdict=verdict,
            baseline_precision=baseline_report.candidate_precision,
            strategy_precision=strategy_report.candidate_precision,
            baseline_recall=baseline_report.candidate_recall,
            strategy_recall=strategy_report.candidate_recall,
            baseline_fp_rate=baseline_report.false_positive_inference_rate,
            strategy_fp_rate=strategy_report.false_positive_inference_rate,
            reason=reason,
        )
