"""MOD-11 M9.4: Confidence Calibration Diagnostics & Bounded Monotonic Calibrator.

Evaluates each M4 confidence dimension independently (``pattern_existence_confidence``,
``interpretation_confidence``, ``current_preference_confidence``) while keeping
``recency`` strictly separate as a non-probabilistic temporal signal.

Raw confidence scores and trust-tier semantics are always preserved. When sample
sizes are insufficient, calibration falls back deterministically to raw scores
and reports ``insufficient_data``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from uuid import UUID

from orbi.modules.mod10_memory.models import MemoryAuthContext, TrustTier
from orbi.modules.mod11_dreaming.contracts import MemoryCandidate
from orbi.modules.mod11_dreaming.feedback import (
    CorrectionKind,
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackType,
)
from orbi.modules.mod11_dreaming.temporal import TemporalClassification


class ConfidenceDimension(StrEnum):
    """Independent M4 confidence dimensions eligible for calibration evaluation."""

    PATTERN_EXISTENCE = "pattern_existence_confidence"
    INTERPRETATION = "interpretation_confidence"
    CURRENT_PREFERENCE = "current_preference_confidence"


class LabelProvenance(StrEnum):
    """Origin and authority of a calibration outcome label."""

    SYNTHETIC_BENCHMARK = "synthetic_benchmark"
    EXPLICIT_USER_CONFIRMATION = "explicit_user_confirmation"
    EXPLICIT_USER_CORRECTION = "explicit_user_correction"
    SYSTEM_VERIFIED_OUTCOME = "system_verified_outcome"
    INFERRED_OUTCOME = "inferred_outcome"
    UNKNOWN = "unknown"


SUPERVISED_ELIGIBLE_PROVENANCES: frozenset[LabelProvenance] = frozenset(
    {
        LabelProvenance.SYNTHETIC_BENCHMARK,
        LabelProvenance.EXPLICIT_USER_CONFIRMATION,
        LabelProvenance.EXPLICIT_USER_CORRECTION,
        LabelProvenance.SYSTEM_VERIFIED_OUTCOME,
    }
)


class CalibrationError(RuntimeError):
    """Base error for M9.4 calibration operations."""


class CalibrationLeakageError(CalibrationError):
    """Raised when evaluation-split samples are passed into calibrator fitting."""


@dataclass(frozen=True)
class CalibrationSample:
    """Single prediction-outcome pair for one confidence dimension."""

    sample_id: str
    tenant_id: UUID
    actor_user_id: UUID
    dimension: ConfidenceDimension
    predicted_confidence: float
    outcome_label: float | None  # 0.0 or 1.0 when eligible, None when unknown/excluded
    label_provenance: LabelProvenance
    trust_tier: TrustTier
    evidence_sufficient: bool
    temporal_classification: TemporalClassification | None = None
    proposal_id: UUID | None = None
    feedback_id: UUID | None = None
    split: str = "eval"  # "train" | "eval"
    excluded_reason: str | None = None

    def __post_init__(self) -> None:
        if not (0.0 <= self.predicted_confidence <= 1.0):
            raise ValueError("predicted_confidence must be in [0.0, 1.0]")
        if self.outcome_label is not None and not (0.0 <= self.outcome_label <= 1.0):
            raise ValueError("outcome_label must be in [0.0, 1.0]")
        if self.split not in ("train", "eval"):
            raise ValueError("split must be 'train' or 'eval'")

    @property
    def is_eligible(self) -> bool:
        return (
            self.excluded_reason is None
            and self.outcome_label is not None
            and self.label_provenance in SUPERVISED_ELIGIBLE_PROVENANCES
        )


@dataclass(frozen=True)
class StratifiedCalibrationStats:
    """Calibration metrics for a single evaluation stratum."""

    stratum_name: str
    sample_count: int
    ece: float | None
    brier_score: float | None
    mean_confidence: float | None
    observed_rate: float | None
    is_sufficient_sample: bool


@dataclass(frozen=True)
class ReliabilityBin:
    """Single equal-width reliability bin."""

    bin_index: int
    lower_bound: float
    upper_bound: float
    sample_count: int
    avg_confidence: float | None
    observed_frequency: float | None
    calibration_gap: float | None


@dataclass(frozen=True)
class DimensionCalibrationDiagnostics:
    """Comprehensive calibration diagnostics for one ``ConfidenceDimension``."""

    dimension: ConfidenceDimension
    status: str  # "sufficient" | "insufficient_data"
    is_sufficient_sample: bool
    min_samples_required: int
    total_samples: int
    eligible_samples: int
    excluded_samples: int
    exclusion_reasons: dict[str, int]
    sample_coverage: float | None
    ece: float | None
    brier_score: float | None
    mean_predicted_confidence: float | None
    observed_outcome_rate: float | None
    bins: tuple[ReliabilityBin, ...]
    by_trust_tier: dict[str, StratifiedCalibrationStats]
    by_evidence_sufficiency: dict[str, StratifiedCalibrationStats]
    by_temporal_class: dict[str, StratifiedCalibrationStats]
    by_label_provenance: dict[str, StratifiedCalibrationStats]


@dataclass(frozen=True)
class CalibratedScore:
    """Result of applying a fitted ``CalibratorModel`` while preserving raw score."""

    dimension: ConfidenceDimension
    raw_confidence: float
    calibrated_confidence: float
    was_adjusted: bool
    model_version: str
    method: str
    reason: str


@dataclass(frozen=True)
class CalibratorModel:
    """Bounded, monotonic binned calibrator fitted on eligible training samples."""

    dimension: ConfidenceDimension
    model_version: str
    method: str
    fitted_at: datetime
    is_active: bool
    train_sample_count: int
    num_bins: int
    max_delta: float
    bin_calibrated_values: tuple[float | None, ...]
    fallback_reason: str | None = None

    def calibrate(self, raw_confidence: float) -> CalibratedScore:
        """Map ``raw_confidence`` to ``[0, 1]`` with deterministic fallback."""
        if not (0.0 <= raw_confidence <= 1.0):
            raise ValueError("raw_confidence must be in [0.0, 1.0]")
        if not self.is_active:
            return CalibratedScore(
                dimension=self.dimension,
                raw_confidence=raw_confidence,
                calibrated_confidence=raw_confidence,
                was_adjusted=False,
                model_version=self.model_version,
                method=self.method,
                reason=self.fallback_reason or "calibrator_inactive_insufficient_data",
            )
        idx = min(self.num_bins - 1, int(raw_confidence * self.num_bins))
        mapped = self.bin_calibrated_values[idx]
        if mapped is None:
            return CalibratedScore(
                dimension=self.dimension,
                raw_confidence=raw_confidence,
                calibrated_confidence=raw_confidence,
                was_adjusted=False,
                model_version=self.model_version,
                method=self.method,
                reason=f"empty_bin_{idx}_fallback_to_raw",
            )
        delta = max(-self.max_delta, min(self.max_delta, mapped - raw_confidence))
        adjusted = round(max(0.0, min(1.0, raw_confidence + delta)), 4)
        return CalibratedScore(
            dimension=self.dimension,
            raw_confidence=raw_confidence,
            calibrated_confidence=adjusted,
            was_adjusted=(adjusted != raw_confidence),
            model_version=self.model_version,
            method=self.method,
            reason=f"bin_{idx}_monotonic_bounded_adjustment",
        )


def _compute_ece_and_brier(
    pairs: Sequence[tuple[float, float]],
    *,
    num_bins: int = 5,
) -> tuple[float | None, float | None, tuple[ReliabilityBin, ...]]:
    bin_width = 1.0 / num_bins
    buckets: list[list[tuple[float, float]]] = [[] for _ in range(num_bins)]
    for conf, y in pairs:
        idx = min(num_bins - 1, int(conf / bin_width))
        buckets[idx].append((conf, y))

    total = len(pairs)
    ece_acc = 0.0
    brier_acc = 0.0
    bins: list[ReliabilityBin] = []
    for idx, items in enumerate(buckets):
        lo = round(idx * bin_width, 4)
        hi = round((idx + 1) * bin_width, 4)
        cnt = len(items)
        if cnt == 0:
            bins.append(
                ReliabilityBin(
                    bin_index=idx,
                    lower_bound=lo,
                    upper_bound=hi,
                    sample_count=0,
                    avg_confidence=None,
                    observed_frequency=None,
                    calibration_gap=None,
                )
            )
            continue
        avg_c = sum(c for c, _ in items) / cnt
        obs_f = sum(y for _, y in items) / cnt
        gap = abs(obs_f - avg_c)
        ece_acc += (cnt / total) * gap
        brier_acc += sum((c - y) ** 2 for c, y in items)
        bins.append(
            ReliabilityBin(
                bin_index=idx,
                lower_bound=lo,
                upper_bound=hi,
                sample_count=cnt,
                avg_confidence=round(avg_c, 4),
                observed_frequency=round(obs_f, 4),
                calibration_gap=round(gap, 4),
            )
        )
    if total == 0:
        return None, None, tuple(bins)
    return round(ece_acc, 4), round(brier_acc / total, 4), tuple(bins)


def _pool_adjacent_violators(
    bin_means: Sequence[float | None],
    bin_weights: Sequence[int],
) -> tuple[float | None, ...]:
    """Enforce non-decreasing monotonicity across non-empty bins via weighted PAV."""
    active = [
        (i, float(m), int(w))
        for i, (m, w) in enumerate(zip(bin_means, bin_weights, strict=True))
        if m is not None and w > 0
    ]
    if not active:
        return tuple(None for _ in bin_means)

    blocks: list[list[Any]] = [[ [idx], val * w, w ] for idx, val, w in active]
    changed = True
    while changed:
        changed = False
        i = 0
        while i < len(blocks) - 1:
            mean_i = blocks[i][1] / blocks[i][2]
            mean_next = blocks[i + 1][1] / blocks[i + 1][2]
            if mean_i > mean_next:
                blocks[i][0].extend(blocks[i + 1][0])
                blocks[i][1] += blocks[i + 1][1]
                blocks[i][2] += blocks[i + 1][2]
                blocks.pop(i + 1)
                changed = True
            else:
                i += 1

    out: list[float | None] = [None] * len(bin_means)
    for indices, w_sum, weight in blocks:
        val = round(w_sum / weight, 4)
        for idx in indices:
            out[idx] = val
    return tuple(out)


def extract_calibration_samples_from_feedback(
    *,
    auth_ctx: MemoryAuthContext,
    candidates: Sequence[MemoryCandidate],
    feedback_events: Sequence[FeedbackEvent],
    temporal_by_candidate: dict[UUID, TemporalClassification] | None = None,
    split: str = "eval",
) -> tuple[CalibrationSample, ...]:
    """Map M9-C feedback events into dimension-specific calibration samples safely.

    Enforces strict tenant/user isolation, excludes superseded/withdrawn/untrusted
    feedback, deduplicates repeated feedback per ``(proposal_id, feedback_type)``,
    and refuses to treat rejections as negative ``PATTERN_EXISTENCE`` labels.
    """
    scoped = [
        ev
        for ev in feedback_events
        if ev.tenant_id == auth_ctx.tenant_id
        and ev.actor_user_id == auth_ctx.actor_user_id
        and ev.trust_tier != TrustTier.UNTRUSTED_EXTERNAL
        and ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE
    ]
    deduped_by_prop: dict[UUID, list[FeedbackEvent]] = defaultdict(list)
    seen_pair: set[tuple[UUID, FeedbackType]] = set()
    for ev in sorted(scoped, key=lambda e: e.occurred_at):
        pair = (ev.proposal_id, ev.feedback_type)
        if pair in seen_pair:
            continue
        seen_pair.add(pair)
        deduped_by_prop[ev.proposal_id].append(ev)

    samples: list[CalibrationSample] = []
    for cand in candidates:
        if cand.tenant_id != auth_ctx.tenant_id or cand.actor_user_id != auth_ctx.actor_user_id:
            continue
        events = deduped_by_prop.get(cand.candidate_id, [])
        if not events:
            continue
        # Latest active feedback event for this proposal
        ev = events[-1]
        has_conflict = (
            any(e.feedback_type == FeedbackType.APPROVED for e in events)
            and any(e.feedback_type == FeedbackType.REJECTED for e in events)
        )
        t_class = temporal_by_candidate.get(cand.candidate_id) if temporal_by_candidate else None
        ev_suff = len(cand.provenance.source_experience_ids) >= 2 or cand.explicit_user_confirmation

        dim_scores = (
            (ConfidenceDimension.PATTERN_EXISTENCE, cand.pattern_existence_confidence),
            (ConfidenceDimension.INTERPRETATION, cand.interpretation_confidence),
            (ConfidenceDimension.CURRENT_PREFERENCE, cand.current_preference_confidence),
        )
        for dim, score in dim_scores:
            if score is None:
                continue
            label: float | None = None
            prov = LabelProvenance.UNKNOWN
            excl: str | None = None

            if has_conflict or ev.correction_kind == CorrectionKind.AMBIGUOUS:
                excl = "ambiguous_or_conflicting_feedback_excluded"
            elif ev.is_temporary:
                excl = "temporary_feedback_excluded"
            elif ev.feedback_type == FeedbackType.REJECTED:
                if dim == ConfidenceDimension.PATTERN_EXISTENCE:
                    excl = "rejection_does_not_disprove_pattern_existence"
                elif ev.correction_kind in (
                    CorrectionKind.INCORRECT_INTERPRETATION,
                    CorrectionKind.INCORRECT_CATEGORIZATION,
                    CorrectionKind.INCORRECT_VALUE,
                ):
                    label = 0.0
                    prov = LabelProvenance.EXPLICIT_USER_CORRECTION
                else:
                    excl = "generic_rejection_insufficient_for_dimension_label"
            elif ev.feedback_type in (FeedbackType.CORRECTED, FeedbackType.POST_APPROVAL_CORRECTION):
                if dim == ConfidenceDimension.PATTERN_EXISTENCE:
                    excl = "correction_does_not_disprove_pattern_existence"
                else:
                    label = 0.0
                    prov = LabelProvenance.EXPLICIT_USER_CORRECTION
            elif ev.feedback_type in (FeedbackType.APPROVED, FeedbackType.CLARIFIED):
                if dim == ConfidenceDimension.PATTERN_EXISTENCE and ev.feedback_type != FeedbackType.CLARIFIED:
                    excl = "approval_alone_insufficient_for_pattern_existence"
                else:
                    label = 1.0
                    prov = LabelProvenance.EXPLICIT_USER_CONFIRMATION

            samples.append(
                CalibrationSample(
                    sample_id=f"{cand.candidate_id}:{dim.value}",
                    tenant_id=auth_ctx.tenant_id,
                    actor_user_id=auth_ctx.actor_user_id,
                    dimension=dim,
                    predicted_confidence=score,
                    outcome_label=label,
                    label_provenance=prov,
                    trust_tier=cand.trust_tier,
                    evidence_sufficient=ev_suff,
                    temporal_classification=t_class,
                    proposal_id=cand.candidate_id,
                    feedback_id=ev.feedback_id,
                    split=split,
                    excluded_reason=excl,
                )
            )
    return tuple(samples)


class ConfidenceCalibrator:
    """Evaluates calibration diagnostics and fits bounded monotonic calibrators."""

    def __init__(
        self,
        *,
        num_bins: int = 5,
        min_samples_required: int = 20,
        min_bin_samples: int = 3,
        max_delta: float = 0.15,
    ) -> None:
        if num_bins < 2:
            raise ValueError("num_bins must be >= 2")
        if min_samples_required < 1:
            raise ValueError("min_samples_required must be >= 1")
        if not (0.0 < max_delta <= 0.5):
            raise ValueError("max_delta must be in (0.0, 0.5]")
        self._num_bins = num_bins
        self._min_samples_required = min_samples_required
        self._min_bin_samples = min_bin_samples
        self._max_delta = max_delta

    def evaluate_dimension(
        self,
        *,
        dimension: ConfidenceDimension,
        samples: Sequence[CalibrationSample],
        auth_ctx: MemoryAuthContext | None = None,
    ) -> DimensionCalibrationDiagnostics:
        """Compute stratified ECE, Brier score, and reliability bins for ``dimension``."""
        dim_samples = [
            s
            for s in samples
            if s.dimension == dimension
            and (
                auth_ctx is None
                or (s.tenant_id == auth_ctx.tenant_id and s.actor_user_id == auth_ctx.actor_user_id)
            )
        ]
        eligible = [s for s in dim_samples if s.is_eligible]
        excluded = [s for s in dim_samples if not s.is_eligible]

        excl_counts: dict[str, int] = defaultdict(int)
        for s in excluded:
            excl_counts[s.excluded_reason or f"ineligible_provenance:{s.label_provenance.value}"] += 1

        pairs = [(s.predicted_confidence, float(s.outcome_label)) for s in eligible if s.outcome_label is not None]
        ece, brier, bins = _compute_ece_and_brier(pairs, num_bins=self._num_bins)

        n_elig = len(eligible)
        is_suff = n_elig >= self._min_samples_required
        mean_conf = round(sum(c for c, _ in pairs) / n_elig, 4) if n_elig > 0 else None
        obs_rate = round(sum(y for _, y in pairs) / n_elig, 4) if n_elig > 0 else None
        coverage = round(n_elig / len(dim_samples), 4) if dim_samples else None

        def _stratify(key_fn: Any) -> dict[str, StratifiedCalibrationStats]:
            grouped: dict[str, list[tuple[float, float]]] = defaultdict(list)
            for s in eligible:
                if s.outcome_label is not None:
                    grouped[str(key_fn(s))].append((s.predicted_confidence, float(s.outcome_label)))
            out: dict[str, StratifiedCalibrationStats] = {}
            for k, grp in sorted(grouped.items()):
                g_ece, g_brier, _ = _compute_ece_and_brier(grp, num_bins=self._num_bins)
                cnt = len(grp)
                out[k] = StratifiedCalibrationStats(
                    stratum_name=k,
                    sample_count=cnt,
                    ece=g_ece,
                    brier_score=g_brier,
                    mean_confidence=round(sum(c for c, _ in grp) / cnt, 4),
                    observed_rate=round(sum(y for _, y in grp) / cnt, 4),
                    is_sufficient_sample=cnt >= self._min_samples_required,
                )
            return out

        return DimensionCalibrationDiagnostics(
            dimension=dimension,
            status="sufficient" if is_suff else "insufficient_data",
            is_sufficient_sample=is_suff,
            min_samples_required=self._min_samples_required,
            total_samples=len(dim_samples),
            eligible_samples=n_elig,
            excluded_samples=len(excluded),
            exclusion_reasons=dict(excl_counts),
            sample_coverage=coverage,
            ece=ece,
            brier_score=brier,
            mean_predicted_confidence=mean_conf,
            observed_outcome_rate=obs_rate,
            bins=bins,
            by_trust_tier=_stratify(lambda s: s.trust_tier.value),
            by_evidence_sufficiency=_stratify(lambda s: "sufficient" if s.evidence_sufficient else "insufficient"),
            by_temporal_class=_stratify(
                lambda s: s.temporal_classification.value if s.temporal_classification else "unknown"
            ),
            by_label_provenance=_stratify(lambda s: s.label_provenance.value),
        )

    def fit_calibrator(
        self,
        *,
        dimension: ConfidenceDimension,
        train_samples: Sequence[CalibrationSample],
        model_version: str = "m9.4-pav-v1",
        fitted_at: datetime | None = None,
    ) -> CalibratorModel:
        """Fit a bounded, monotonic binned calibrator strictly on ``split=='train'`` samples."""
        ts = fitted_at or datetime.now(timezone.utc)
        if any(s.split != "train" for s in train_samples):
            raise CalibrationLeakageError(
                "Calibrator fitting must only receive split='train' samples to prevent leakage"
            )

        eligible = [
            s for s in train_samples if s.dimension == dimension and s.is_eligible
        ]
        if len(eligible) < self._min_samples_required:
            return CalibratorModel(
                dimension=dimension,
                model_version=model_version,
                method="binned_pav_bounded",
                fitted_at=ts,
                is_active=False,
                train_sample_count=len(eligible),
                num_bins=self._num_bins,
                max_delta=self._max_delta,
                bin_calibrated_values=tuple(None for _ in range(self._num_bins)),
                fallback_reason=(
                    f"insufficient_train_samples:{len(eligible)}<{self._min_samples_required}"
                ),
            )

        pairs = [(s.predicted_confidence, float(s.outcome_label)) for s in eligible if s.outcome_label is not None]
        _, _, bins = _compute_ece_and_brier(pairs, num_bins=self._num_bins)
        bin_means: list[float | None] = [
            b.observed_frequency if b.sample_count >= self._min_bin_samples else None
            for b in bins
        ]
        bin_weights = [b.sample_count if b.sample_count >= self._min_bin_samples else 0 for b in bins]
        monotonic = _pool_adjacent_violators(bin_means, bin_weights)

        return CalibratorModel(
            dimension=dimension,
            model_version=model_version,
            method="binned_pav_bounded",
            fitted_at=ts,
            is_active=True,
            train_sample_count=len(eligible),
            num_bins=self._num_bins,
            max_delta=self._max_delta,
            bin_calibrated_values=monotonic,
        )
