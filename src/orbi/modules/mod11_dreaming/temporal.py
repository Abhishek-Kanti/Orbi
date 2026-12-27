"""MOD-11 M9.3: Temporal Intelligence & Pattern Stability Analysis.

Measures temporal characteristics of discovered ``Pattern``s (frequency, burstiness,
regularity, dispersion, category-aware half-life decay, and window stability) using
existing provenance timestamps without mutating MOD-10 memories or altering probability
confidence semantics.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import math

from orbi.modules.mod10_memory.models import MemoryCategory, TrustTier
from orbi.modules.mod11_dreaming.contracts import Pattern


class TemporalClassification(StrEnum):
    """Explainable temporal stability classification of a ``Pattern``."""

    ONE_OFF = "one_off"
    SHORT_LIVED_BURST = "short_lived_burst"
    RECURRING_ROUTINE = "recurring_routine"
    EMERGING_PATTERN = "emerging_pattern"
    STABLE_PATTERN = "stable_pattern"
    DURABLE_PREFERENCE = "durable_preference"
    DECLINING = "declining"
    STALE = "stale"
    INSUFFICIENT_DATA = "insufficient_data"
    AMBIGUOUS = "ambiguous"


# Category-aware half-life defaults (in days) aligned with M9 design & MOD-10 categories.
# Decay is exact exponential half-life: recency = 0.5 ** (age_days / half_life_days).
DEFAULT_CATEGORY_HALF_LIFE_DAYS: dict[MemoryCategory, float] = {
    MemoryCategory.PREFERENCE: 90.0,
    MemoryCategory.CONSTRAINT: 90.0,
    MemoryCategory.FACT: 90.0,
    MemoryCategory.PERSON: 90.0,
    MemoryCategory.RELATIONSHIP: 90.0,
    MemoryCategory.LOCATION: 60.0,
    MemoryCategory.PROJECT: 30.0,
    MemoryCategory.WORK: 30.0,
    MemoryCategory.GENERAL: 30.0,
    MemoryCategory.EVENT: 7.0,
}


@dataclass(frozen=True)
class TemporalAnalyzerConfig:
    """Configurable thresholds for M9.3 temporal stability analysis."""

    half_life_by_category: dict[MemoryCategory, float] | None = None
    burst_span_hours_threshold: float = 24.0
    burstiness_threshold: float = 0.85
    regularity_threshold: float = 0.60
    stale_recency_threshold: float = 0.25
    declining_recency_threshold: float = 0.50
    durable_min_duration_days: float = 7.0
    durable_min_episodes: int = 3

    def get_half_life_days(self, category: MemoryCategory) -> float:
        mapping = self.half_life_by_category or DEFAULT_CATEGORY_HALF_LIFE_DAYS
        return mapping.get(category, DEFAULT_CATEGORY_HALF_LIFE_DAYS[MemoryCategory.GENERAL])


@dataclass(frozen=True)
class TemporalProfile:
    """Explainable temporal stability profile for a ``Pattern`` (separate from confidence)."""

    pattern_id: str
    category: MemoryCategory
    classification: TemporalClassification
    observation_count: int
    episode_count: int
    distinct_days: int
    age_days: float
    duration_days: float
    category_half_life_days: float
    category_recency: float
    observation_frequency_per_week: float
    burstiness: float
    regularity: float
    temporal_dispersion: float
    evidence_concentration: float
    window_stability: float
    persistence_score: float
    explanation: str


def compute_half_life_decay(age_days: float, half_life_days: float) -> float:
    """Compute exact exponential half-life decay: ``0.5 ** (age_days / half_life_days)``."""
    if half_life_days <= 0.0:
        raise ValueError("half_life_days must be > 0")
    clamped_age = max(0.0, age_days)
    return round(math.pow(0.5, clamped_age / half_life_days), 4)


def _compute_evidence_concentration(timestamps: Sequence[datetime]) -> float:
    """Max fraction of observations occurring within any 24-hour sliding window."""
    if not timestamps:
        return 0.0
    if len(timestamps) == 1:
        return 1.0
    window = timedelta(hours=24)
    best = 1
    left = 0
    for right, ts_right in enumerate(timestamps):
        while ts_right - timestamps[left] > window:
            left += 1
        best = max(best, right - left + 1)
    return round(best / len(timestamps), 4)


def _compute_regularity(timestamps: Sequence[datetime]) -> float:
    """Regularity in [0, 1] via inverse coefficient of variation of inter-arrival gaps."""
    if len(timestamps) < 3:
        return 0.0
    gaps = [
        max(0.0, (timestamps[i] - timestamps[i - 1]).total_seconds() / 86400.0)
        for i in range(1, len(timestamps))
    ]
    mean_gap = sum(gaps) / len(gaps)
    if mean_gap <= 0.0:
        return 0.0
    variance = sum((g - mean_gap) ** 2 for g in gaps) / len(gaps)
    cv = math.sqrt(variance) / mean_gap
    return round(1.0 / (1.0 + cv), 4)


def _compute_window_stability(
    timestamps: Sequence[datetime],
    first_at: datetime,
    last_at: datetime,
) -> float:
    """Fraction of equal time sub-windows across [first_at, last_at] with >= 1 observation."""
    span_seconds = (last_at - first_at).total_seconds()
    if span_seconds <= 0.0 or len(timestamps) < 2:
        return 0.0
    duration_days = span_seconds / 86400.0
    num_buckets = min(4, max(2, int(duration_days // 7.0) + 1))
    bucket_width = span_seconds / num_buckets
    occupied: set[int] = set()
    for ts in timestamps:
        offset = max(0.0, (ts - first_at).total_seconds())
        idx = min(num_buckets - 1, int(offset / bucket_width))
        occupied.add(idx)
    return round(len(occupied) / num_buckets, 4)


class TemporalStabilityAnalyzer:
    """Deterministic, persistence-independent analyzer for M9.3 temporal intelligence."""

    def __init__(self, config: TemporalAnalyzerConfig | None = None) -> None:
        self._config = config or TemporalAnalyzerConfig()

    @property
    def config(self) -> TemporalAnalyzerConfig:
        return self._config

    def analyze_pattern(
        self,
        pattern: Pattern,
        *,
        now_utc: datetime | None = None,
    ) -> TemporalProfile:
        """Analyze temporal stability and classify ``pattern`` without mutating state."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        timestamps = sorted(ref.occurred_at for ref in pattern.evidence_references)
        if not timestamps:
            timestamps = [pattern.first_observed_at, pattern.last_observed_at]

        obs_count = len(timestamps)
        ep_count = max(pattern.score.recurrence_count, len(pattern.supporting_episode_ids))
        first_at = min(pattern.first_observed_at, timestamps[0])
        last_at = max(pattern.last_observed_at, timestamps[-1])

        age_days = round(max(0.0, (resolved_now - last_at).total_seconds() / 86400.0), 4)
        duration_days = round(max(0.0, (last_at - first_at).total_seconds() / 86400.0), 4)
        distinct_days = len({ts.date() for ts in timestamps})

        half_life = self._config.get_half_life_days(pattern.category)
        cat_recency = compute_half_life_decay(age_days, half_life)

        weeks = max(1.0, duration_days / 7.0)
        freq_per_week = round(obs_count / weeks, 4)

        if obs_count <= 1 or distinct_days <= 1:
            burstiness = 1.0
        else:
            span_comp = math.exp(-duration_days / 5.0)
            day_comp = max(0.0, 1.0 - (distinct_days - 1) / 4.0)
            burstiness = round(min(1.0, max(0.0, 0.5 * span_comp + 0.5 * day_comp)), 4)

        days_factor = min(1.0, max(0, distinct_days - 1) / 4.0)
        span_factor = min(1.0, duration_days / 14.0)
        dispersion = round(0.5 * days_factor + 0.5 * span_factor, 4)

        regularity = _compute_regularity(timestamps)
        concentration = _compute_evidence_concentration(timestamps)
        window_stability = _compute_window_stability(timestamps, first_at, last_at)
        persistence = round(
            0.40 * cat_recency + 0.35 * dispersion + 0.25 * window_stability,
            4,
        )

        classification = self._classify(
            pattern=pattern,
            obs_count=obs_count,
            ep_count=ep_count,
            duration_days=duration_days,
            cat_recency=cat_recency,
            burstiness=burstiness,
            regularity=regularity,
        )

        explanation = (
            f"class={classification.value}; age_d={age_days:.1f}; dur_d={duration_days:.1f}; "
            f"half_life_d={half_life:.0f}; cat_recency={cat_recency:.3f}; "
            f"burst={burstiness:.2f}; reg={regularity:.2f}; persist={persistence:.2f}"
        )

        return TemporalProfile(
            pattern_id=str(pattern.pattern_id),
            category=pattern.category,
            classification=classification,
            observation_count=obs_count,
            episode_count=ep_count,
            distinct_days=distinct_days,
            age_days=age_days,
            duration_days=duration_days,
            category_half_life_days=half_life,
            category_recency=cat_recency,
            observation_frequency_per_week=freq_per_week,
            burstiness=burstiness,
            regularity=regularity,
            temporal_dispersion=dispersion,
            evidence_concentration=concentration,
            window_stability=window_stability,
            persistence_score=persistence,
            explanation=explanation,
        )

    def _classify(
        self,
        *,
        pattern: Pattern,
        obs_count: int,
        ep_count: int,
        duration_days: float,
        cat_recency: float,
        burstiness: float,
        regularity: float,
    ) -> TemporalClassification:
        if pattern.contradictions:
            return TemporalClassification.AMBIGUOUS
        if ep_count < 2 and obs_count < 2:
            if pattern.trust_tier in (TrustTier.USER_EXPLICIT, TrustTier.SYSTEM_VERIFIED):
                return TemporalClassification.ONE_OFF
            return TemporalClassification.INSUFFICIENT_DATA
        if cat_recency < self._config.stale_recency_threshold:
            return TemporalClassification.STALE
        if cat_recency < self._config.declining_recency_threshold:
            return TemporalClassification.DECLINING
        if (duration_days * 24.0) < self._config.burst_span_hours_threshold or (
            burstiness >= self._config.burstiness_threshold
        ):
            return TemporalClassification.SHORT_LIVED_BURST
        if (
            pattern.category in (MemoryCategory.PREFERENCE, MemoryCategory.CONSTRAINT)
            and ep_count >= self._config.durable_min_episodes
            and duration_days >= self._config.durable_min_duration_days
            and burstiness < 0.50
        ):
            return TemporalClassification.DURABLE_PREFERENCE
        if obs_count >= 3 and regularity >= self._config.regularity_threshold and duration_days >= 7.0:
            return TemporalClassification.RECURRING_ROUTINE
        if ep_count >= 2 and duration_days >= 3.0 and burstiness < 0.65:
            return TemporalClassification.STABLE_PATTERN
        return TemporalClassification.EMERGING_PATTERN
