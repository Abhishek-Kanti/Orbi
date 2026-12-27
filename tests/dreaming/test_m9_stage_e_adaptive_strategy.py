"""Tests for MOD-11 M9 Stage E: Adaptive Learning Strategy (M9.5)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, TrustTier
from orbi.modules.mod11_dreaming import (
    AdaptiveStrategyConfig,
    AdaptiveStrategyKind,
    AdaptiveStrategySelector,
    CycleState,
    DreamingOrchestrator,
    DreamingStage,
    Experience,
    ExperienceSourceType,
    FeedbackSignalKind,
    InMemoryCycleStore,
    LearningQualityEvaluator,
    StrategyEffectivenessEvaluator,
    StrategyLifecycleState,
    StrategyParameters,
    StrategyRegistry,
    StrategySelectionContext,
    build_adaptive_strategy_golden_dataset,
    build_all_golden_datasets,
)
from orbi.modules.mod11_dreaming.ports import ExperienceSourcePort

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m9e:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m9e:user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal="user:m9e")


class _StubSource(ExperienceSourcePort):
    def __init__(self, items: tuple[Experience, ...]) -> None:
        self._items = items

    def fetch_experiences(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        include_sensitive: bool = False,
        limit: int = 500,
    ) -> tuple[Experience, ...]:
        return tuple(
            e
            for e in self._items
            if e.tenant_id == auth_ctx.tenant_id and e.actor_user_id == auth_ctx.actor_user_id
        )[:limit]


def test_parameter_bounds_and_config_validation() -> None:
    with pytest.raises(ValueError):
        StrategyParameters(min_existence_confidence=0.10)
    with pytest.raises(ValueError):
        StrategyParameters(min_recurrence_for_inferred_preference=1)
    with pytest.raises(ValueError):
        StrategyParameters(min_inferred_category_recency=0.95)
    with pytest.raises(ValueError):
        AdaptiveStrategyConfig(max_evaluation_overhead_ms=1)
    with pytest.raises(ValueError):
        AdaptiveStrategyConfig(permitted_strategies=())


def test_registry_lifecycle_deprecation_and_reversibility() -> None:
    reg = StrategyRegistry()
    selector = AdaptiveStrategySelector(reg)
    ctx = StrategySelectionContext(
        tenant_id=_TENANT,
        actor_user_id=_USER,
        evidence_count=3,
        evidence_sufficient=True,
        explicit_user_confirmation=False,
        has_unresolved_contradiction=True,
    )
    assert selector.select(ctx).selected_strategy == AdaptiveStrategyKind.CONTRADICTION_FOCUSED

    # Deprecating CONTRADICTION_FOCUSED causes deterministic fallback to STANDARD
    reg.set_lifecycle_state(AdaptiveStrategyKind.CONTRADICTION_FOCUSED, StrategyLifecycleState.DEPRECATED)
    fb_dec = selector.select(ctx)
    assert fb_dec.selected_strategy == AdaptiveStrategyKind.STANDARD
    assert fb_dec.fallback_applied is True
    assert "deprecated" in (fb_dec.fallback_reason or "")

    # Re-enabling restores CONTRADICTION_FOCUSED (reversibility)
    reg.set_lifecycle_state(AdaptiveStrategyKind.CONTRADICTION_FOCUSED, StrategyLifecycleState.AVAILABLE)
    assert selector.select(ctx).selected_strategy == AdaptiveStrategyKind.CONTRADICTION_FOCUSED

    # STANDARD cannot be disabled
    with pytest.raises(ValueError):
        reg.set_lifecycle_state(AdaptiveStrategyKind.STANDARD, StrategyLifecycleState.DISABLED)


def test_effectiveness_evaluator_and_anti_loop_safeguards() -> None:
    evaluator = LearningQualityEvaluator()
    scenarios = build_all_golden_datasets()
    baseline_report = evaluator.evaluate_golden_dataset(scenarios, evaluated_at=_NOW)
    eff_eval = StrategyEffectivenessEvaluator(min_samples_required=10)

    # Sufficient sample comparison
    res = eff_eval.compare_reports(
        strategy=AdaptiveStrategyKind.STANDARD,
        strategy_version="m9.5-v1",
        baseline_report=baseline_report,
        strategy_report=baseline_report,
        label_source="synthetic_benchmark",
    )
    assert res.is_conclusive is True
    assert res.verdict == "neutral"

    # Insufficient sample size -> inconclusive
    small_report = evaluator.evaluate_golden_dataset(scenarios[:3], evaluated_at=_NOW)
    small_res = eff_eval.compare_reports(
        strategy=AdaptiveStrategyKind.CONSERVATIVE,
        strategy_version="m9.5-v1",
        baseline_report=small_report,
        strategy_report=small_report,
        label_source="synthetic_benchmark",
    )
    assert small_res.is_conclusive is False
    assert small_res.verdict == "inconclusive"


def test_orchestrator_production_integration_records_strategy_checkpoint() -> None:
    store = InMemoryCycleStore()
    exps = (
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m9e:e1"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r1",
            occurred_at=_NOW - timedelta(days=5),
            summary="I prefer concise responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m9e:e2"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r2",
            occurred_at=_NOW - timedelta(days=1),
            summary="I prefer concise responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
    )
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=_StubSource(exps),
        strategy_selector=AdaptiveStrategySelector(),
        strategy_config=AdaptiveStrategyConfig(enabled=True),
    )
    report = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        now_utc=_NOW,
    )
    assert report.cycle.state == CycleState.COMPLETED
    assert len(report.proposals) == 1
    cp = store.get_stage_checkpoint(
        tenant_id=_TENANT,
        cycle_id=report.cycle.cycle_id,
        stage=DreamingStage.CANDIDATE_GENERATION,
    )
    assert cp is not None
    assert cp.output_payload["strategy_kind"] == AdaptiveStrategyKind.STANDARD.value
    assert cp.output_payload["strategy_version"] == "m9.5-v1"


def test_30_adaptive_golden_scenarios_and_determinism() -> None:
    scenarios = build_adaptive_strategy_golden_dataset()
    assert len(scenarios) == 30
    selector = AdaptiveStrategySelector()

    for s in scenarios:
        d1 = selector.select(s.context)
        d2 = selector.select(s.context)
        assert d1 == d2  # deterministic
        assert d1.selected_strategy == s.expected_strategy, f"{s.scenario_id}: got {d1.selected_strategy}"
        if s.expected_fallback:
            assert d1.fallback_applied is True, f"{s.scenario_id}: expected fallback"
        if s.expected_priority_rule is not None:
            assert d1.priority_rule == s.expected_priority_rule
        assert d1.strategy_version == "m9.5-v1"
        assert d1.explanation
