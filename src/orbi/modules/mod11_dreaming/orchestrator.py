"""MOD-11 Milestone 6: Durable, crash-consistent DreamingCycleOrchestrator."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.errors import EmbeddingError
from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    TemporalQueryMode,
    TrustTier,
)
from orbi.modules.mod11_dreaming.adaptive_strategy import (
    AdaptiveStrategyConfig,
    AdaptiveStrategySelector,
    StrategySelectionContext,
)
from orbi.modules.mod11_dreaming.autonomy import (
    ActionProposal,
    AutonomyCoordinator,
    AutonomyLifecycleState,
)
from orbi.modules.mod11_dreaming.candidate_builder import (
    CandidateBuilder,
    CandidateBuilderConfig,
)
from orbi.modules.mod11_dreaming.feedback import FeedbackStorePort
from orbi.modules.mod11_dreaming.temporal import TemporalStabilityAnalyzer
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    ConsolidationResult,
    CycleStageCheckpoint,
    CycleState,
    DreamingCycle,
    DreamingStage,
    Episode,
    EvaluationBatchResult,
    Experience,
    InterpretationStatus,
    MemoryCandidate,
    Pattern,
    PatternEvaluation,
    PatternKind,
    ProvenanceRecord,
)
from orbi.modules.mod11_dreaming.cycle_store import StaleCycleVersionError
from orbi.modules.mod11_dreaming.episode_former import EpisodeFormer
from orbi.modules.mod11_dreaming.evaluator import AuthorizedMemoryBundle, PatternEvaluator
from orbi.modules.mod11_dreaming.pattern_discoverer import PatternDiscoverer
from orbi.modules.mod11_dreaming.personalization import (
    ContinuousPersonalizationEngine,
    PersonalizationDimension,
    PersonalizationProfile,
    PersonalizationSignal,
)
from orbi.modules.mod11_dreaming.ports import (
    CycleStorePort,
    ExperienceSourcePort,
    MemoryGatewayPort,
)

_RETRYABLE_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    TimeoutError,
    ConnectionError,
    RuntimeError,
    EmbeddingError,
)


@dataclass(frozen=True)
class DreamingOrchestratorConfig:
    """Configuration for durable Dreaming cycle execution and leasing."""

    lease_ttl_seconds: int = 300
    experience_limit: int = 500
    include_sensitive: bool = False

    def __post_init__(self) -> None:
        if self.lease_ttl_seconds < 1:
            raise ValueError("lease_ttl_seconds must be >= 1")
        if self.experience_limit < 1:
            raise ValueError("experience_limit must be >= 1")


@dataclass(frozen=True)
class CycleExecutionReport:
    """Structured result of executing or recovering a single Dreaming cycle."""

    cycle: DreamingCycle
    proposals: tuple[MemoryCandidate, ...]
    rejected: tuple[MemoryCandidate, ...]
    consolidation_results: tuple[ConsolidationResult, ...]
    resumed_from_stage: DreamingStage | None = None
    idempotent_replay: bool = False


def _serialize_evaluation(ev: PatternEvaluation) -> dict[str, object]:
    return {
        "pattern_id": str(ev.pattern_id),
        "interpretation_status": ev.interpretation_status.value,
        "pattern_existence_confidence": ev.pattern_existence_confidence,
        "interpretation_confidence": ev.interpretation_confidence,
        "current_preference_confidence": ev.current_preference_confidence,
        "recency": ev.recency,
        "explanation": ev.explanation,
        "contradictions": [c.to_dict() for c in ev.contradictions],
        "memory_comparisons": [
            {
                "memory_unit_id": str(mc.memory_unit_id),
                "relationship": mc.relationship.value,
                "description": mc.description,
                "confidence": mc.confidence,
                "contradiction_type": mc.contradiction_type.value if mc.contradiction_type else None,
            }
            for mc in ev.memory_comparisons
        ],
        "historical_pattern_ids": [str(x) for x in ev.historical_pattern_ids],
        "superseded_by_pattern_id": str(ev.superseded_by_pattern_id) if ev.superseded_by_pattern_id else None,
        "requires_clarification": ev.requires_clarification,
        "context_compatibility": ev.context_compatibility,
        "provenance_experience_ids": [str(x) for x in ev.provenance_experience_ids],
        "provenance_episode_ids": [str(x) for x in ev.provenance_episode_ids],
        "evidence_references": [r.to_dict() for r in ev.evidence_references],
    }


def _deserialize_evaluation(data: dict[str, object]) -> PatternEvaluation:
    from orbi.modules.mod11_dreaming.contracts import (
        Contradiction,
        ContradictionType,
        EvidenceReference,
        MemoryComparison,
        MemoryRelationship,
    )

    return PatternEvaluation(
        pattern_id=UUID(str(data["pattern_id"])),
        interpretation_status=InterpretationStatus(str(data["interpretation_status"])),
        pattern_existence_confidence=float(data["pattern_existence_confidence"]),  # type: ignore[arg-type]
        interpretation_confidence=float(data["interpretation_confidence"]),  # type: ignore[arg-type]
        current_preference_confidence=float(data["current_preference_confidence"]),  # type: ignore[arg-type]
        recency=float(data["recency"]),  # type: ignore[arg-type]
        explanation=str(data["explanation"]),
        contradictions=tuple(Contradiction.from_dict(c) for c in data.get("contradictions", ())),  # type: ignore[attr-defined]
        memory_comparisons=tuple(
            MemoryComparison(
                memory_unit_id=UUID(str(mc["memory_unit_id"])),
                relationship=MemoryRelationship(str(mc["relationship"])),
                description=str(mc["description"]),
                confidence=float(mc["confidence"]),
                contradiction_type=(
                    ContradictionType(str(mc["contradiction_type"]))
                    if mc.get("contradiction_type")
                    else None
                ),
            )
            for mc in data.get("memory_comparisons", ())  # type: ignore[attr-defined]
        ),
        historical_pattern_ids=tuple(UUID(str(x)) for x in data.get("historical_pattern_ids", ())),  # type: ignore[attr-defined]
        superseded_by_pattern_id=(
            UUID(str(data["superseded_by_pattern_id"])) if data.get("superseded_by_pattern_id") else None
        ),
        requires_clarification=bool(data.get("requires_clarification", False)),
        context_compatibility=str(data.get("context_compatibility", "unknown")),
        provenance_experience_ids=tuple(UUID(str(x)) for x in data.get("provenance_experience_ids", ())),  # type: ignore[attr-defined]
        provenance_episode_ids=tuple(UUID(str(x)) for x in data.get("provenance_episode_ids", ())),  # type: ignore[attr-defined]
        evidence_references=tuple(EvidenceReference.from_dict(r) for r in data.get("evidence_references", ())),  # type: ignore[attr-defined]
    )


class DreamingOrchestrator:
    """Coordinates M2-M5 into durable, checkpointed, idempotent Dreaming cycles."""

    def __init__(
        self,
        *,
        cycle_store: CycleStorePort,
        experience_source: ExperienceSourcePort,
        episode_former: EpisodeFormer | None = None,
        pattern_discoverer: PatternDiscoverer | None = None,
        pattern_evaluator: PatternEvaluator | None = None,
        candidate_builder: CandidateBuilder | None = None,
        memory_gateway: MemoryGatewayPort | None = None,
        config: DreamingOrchestratorConfig | None = None,
        strategy_selector: AdaptiveStrategySelector | None = None,
        strategy_config: AdaptiveStrategyConfig | None = None,
        feedback_store: FeedbackStorePort | None = None,
        personalization_engine: ContinuousPersonalizationEngine | None = None,
        autonomy_coordinator: AutonomyCoordinator | None = None,
    ) -> None:
        self._store = cycle_store
        self._experience_source = experience_source
        self._episode_former = episode_former or EpisodeFormer()
        self._pattern_discoverer = pattern_discoverer or PatternDiscoverer()
        self._pattern_evaluator = pattern_evaluator or PatternEvaluator()
        self._candidate_builder = candidate_builder or CandidateBuilder()
        self._memory_gateway = memory_gateway
        self._config = config or DreamingOrchestratorConfig()
        self._strategy_selector = strategy_selector
        self._strategy_config = strategy_config
        self._feedback_store = feedback_store
        self._personalization_engine = personalization_engine or ContinuousPersonalizationEngine()
        self._autonomy_coordinator = autonomy_coordinator

    def initialize_cycle(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        trigger: str = "scheduled",
        idempotency_key: str | None = None,
        now_utc: datetime | None = None,
    ) -> DreamingCycle:
        """Create or idempotently return an existing ``DreamingCycle``."""
        ts = now_utc or datetime.now(timezone.utc)
        resolved_key = idempotency_key or (
            f"dream:{auth_ctx.tenant_id}:{auth_ctx.actor_principal}:"
            f"{window_start.isoformat()}:{window_end.isoformat()}"
        )
        existing = self._store.get_cycle_by_idempotency_key(
            tenant_id=auth_ctx.tenant_id,
            idempotency_key=resolved_key,
        )
        if existing is not None:
            return existing

        cycle_id = uuid5(NAMESPACE_URL, f"orbi:dreaming:cycle:{auth_ctx.tenant_id}:{resolved_key}")
        cycle = DreamingCycle(
            cycle_id=cycle_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            actor_principal=auth_ctx.actor_principal,
            state=CycleState.PENDING,
            trigger=trigger,
            window_start=window_start,
            window_end=window_end,
            idempotency_key=resolved_key,
            created_at=ts,
            updated_at=ts,
        )
        return self._store.create_cycle(cycle)

    def cancel_cycle(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        now_utc: datetime | None = None,
    ) -> DreamingCycle:
        """Cancel a non-terminal Dreaming cycle."""
        cycle = self._store.get_cycle(tenant_id=tenant_id, cycle_id=cycle_id)
        if cycle is None:
            raise KeyError(f"Unknown cycle {cycle_id}")
        cancelled = cycle.transition_to(CycleState.CANCELLED, now_utc=now_utc or datetime.now(timezone.utc))
        return self._store.update_cycle(cancelled, expected_version=cycle.version)

    def run_cycle(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        worker_id: str = "dream-worker-1",
        trigger: str = "scheduled",
        idempotency_key: str | None = None,
        authorized_memory_bundle: AuthorizedMemoryBundle | None = None,
        action_proposals: Sequence[ActionProposal] = (),
        now_utc: datetime | None = None,
    ) -> CycleExecutionReport:
        """Execute or resume a Dreaming cycle with durable stage checkpoints and leasing."""
        ts = now_utc or datetime.now(timezone.utc)
        cycle = self.initialize_cycle(
            auth_ctx=auth_ctx,
            window_start=window_start,
            window_end=window_end,
            trigger=trigger,
            idempotency_key=idempotency_key,
            now_utc=ts,
        )
        if cycle.state == CycleState.COMPLETED:
            saved = tuple(self._store.get_candidates(tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id))
            proposals = tuple(c for c in saved if c.operation != CandidateOperation.REJECT)
            rejected = tuple(c for c in saved if c.operation == CandidateOperation.REJECT)
            return CycleExecutionReport(
                cycle=cycle,
                proposals=proposals,
                rejected=rejected,
                consolidation_results=cycle.consolidation_results,
                idempotent_replay=True,
            )

        if cycle.state == CycleState.CANCELLED:
            return CycleExecutionReport(
                cycle=cycle,
                proposals=(),
                rejected=(),
                consolidation_results=(),
                idempotent_replay=True,
            )

        if cycle.state == CycleState.FAILED and not cycle.retryable_failure:
            return CycleExecutionReport(
                cycle=cycle,
                proposals=(),
                rejected=(),
                consolidation_results=(),
            )

        leased = self._store.acquire_lease(
            tenant_id=auth_ctx.tenant_id,
            cycle_id=cycle.cycle_id,
            worker_id=worker_id,
            lease_ttl_seconds=self._config.lease_ttl_seconds,
            now_utc=ts,
        )
        if leased is None:
            raise RuntimeError(f"Could not acquire worker lease for cycle {cycle.cycle_id}")

        cycle = leased
        lease_token = leased.lease_token
        assert lease_token is not None

        latest_cp = self._store.get_latest_checkpoint(tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id)
        resumed_from = latest_cp.stage if latest_cp is not None else None
        current_stage = DreamingStage.EXPERIENCE_INGESTION

        try:
            # Transition into RUNNING
            if cycle.state != CycleState.RUNNING:
                cycle = self._store.update_cycle(
                    cycle.transition_to(CycleState.RUNNING, now_utc=ts),
                    expected_version=cycle.version,
                )

            # Stage 1: Authorized Experience Retrieval
            current_stage = DreamingStage.EXPERIENCE_INGESTION
            cp_exp = self._store.get_stage_checkpoint(
                tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id, stage=current_stage
            )
            if cp_exp is not None:
                experiences = tuple(
                    Experience.from_dict(d) for d in cp_exp.output_payload.get("experiences", [])
                )
            else:
                experiences = tuple(
                    self._experience_source.fetch_experiences(
                        auth_ctx=auth_ctx,
                        window_start=cycle.window_start,
                        window_end=cycle.window_end,
                        include_sensitive=self._config.include_sensitive,
                        limit=self._config.experience_limit,
                    )
                )
                self._store.save_stage_checkpoint(
                    CycleStageCheckpoint(
                        cycle_id=cycle.cycle_id,
                        tenant_id=auth_ctx.tenant_id,
                        stage=current_stage,
                        stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                        completed_at=ts,
                        output_payload={"experiences": [e.to_dict() for e in experiences]},
                    ),
                    lease_token=lease_token,
                )
                cycle = self._store.update_cycle(
                    replace(
                        cycle,
                        experience_count=len(experiences),
                        checkpoint_stage=current_stage.value,
                        updated_at=ts,
                    ),
                    expected_version=cycle.version,
                )

            # Stage 2: Episode Formation
            current_stage = DreamingStage.EPISODE_FORMATION
            cp_ep = self._store.get_stage_checkpoint(
                tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id, stage=current_stage
            )
            if cp_ep is not None:
                episodes = tuple(Episode.from_dict(d) for d in cp_ep.output_payload.get("episodes", []))
            else:
                ep_res = self._episode_former.form_episodes(
                    experiences,
                    auth_ctx=auth_ctx,
                    include_sensitive=self._config.include_sensitive,
                )
                episodes = ep_res.episodes
                self._store.save_stage_checkpoint(
                    CycleStageCheckpoint(
                        cycle_id=cycle.cycle_id,
                        tenant_id=auth_ctx.tenant_id,
                        stage=current_stage,
                        stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                        completed_at=ts,
                        output_payload={"episodes": [ep.to_dict() for ep in episodes]},
                    ),
                    lease_token=lease_token,
                )
                cycle = self._store.update_cycle(
                    replace(
                        cycle,
                        episode_count=len(episodes),
                        checkpoint_stage=current_stage.value,
                        updated_at=ts,
                    ),
                    expected_version=cycle.version,
                )

            # Stage 3: Pattern Discovery
            current_stage = DreamingStage.PATTERN_DISCOVERY
            cp_pat = self._store.get_stage_checkpoint(
                tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id, stage=current_stage
            )
            if cp_pat is not None:
                patterns = tuple(Pattern.from_dict(d) for d in cp_pat.output_payload.get("patterns", []))
            else:
                existing_mems = ()
                if self._memory_gateway is not None:
                    mem_res = self._memory_gateway.search_existing_memories(
                        auth_ctx=auth_ctx,
                        temporal_mode=TemporalQueryMode.CURRENT,
                        limit=50,
                    )
                    if mem_res.failed_closed:
                        raise RuntimeError(f"MOD10_AUTHZ_FAILED_CLOSED:{mem_res.reason}")
                    existing_mems = mem_res.items
                elif authorized_memory_bundle is not None:
                    existing_mems = authorized_memory_bundle.memories

                pat_res = self._pattern_discoverer.discover_patterns(
                    auth_ctx=auth_ctx,
                    episodes=episodes,
                    experiences=experiences,
                    existing_memories=existing_mems,
                    include_sensitive=self._config.include_sensitive,
                    now_utc=ts,
                )
                patterns = pat_res.patterns
                self._store.save_stage_checkpoint(
                    CycleStageCheckpoint(
                        cycle_id=cycle.cycle_id,
                        tenant_id=auth_ctx.tenant_id,
                        stage=current_stage,
                        stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                        completed_at=ts,
                        output_payload={"patterns": [p.to_dict() for p in patterns]},
                    ),
                    lease_token=lease_token,
                )
                cycle = self._store.update_cycle(
                    replace(
                        cycle,
                        pattern_count=len(patterns),
                        checkpoint_stage=current_stage.value,
                        updated_at=ts,
                    ),
                    expected_version=cycle.version,
                )

            # Stage 4: Evaluation
            current_stage = DreamingStage.EVALUATION
            cp_eval = self._store.get_stage_checkpoint(
                tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id, stage=current_stage
            )
            if cp_eval is not None:
                eval_res = EvaluationBatchResult(
                    evaluations=tuple(
                        _deserialize_evaluation(d) for d in cp_eval.output_payload.get("evaluations", [])
                    ),
                    memory_authz_failed_closed=bool(cp_eval.output_payload.get("memory_authz_failed_closed", False)),
                    memory_authz_reason=str(cp_eval.output_payload.get("memory_authz_reason", "OK")),
                )
            else:
                eval_res = self._pattern_evaluator.evaluate(
                    auth_ctx=auth_ctx,
                    patterns=patterns,
                    memory_gateway=self._memory_gateway,
                    authorized_memory_bundle=authorized_memory_bundle,
                    include_sensitive=self._config.include_sensitive,
                    now_utc=ts,
                )
                if eval_res.memory_authz_failed_closed:
                    raise RuntimeError(f"MOD10_AUTHZ_FAILED_CLOSED:{eval_res.memory_authz_reason}")
                self._store.save_stage_checkpoint(
                    CycleStageCheckpoint(
                        cycle_id=cycle.cycle_id,
                        tenant_id=auth_ctx.tenant_id,
                        stage=current_stage,
                        stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                        completed_at=ts,
                        output_payload={
                            "evaluations": [_serialize_evaluation(e) for e in eval_res.evaluations],
                            "memory_authz_failed_closed": eval_res.memory_authz_failed_closed,
                            "memory_authz_reason": eval_res.memory_authz_reason,
                        },
                    ),
                    lease_token=lease_token,
                )
                cycle = self._store.update_cycle(
                    replace(cycle, checkpoint_stage=current_stage.value, updated_at=ts),
                    expected_version=cycle.version,
                )

            # Stage 5: Candidate Generation
            current_stage = DreamingStage.CANDIDATE_GENERATION
            cp_cand = self._store.get_stage_checkpoint(
                tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id, stage=current_stage
            )
            if cp_cand is not None:
                proposals = tuple(
                    MemoryCandidate.from_dict(d) for d in cp_cand.output_payload.get("proposals", [])
                )
                rejected = tuple(
                    MemoryCandidate.from_dict(d) for d in cp_cand.output_payload.get("rejected", [])
                )
            else:
                feedback_events = (
                    self._feedback_store.list_feedback(auth_ctx=auth_ctx)
                    if self._feedback_store is not None
                    else ()
                )
                strategy_meta: dict[str, str] = {}
                active_builder = self._candidate_builder
                if self._strategy_selector is not None or self._strategy_config is not None:
                    selector = self._strategy_selector or AdaptiveStrategySelector()
                    s_cfg = self._strategy_config or AdaptiveStrategyConfig()
                    t_analyzer = TemporalStabilityAnalyzer()
                    t_profiles = [t_analyzer.analyze_pattern(p, now_utc=ts) for p in patterns]
                    has_contr = any(bool(ev.contradictions) for ev in eval_res.evaluations)
                    all_explicit = bool(patterns) and all(
                        p.trust_tier.value in ("user_explicit", "system_verified") for p in patterns
                    )
                    ctx = StrategySelectionContext(
                        tenant_id=auth_ctx.tenant_id,
                        actor_user_id=auth_ctx.actor_user_id,
                        evidence_count=sum(len(p.supporting_experience_ids) for p in patterns),
                        evidence_sufficient=bool(patterns),
                        explicit_user_confirmation=all_explicit,
                        temporal_classification=(
                            t_profiles[0].classification if t_profiles else None
                        ),
                        burstiness=max((tp.burstiness for tp in t_profiles), default=0.0),
                        category_recency=min((tp.category_recency for tp in t_profiles), default=1.0),
                        has_unresolved_contradiction=has_contr,
                        config=s_cfg,
                    )
                    decision = selector.select(ctx)
                    strategy_meta = {
                        "strategy_kind": decision.selected_strategy.value,
                        "strategy_version": decision.strategy_version,
                        "strategy_priority_rule": decision.priority_rule,
                        "strategy_explanation": decision.explanation,
                    }
                    if not decision.fallback_applied or decision.selected_strategy.value != "standard":
                        base_cfg = self._candidate_builder._config
                        active_builder = CandidateBuilder(
                            CandidateBuilderConfig(
                                min_existence_confidence=decision.parameters.min_existence_confidence,
                                min_recurrence_for_inferred_preference=decision.parameters.min_recurrence_for_inferred_preference,
                                propose_archive_for_outdated_memories=base_cfg.propose_archive_for_outdated_memories,
                                enable_temporal_gating=base_cfg.enable_temporal_gating,
                                min_inferred_category_recency=decision.parameters.min_inferred_category_recency,
                            ),
                            abstraction_port=self._candidate_builder._abstraction_port,
                        )

                cand_res = active_builder.build_candidates(
                    auth_ctx=auth_ctx,
                    cycle_id=cycle.cycle_id,
                    patterns=patterns,
                    evaluation_result=eval_res,
                    include_sensitive=self._config.include_sensitive,
                    feedback_events=feedback_events,
                    now_utc=ts,
                )
                if cand_res.memory_authz_failed_closed:
                    raise RuntimeError(f"MOD10_AUTHZ_FAILED_CLOSED:{cand_res.memory_authz_reason}")
                proposals = cand_res.proposals
                rejected = cand_res.rejected

                # M10: Invoke ContinuousPersonalizationEngine within candidate generation (failure-isolated)
                pers_meta: dict[str, object] = {}
                try:
                    ev_by_pid = {ev.pattern_id: ev for ev in eval_res.evaluations}
                    t_analyzer_m10 = TemporalStabilityAnalyzer()
                    p_signals: list[PersonalizationSignal] = []
                    for pat in patterns:
                        if pat.kind not in (
                            PatternKind.PREFERENCE,
                            PatternKind.BEHAVIOURAL,
                            PatternKind.REPEATED_CORRECTION,
                            PatternKind.WORKFLOW_SUCCESS,
                        ):
                            continue
                        ev = ev_by_pid.get(pat.pattern_id)
                        if ev is None:
                            continue
                        tp = t_analyzer_m10.analyze_pattern(pat, now_utc=ts)
                        dim = (
                            PersonalizationDimension.WORKFLOW
                            if pat.kind == PatternKind.WORKFLOW_SUCCESS
                            else PersonalizationDimension.COMMUNICATION
                        )
                        p_signals.append(
                            PersonalizationSignal(
                                signal_id=pat.pattern_id,
                                tenant_id=auth_ctx.tenant_id,
                                actor_user_id=auth_ctx.actor_user_id,
                                actor_principal=auth_ctx.actor_principal,
                                dimension=dim,
                                key=pat.category.value,
                                value=pat.statement,
                                observed_at=pat.last_observed_at,
                                source_type=pat.evidence_references[0].source_type,
                                evidence_references=pat.evidence_references,
                                trust_tier=pat.trust_tier,
                                is_explicit=(
                                    pat.trust_tier
                                    in (TrustTier.USER_EXPLICIT, TrustTier.SYSTEM_VERIFIED)
                                ),
                                pattern_existence_confidence=ev.pattern_existence_confidence,
                                interpretation_confidence=ev.interpretation_confidence,
                                current_preference_confidence=ev.current_preference_confidence,
                                contextual_scope=pat.contextual_scope,
                                temporal_classification=tp.classification,
                                observation_count=pat.score.recurrence_count,
                                is_sensitive=pat.is_sensitive,
                            )
                        )
                    empty_prof = PersonalizationProfile(
                        profile_id=uuid5(
                            NAMESPACE_URL,
                            f"orbi:m10:profile:{auth_ctx.tenant_id}:{auth_ctx.actor_user_id}",
                        ),
                        tenant_id=auth_ctx.tenant_id,
                        actor_user_id=auth_ctx.actor_user_id,
                        actor_principal=auth_ctx.actor_principal,
                        entries=(),
                        exclusions=(),
                        generated_at=ts,
                        is_baseline_empty=True,
                    )
                    p_res = self._personalization_engine.evaluate_and_propose(
                        auth_ctx=auth_ctx,
                        cycle_id=cycle.cycle_id,
                        signals=tuple(p_signals),
                        existing_profile=empty_prof,
                        feedback_events=feedback_events,
                        include_sensitive=self._config.include_sensitive,
                        now_utc=ts,
                    )
                    existing_keys = {
                        (p.category, p.contextual_scope, p.operation) for p in proposals
                    }
                    extra = tuple(
                        mc
                        for mc in p_res.memory_candidates
                        if (mc.category, mc.contextual_scope, mc.operation) not in existing_keys
                    )
                    if extra:
                        proposals = (*proposals, *extra)
                    pers_meta = {
                        "personalization_decisions_count": len(p_res.decisions),
                        "personalization_proposals_count": len(p_res.proposals),
                        "personalization_disabled_baseline": p_res.is_disabled_baseline,
                    }
                except Exception:
                    pers_meta = {"personalization_error": "isolated_failure_fallback"}

                # M11: Evaluate explicit ActionProposals via AutonomyCoordinator (never auto-converting MemoryCandidates)
                autonomy_meta: dict[str, object] = {}
                if self._autonomy_coordinator is not None and action_proposals:
                    eval_cnt = 0
                    exec_cnt = 0
                    await_cnt = 0
                    denied_cnt = 0
                    try:
                        for ap in action_proposals:
                            evaluated_ap = self._autonomy_coordinator.evaluate_proposal(
                                auth_ctx=auth_ctx,
                                proposal=ap,
                                now_utc=ts,
                            )
                            eval_cnt += 1
                            if (
                                evaluated_ap.lifecycle_state == AutonomyLifecycleState.READY_TO_EXECUTE
                                and not evaluated_ap.requires_human_approval
                            ):
                                rec = self._autonomy_coordinator.execute_proposal(
                                    auth_ctx=auth_ctx,
                                    proposal_id=evaluated_ap.proposal_id,
                                    idempotency_key=f"dream:{cycle.cycle_id}:{evaluated_ap.proposal_id}",
                                    now_utc=ts,
                                )
                                if rec.state == AutonomyLifecycleState.SUCCEEDED:
                                    exec_cnt += 1
                            elif evaluated_ap.lifecycle_state == AutonomyLifecycleState.AWAITING_APPROVAL:
                                await_cnt += 1
                            else:
                                denied_cnt += 1
                        autonomy_meta = {
                            "autonomy_evaluated_count": eval_cnt,
                            "autonomy_executed_count": exec_cnt,
                            "autonomy_pending_approval_count": await_cnt,
                            "autonomy_denied_count": denied_cnt,
                        }
                    except Exception:
                        autonomy_meta = {"autonomy_error": "isolated_failure_fallback"}

                self._store.save_stage_checkpoint(
                    CycleStageCheckpoint(
                        cycle_id=cycle.cycle_id,
                        tenant_id=auth_ctx.tenant_id,
                        stage=current_stage,
                        stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                        completed_at=ts,
                        output_payload={
                            "proposals": [p.to_dict() for p in proposals],
                            "rejected": [r.to_dict() for r in rejected],
                            **strategy_meta,
                            **pers_meta,
                            **autonomy_meta,
                        },
                    ),
                    lease_token=lease_token,
                )
                cycle = self._store.update_cycle(
                    replace(
                        cycle,
                        candidate_count=len(proposals) + len(rejected),
                        checkpoint_stage=current_stage.value,
                        updated_at=ts,
                    ),
                    expected_version=cycle.version,
                )

            # Stage 6: Consolidation Result & Provenance Persistence (no autonomous MOD-10 mutation in M6)
            current_stage = DreamingStage.CONSOLIDATION_RESULT
            all_candidates = (*proposals, *rejected)
            prov_records = tuple(
                ProvenanceRecord(
                    reference_key=f"dreaming:cycle:{cycle.cycle_id}:cand:{c.candidate_id}",
                    cycle_id=cycle.cycle_id,
                    candidate_id=c.candidate_id,
                    tenant_id=auth_ctx.tenant_id,
                    actor_user_id=auth_ctx.actor_user_id,
                    actor_principal=auth_ctx.actor_principal,
                    operation=c.operation,
                    provenance=c.provenance,
                    interpretation_status=c.interpretation_status,
                    historical_pattern_ids=c.historical_pattern_ids,
                    superseded_by_pattern_id=c.superseded_by_pattern_id,
                    reason=c.reason,
                )
                for c in all_candidates
            )
            consolidation_results = tuple(
                ConsolidationResult(
                    candidate_id=c.candidate_id,
                    cycle_id=cycle.cycle_id,
                    operation=c.operation,
                    status=(
                        ConsolidationOutcomeStatus.REJECTED_BY_DREAMING
                        if c.operation == CandidateOperation.REJECT
                        else ConsolidationOutcomeStatus.PROPOSED_PENDING_MOD10
                    ),
                    processed_at=ts,
                    reason=c.reason,
                )
                for c in all_candidates
            )
            self._store.save_candidates_and_provenance(
                tenant_id=auth_ctx.tenant_id,
                cycle_id=cycle.cycle_id,
                candidates=all_candidates,
                provenance_records=prov_records,
                consolidation_results=consolidation_results,
                lease_token=lease_token,
            )
            self._store.save_stage_checkpoint(
                CycleStageCheckpoint(
                    cycle_id=cycle.cycle_id,
                    tenant_id=auth_ctx.tenant_id,
                    stage=current_stage,
                    stage_idempotency_key=f"{cycle.cycle_id}:{current_stage.value}",
                    completed_at=ts,
                    output_payload={
                        "consolidation_results": [r.to_dict() for r in consolidation_results]
                    },
                ),
                lease_token=lease_token,
            )

            # Complete cycle (backfilling all counts in case resumed from checkpoints) and release lease
            completed = replace(
                cycle.transition_to(
                    CycleState.COMPLETED,
                    now_utc=ts,
                    checkpoint_stage=current_stage.value,
                ),
                experience_count=len(experiences),
                episode_count=len(episodes),
                pattern_count=len(patterns),
                candidate_count=len(all_candidates),
                consolidation_results=consolidation_results,
                locked_by=None,
                lease_token=None,
                lease_expires_at=None,
            )
            completed = self._store.update_cycle(completed, expected_version=cycle.version)
            return CycleExecutionReport(
                cycle=completed,
                proposals=proposals,
                rejected=rejected,
                consolidation_results=consolidation_results,
                resumed_from_stage=resumed_from,
            )
        except Exception as exc:
            is_retryable = isinstance(exc, _RETRYABLE_ERRORS)
            target_state = CycleState.RECOVERABLE if is_retryable else CycleState.FAILED
            # Record sanitized failure reason (exception class name only, never raw sensitive content)
            err_code = type(exc).__name__
            err_msg = (
                "MOD10_AUTHZ_FAILED_CLOSED"
                if "MOD10_AUTHZ_FAILED_CLOSED" in str(exc)
                else f"Stage {current_stage.value} failed ({err_code})"
            )
            try:
                latest = self._store.get_cycle(tenant_id=auth_ctx.tenant_id, cycle_id=cycle.cycle_id)
                if latest is not None and latest.lease_token == lease_token:
                    failed_cycle = replace(
                        latest.transition_to(
                            target_state,
                            now_utc=datetime.now(timezone.utc),
                            checkpoint_stage=latest.checkpoint_stage,
                            error_code=err_code,
                            error_message=err_msg,
                        ),
                        retryable_failure=is_retryable,
                        locked_by=None,
                        lease_token=None,
                        lease_expires_at=None,
                    )
                    self._store.update_cycle(failed_cycle, expected_version=latest.version)
            except StaleCycleVersionError:
                pass
            raise

    def reconcile_interrupted_cycles(
        self,
        *,
        worker_id: str,
        limit: int = 5,
        now_utc: datetime | None = None,
    ) -> dict[str, int]:
        """Reclaim expired leases and resume eligible interrupted cycles."""
        ts = now_utc or datetime.now(timezone.utc)
        reclaimed = self._store.reclaim_expired_leases(now_utc=ts)
        recoverable = self._store.list_recoverable_cycles(limit=limit)
        resumed = 0
        failed = 0
        for cyc in recoverable:
            auth_ctx = MemoryAuthContext(
                tenant_id=cyc.tenant_id,
                actor_user_id=cyc.actor_user_id,
                actor_principal=cyc.actor_principal,
            )
            try:
                self.run_cycle(
                    auth_ctx=auth_ctx,
                    window_start=cyc.window_start,
                    window_end=cyc.window_end,
                    worker_id=worker_id,
                    trigger="recovery",
                    idempotency_key=cyc.idempotency_key,
                    now_utc=ts,
                )
                resumed += 1
            except Exception:
                failed += 1
        return {
            "leases_reclaimed": len(reclaimed),
            "cycles_resumed": resumed,
            "cycles_failed": failed,
        }
