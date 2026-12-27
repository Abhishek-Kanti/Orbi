"""MOD-11 M10: Governed Continuous Personalization Domain, Engine & Consumer Provider.

Builds evidence-backed, context-aware, reversible personalization profiles and
proposals from authorized MOD-10 memories, M9-B temporal stability, M9-C feedback,
M9-D calibration diagnostics, and M9-E adaptive strategies.

Hard boundary: M10 never directly mutates MOD-10 authoritative memory, never
bypasses M8 review or MOD-10 governance, and fails closed on authorization errors.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import StrEnum
import hashlib
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryCategory,
    MemoryUnit,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.adaptive_strategy import (
    AdaptiveStrategyConfig,
    AdaptiveStrategyKind,
    AdaptiveStrategySelector,
    StrategySelectionContext,
)
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    EvidenceReference,
    ExperienceSourceType,
    MemoryCandidate,
    Provenance,
)
from orbi.modules.mod11_dreaming.feedback import (
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackSignalKind,
    FeedbackStorePort,
    FeedbackType,
    compute_claim_content_hash,
)
from orbi.modules.mod11_dreaming.ports import MemoryGatewayPort
from orbi.modules.mod11_dreaming.temporal import (
    DEFAULT_CATEGORY_HALF_LIFE_DAYS,
    TemporalClassification,
    compute_half_life_decay,
)


# ---------------------------------------------------------------------------
# Stage B: Personalization Domain Contracts & Lifecycle
# ---------------------------------------------------------------------------


class PersonalizationDimension(StrEnum):
    """Supported personalization dimensions aligned with Orbi's memory ontology."""

    COMMUNICATION = "communication"
    RESPONSE_DETAIL = "response_detail"
    FORMATTING = "formatting"
    INTERACTION = "interaction"
    WORKFLOW = "workflow"
    CONSTRAINT = "constraint"
    EXCLUSION = "exclusion"


class PersonalizationLifecycleState(StrEnum):
    """Explicit lifecycle states for personalization entries and proposals."""

    EVIDENCE_COLLECTION = "EVIDENCE_COLLECTION"
    SIGNAL_EXTRACTION = "SIGNAL_EXTRACTION"
    CANDIDATE = "CANDIDATE"
    EVALUATION = "EVALUATION"
    REVIEW_PENDING = "REVIEW_PENDING"
    ACTIVE = "ACTIVE"
    REVISED = "REVISED"
    SUPERSEDED = "SUPERSEDED"
    EXPIRED = "EXPIRED"
    WITHDRAWN = "WITHDRAWN"


ALLOWED_PERSONALIZATION_TRANSITIONS: dict[
    PersonalizationLifecycleState, frozenset[PersonalizationLifecycleState]
] = {
    PersonalizationLifecycleState.EVIDENCE_COLLECTION: frozenset(
        {PersonalizationLifecycleState.SIGNAL_EXTRACTION}
    ),
    PersonalizationLifecycleState.SIGNAL_EXTRACTION: frozenset(
        {PersonalizationLifecycleState.CANDIDATE}
    ),
    PersonalizationLifecycleState.CANDIDATE: frozenset(
        {PersonalizationLifecycleState.EVALUATION, PersonalizationLifecycleState.WITHDRAWN}
    ),
    PersonalizationLifecycleState.EVALUATION: frozenset(
        {
            PersonalizationLifecycleState.REVIEW_PENDING,
            PersonalizationLifecycleState.ACTIVE,
            PersonalizationLifecycleState.WITHDRAWN,
        }
    ),
    PersonalizationLifecycleState.REVIEW_PENDING: frozenset(
        {PersonalizationLifecycleState.ACTIVE, PersonalizationLifecycleState.WITHDRAWN}
    ),
    PersonalizationLifecycleState.ACTIVE: frozenset(
        {
            PersonalizationLifecycleState.REVISED,
            PersonalizationLifecycleState.SUPERSEDED,
            PersonalizationLifecycleState.EXPIRED,
            PersonalizationLifecycleState.WITHDRAWN,
        }
    ),
    PersonalizationLifecycleState.REVISED: frozenset(
        {
            PersonalizationLifecycleState.ACTIVE,
            PersonalizationLifecycleState.SUPERSEDED,
            PersonalizationLifecycleState.WITHDRAWN,
        }
    ),
    PersonalizationLifecycleState.SUPERSEDED: frozenset(),
    PersonalizationLifecycleState.EXPIRED: frozenset(),
    PersonalizationLifecycleState.WITHDRAWN: frozenset(),
}


def validate_personalization_transition(
    current: PersonalizationLifecycleState,
    target: PersonalizationLifecycleState,
) -> None:
    """Validate a personalization lifecycle transition, raising ``ValueError`` if illegal."""
    allowed = ALLOWED_PERSONALIZATION_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise ValueError(
            f"Invalid personalization transition: {current.value} -> {target.value}"
        )


class PersonalizationOperation(StrEnum):
    """Proposed operation against a user's personalization profile."""

    CREATE = "CREATE"
    UPDATE = "UPDATE"
    SUPERSEDE = "SUPERSEDE"
    EXPIRE = "EXPIRE"
    WITHDRAW = "WITHDRAW"
    NO_OP = "NO_OP"


class PersonalizationDecisionOutcome(StrEnum):
    """Deterministic governance-aware outcome for a personalization proposal."""

    ACCEPTED_FOR_GOVERNANCE = "ACCEPTED_FOR_GOVERNANCE"
    DEFERRED = "DEFERRED"
    CLARIFICATION_REQUIRED = "CLARIFICATION_REQUIRED"
    REJECTED = "REJECTED"
    SUPERSEDED = "SUPERSEDED"
    EXPIRED = "EXPIRED"
    NO_OP = "NO_OP"


@dataclass(frozen=True)
class PersonalizationSignal:
    """Normalized, provenance-backed personalization signal."""

    signal_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    dimension: PersonalizationDimension
    key: str
    value: str
    observed_at: datetime
    source_type: ExperienceSourceType
    evidence_references: tuple[EvidenceReference, ...]
    trust_tier: TrustTier
    is_explicit: bool
    pattern_existence_confidence: float
    interpretation_confidence: float
    current_preference_confidence: float
    contextual_scope: str | None = None
    temporal_classification: TemporalClassification | None = None
    feedback_signal: FeedbackSignalKind = FeedbackSignalKind.INSUFFICIENT_FEEDBACK
    observation_count: int = 1
    is_temporary: bool = False
    is_sensitive: bool = False
    superseded: bool = False
    invalidation_reason: str | None = None

    def __post_init__(self) -> None:
        if self.observed_at.tzinfo is None or self.observed_at.utcoffset() is None:
            raise ValueError("PersonalizationSignal.observed_at must be timezone-aware")
        if not self.key.strip() or not self.value.strip():
            raise ValueError("PersonalizationSignal.key and value must not be empty")
        if not self.evidence_references:
            raise ValueError("PersonalizationSignal.evidence_references must not be empty")
        for score_name, val in (
            ("pattern_existence_confidence", self.pattern_existence_confidence),
            ("interpretation_confidence", self.interpretation_confidence),
            ("current_preference_confidence", self.current_preference_confidence),
        ):
            if not (0.0 <= val <= 1.0):
                raise ValueError(f"{score_name} must be in [0.0, 1.0]")
        if self.observation_count < 1:
            raise ValueError("observation_count must be >= 1")
        if not self.is_sensitive:
            scrubbed, detected = scrub_tier_a_secrets(self.value)
            if detected or scrubbed != self.value:
                raise ValueError("PersonalizationSignal.value must not contain Tier-A secrets")


@dataclass(frozen=True)
class PersonalizationEntry:
    """Single active or historical entry in a user's ``PersonalizationProfile``."""

    entry_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    dimension: PersonalizationDimension
    key: str
    value: str
    trust_tier: TrustTier
    is_explicit: bool
    confidence: float
    lifecycle_state: PersonalizationLifecycleState
    valid_from: datetime
    last_reinforced_at: datetime
    contextual_scope: str | None = None
    source_memory_unit_id: UUID | None = None
    valid_to: datetime | None = None
    version: int = 1
    is_sensitive: bool = False
    explanation: str = ""


@dataclass(frozen=True)
class PersonalizationProfile:
    """Evidence-backed personalization state for one user within one tenant."""

    profile_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    entries: tuple[PersonalizationEntry, ...]
    exclusions: tuple[str, ...]
    generated_at: datetime
    profile_version: int = 1
    is_baseline_empty: bool = False

    def resolve_for_context(
        self,
        *,
        dimension: PersonalizationDimension,
        key: str,
        contextual_scope: str | None = None,
    ) -> PersonalizationEntry | None:
        """Context-aware lookup with conservative ambiguity & global fallback rules."""
        active = [
            e
            for e in self.entries
            if e.lifecycle_state == PersonalizationLifecycleState.ACTIVE
            and e.dimension == dimension
            and e.key == key
            and e.key not in self.exclusions
        ]
        if not active:
            return None

        # 1. Exact context match
        if contextual_scope is not None:
            exact = [e for e in active if e.contextual_scope == contextual_scope]
            if len(exact) == 1:
                return exact[0]
            if len(exact) > 1:
                # Conflicting entries in exact same scope -> fail conservatively
                vals = {e.value for e in exact}
                if len(vals) > 1:
                    return None
                return max(exact, key=lambda e: (e.is_explicit, e.confidence))

        # 2. Global fallback (contextual_scope is None) only if sufficiently reliable
        global_entries = [e for e in active if e.contextual_scope is None]
        if len(global_entries) == 1:
            g = global_entries[0]
            if g.is_explicit or g.confidence >= 0.65:
                return g
        return None


@dataclass(frozen=True)
class PersonalizationProposal:
    """Proposed personalization profile change routed through M8/MOD-10 governance."""

    proposal_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    operation: PersonalizationOperation
    dimension: PersonalizationDimension
    key: str
    value: str
    contextual_scope: str | None
    trust_tier: TrustTier
    is_explicit: bool
    confidence: float
    signals: tuple[PersonalizationSignal, ...]
    reason: str
    target_entry_id: UUID | None = None
    target_memory_unit_id: UUID | None = None
    memory_candidate: MemoryCandidate | None = None


@dataclass(frozen=True)
class PersonalizationDecision:
    """Explainable decision for a personalization signal or proposal."""

    decision_id: UUID
    proposal_id: UUID | None
    outcome: PersonalizationDecisionOutcome
    operation: PersonalizationOperation
    requires_clarification: bool
    explanation: str
    strategy_used: AdaptiveStrategyKind
    lifecycle_state: PersonalizationLifecycleState
    decided_at: datetime


@dataclass(frozen=True)
class PersonalizationConfig:
    """Validated configuration controlling M10 continuous personalization."""

    enabled: bool = True
    permitted_dimensions: tuple[PersonalizationDimension, ...] = tuple(PersonalizationDimension)
    min_inferred_evidence_count: int = 2
    min_confidence_for_proposal: float = 0.55
    min_recency_for_active: float = 0.35
    max_changes_per_cycle: int = 10
    hysteresis_confidence_margin: float = 0.10
    ask_cooldown_hours: float = 168.0
    adaptive_strategy_config: AdaptiveStrategyConfig = AdaptiveStrategyConfig()

    def __post_init__(self) -> None:
        if not self.permitted_dimensions:
            raise ValueError("permitted_dimensions must not be empty")
        if self.min_inferred_evidence_count < 2:
            raise ValueError("min_inferred_evidence_count must be >= 2")
        if not (0.0 <= self.min_confidence_for_proposal <= 1.0):
            raise ValueError("min_confidence_for_proposal must be in [0.0, 1.0]")
        if not (0.0 <= self.min_recency_for_active <= 1.0):
            raise ValueError("min_recency_for_active must be in [0.0, 1.0]")
        if self.max_changes_per_cycle < 1:
            raise ValueError("max_changes_per_cycle must be >= 1")
        if not (0.0 <= self.hysteresis_confidence_margin <= 0.5):
            raise ValueError("hysteresis_confidence_margin must be in [0.0, 0.5]")


@dataclass(frozen=True)
class PersonalizationCycleResult:
    """Output of one ``ContinuousPersonalizationEngine.evaluate_and_propose`` run."""

    proposals: tuple[PersonalizationProposal, ...]
    decisions: tuple[PersonalizationDecision, ...]
    memory_candidates: tuple[MemoryCandidate, ...]
    filtered_unauthorized_count: int = 0
    filtered_untrusted_count: int = 0
    filtered_sensitive_count: int = 0
    is_disabled_baseline: bool = False


# ---------------------------------------------------------------------------
# Stage C: Continuous Personalization Engine
# ---------------------------------------------------------------------------


def _to_memory_category(dimension: PersonalizationDimension) -> MemoryCategory:
    if dimension == PersonalizationDimension.CONSTRAINT:
        return MemoryCategory.CONSTRAINT
    if dimension == PersonalizationDimension.WORKFLOW:
        return MemoryCategory.WORK
    return MemoryCategory.PREFERENCE


def _build_memory_candidate(
    *,
    auth_ctx: MemoryAuthContext,
    cycle_id: UUID,
    signal: PersonalizationSignal,
    operation: CandidateOperation,
    target_memory_unit_id: UUID | None,
    reason: str,
    requires_clarification: bool,
    now_utc: datetime,
) -> MemoryCandidate:
    ev_refs = signal.evidence_references
    exp_ids = tuple(dict.fromkeys(r.experience_id for r in ev_refs))
    ep_ids = tuple(dict.fromkeys(r.episode_id for r in ev_refs if r.episode_id is not None))
    src_types = tuple(dict.fromkeys(r.source_type for r in ev_refs))
    earliest = min(r.occurred_at for r in ev_refs)
    latest = max(r.occurred_at for r in ev_refs)
    scope_prefix = f"[{signal.contextual_scope}] " if signal.contextual_scope else ""
    content = f"{scope_prefix}User preference ({signal.dimension.value}:{signal.key}): {signal.value}"
    cand_id = uuid5(
        NAMESPACE_URL,
        f"orbi:m10:cand:{cycle_id}:{signal.signal_id}:{operation.value}",
    )
    return MemoryCandidate(
        candidate_id=cand_id,
        tenant_id=auth_ctx.tenant_id,
        actor_user_id=auth_ctx.actor_user_id,
        actor_principal=auth_ctx.actor_principal,
        operation=operation,
        content=content,
        summary=content[:120],
        category=_to_memory_category(signal.dimension),
        confidence=signal.current_preference_confidence,
        importance=signal.pattern_existence_confidence,
        provenance=Provenance(
            cycle_id=cycle_id,
            source_experience_ids=exp_ids,
            source_episode_ids=ep_ids,
            evidence_references=ev_refs,
            source_types=src_types,
            earliest_observed_at=earliest,
            latest_observed_at=latest,
            consolidation_timestamp=now_utc,
        ),
        reason=reason,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        is_sensitive=signal.is_sensitive,
        trust_tier=signal.trust_tier,
        target_memory_unit_id=target_memory_unit_id,
        explicit_user_confirmation=signal.is_explicit,
        contextual_scope=signal.contextual_scope,
        recurrence_count=max(2, signal.observation_count) if not signal.is_explicit else signal.observation_count,
        pattern_existence_confidence=signal.pattern_existence_confidence,
        interpretation_confidence=signal.interpretation_confidence,
        current_preference_confidence=signal.current_preference_confidence,
        requires_clarification=requires_clarification,
    )


class ContinuousPersonalizationEngine:
    """Evidence-backed, hysteresis-guarded continuous personalization engine."""

    def __init__(
        self,
        config: PersonalizationConfig | None = None,
        *,
        strategy_selector: AdaptiveStrategySelector | None = None,
    ) -> None:
        self._config = config or PersonalizationConfig()
        self._strategy_selector = strategy_selector or AdaptiveStrategySelector()

    @property
    def config(self) -> PersonalizationConfig:
        return self._config

    def evaluate_and_propose(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cycle_id: UUID,
        signals: Sequence[PersonalizationSignal],
        existing_profile: PersonalizationProfile,
        feedback_events: Sequence[FeedbackEvent] = (),
        include_sensitive: bool = False,
        now_utc: datetime | None = None,
    ) -> PersonalizationCycleResult:
        """Evaluate signals against ``existing_profile`` and produce governed proposals."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        if not self._config.enabled:
            return PersonalizationCycleResult(
                proposals=(),
                decisions=(),
                memory_candidates=(),
                is_disabled_baseline=True,
            )

        if (
            existing_profile.tenant_id != auth_ctx.tenant_id
            or existing_profile.actor_user_id != auth_ctx.actor_user_id
        ):
            raise PermissionError("PersonalizationProfile ownership does not match auth_ctx")

        filtered_unauth = 0
        filtered_untrusted = 0
        filtered_sens = 0
        proposals: list[PersonalizationProposal] = []
        decisions: list[PersonalizationDecision] = []
        candidates: list[MemoryCandidate] = []

        # Index active feedback by claim hash for fast lookup
        scoped_fb = [
            ev
            for ev in feedback_events
            if ev.tenant_id == auth_ctx.tenant_id
            and ev.actor_user_id == auth_ctx.actor_user_id
            and ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE
            and ev.trust_tier != TrustTier.UNTRUSTED_EXTERNAL
        ]

        for sig in signals:
            if sig.tenant_id != auth_ctx.tenant_id or sig.actor_user_id != auth_ctx.actor_user_id:
                filtered_unauth += 1
                continue
            if sig.trust_tier == TrustTier.UNTRUSTED_EXTERNAL:
                filtered_untrusted += 1
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.REJECTED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation="untrusted_external_signal_rejected",
                        strategy_used=AdaptiveStrategyKind.CONSERVATIVE,
                        lifecycle_state=PersonalizationLifecycleState.WITHDRAWN,
                        decided_at=resolved_now,
                    )
                )
                continue
            if sig.is_sensitive and not include_sensitive:
                filtered_sens += 1
                continue
            if sig.dimension not in self._config.permitted_dimensions or sig.key in existing_profile.exclusions:
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.REJECTED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation="dimension_or_key_excluded_by_policy",
                        strategy_used=AdaptiveStrategyKind.STANDARD,
                        lifecycle_state=PersonalizationLifecycleState.WITHDRAWN,
                        decided_at=resolved_now,
                    )
                )
                continue
            if sig.superseded:
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.SUPERSEDED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation=sig.invalidation_reason or "signal_already_superseded",
                        strategy_used=AdaptiveStrategyKind.STANDARD,
                        lifecycle_state=PersonalizationLifecycleState.SUPERSEDED,
                        decided_at=resolved_now,
                    )
                )
                continue

            age_days = max(0.0, (resolved_now - sig.observed_at).total_seconds() / 86400.0)
            cat_recency = compute_half_life_decay(
                age_days,
                DEFAULT_CATEGORY_HALF_LIFE_DAYS.get(_to_memory_category(sig.dimension), 90.0),
            )

            strat = self._strategy_selector.select(
                StrategySelectionContext(
                    tenant_id=auth_ctx.tenant_id,
                    actor_user_id=auth_ctx.actor_user_id,
                    evidence_count=sig.observation_count,
                    evidence_sufficient=(
                        sig.is_explicit or sig.observation_count >= self._config.min_inferred_evidence_count
                    ),
                    explicit_user_confirmation=sig.is_explicit,
                    temporal_classification=sig.temporal_classification,
                    category_recency=cat_recency,
                    feedback_signal=sig.feedback_signal,
                    config=self._config.adaptive_strategy_config,
                )
            )

            # Anti-overpersonalization guards
            if sig.is_temporary:
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.DEFERRED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation="temporary_preference_not_promoted_to_profile",
                        strategy_used=strat.selected_strategy,
                        lifecycle_state=PersonalizationLifecycleState.EVALUATION,
                        decided_at=resolved_now,
                    )
                )
                continue

            if not sig.is_explicit:
                if sig.observation_count < max(
                    self._config.min_inferred_evidence_count,
                    strat.parameters.min_recurrence_for_inferred_preference,
                ):
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.DEFERRED,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=False,
                            explanation="single_or_insufficient_inferred_observation",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.EVIDENCE_COLLECTION,
                            decided_at=resolved_now,
                        )
                    )
                    continue
                if sig.temporal_classification in (
                    TemporalClassification.SHORT_LIVED_BURST,
                    TemporalClassification.STALE,
                ) or cat_recency < self._config.min_recency_for_active:
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.DEFERRED,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=False,
                            explanation="temporally_unstable_or_stale_signal",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.EXPIRED,
                            decided_at=resolved_now,
                        )
                    )
                    continue
                if sig.current_preference_confidence < max(
                    self._config.min_confidence_for_proposal,
                    strat.parameters.min_existence_confidence,
                ):
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.DEFERRED,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=False,
                            explanation="confidence_below_strategy_threshold",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.EVALUATION,
                            decided_at=resolved_now,
                        )
                    )
                    continue

            # Feedback suppression check
            claim_hash = compute_claim_content_hash(
                f"{sig.dimension.value}:{sig.key}:{sig.value}"
            )
            matching_reject = any(
                ev.feedback_type in (FeedbackType.REJECTED, FeedbackType.POST_APPROVAL_CORRECTION)
                and ev.contextual_scope == sig.contextual_scope
                and ev.content_hash == claim_hash
                for ev in scoped_fb
            )
            if (
                matching_reject
                or sig.feedback_signal
                in (
                    FeedbackSignalKind.EXACT_CLAIM_COOLDOWN,
                    FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY,
                )
            ) and not sig.is_explicit:
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.REJECTED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation="suppressed_by_prior_negative_feedback",
                        strategy_used=strat.selected_strategy,
                        lifecycle_state=PersonalizationLifecycleState.WITHDRAWN,
                        decided_at=resolved_now,
                    )
                )
                continue

            # Compare against existing profile entry in the EXACT same contextual_scope
            existing_exact = next(
                (
                    e
                    for e in existing_profile.entries
                    if e.lifecycle_state == PersonalizationLifecycleState.ACTIVE
                    and e.dimension == sig.dimension
                    and e.key == sig.key
                    and e.contextual_scope == sig.contextual_scope
                ),
                None,
            )

            if existing_exact is not None:
                if existing_exact.value.strip().lower() == sig.value.strip().lower():
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.NO_OP,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=False,
                            explanation="profile_entry_already_matches_no_update_needed",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.ACTIVE,
                            decided_at=resolved_now,
                        )
                    )
                    continue

                # Never let weaker inferred signal overwrite an explicit established preference
                if existing_exact.is_explicit and not sig.is_explicit:
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.CLARIFICATION_REQUIRED,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=True,
                            explanation="inferred_signal_cannot_override_explicit_preference",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.EVALUATION,
                            decided_at=resolved_now,
                        )
                    )
                    continue

                # Change hysteresis for inferred-vs-inferred conflicts
                if not sig.is_explicit and (
                    sig.current_preference_confidence
                    < existing_exact.confidence + self._config.hysteresis_confidence_margin
                ):
                    decisions.append(
                        PersonalizationDecision(
                            decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                            proposal_id=None,
                            outcome=PersonalizationDecisionOutcome.DEFERRED,
                            operation=PersonalizationOperation.NO_OP,
                            requires_clarification=False,
                            explanation="hysteresis_margin_prevents_profile_oscillation",
                            strategy_used=strat.selected_strategy,
                            lifecycle_state=PersonalizationLifecycleState.EVALUATION,
                            decided_at=resolved_now,
                        )
                    )
                    continue

                op = PersonalizationOperation.SUPERSEDE if sig.is_explicit else PersonalizationOperation.UPDATE
                cand_op = CandidateOperation.UPDATE if existing_exact.source_memory_unit_id else CandidateOperation.CREATE
                reason = "explicit_preference_evolution_supersession" if sig.is_explicit else "stronger_inferred_preference_update"
                req_clar = (
                    sig.feedback_signal == FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD
                    or strat.parameters.force_clarification_on_ambiguous
                )
            else:
                op = PersonalizationOperation.CREATE
                cand_op = CandidateOperation.CREATE
                reason = "new_evidence_backed_personalization_entry"
                req_clar = sig.feedback_signal == FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD

            if len(proposals) >= self._config.max_changes_per_cycle:
                decisions.append(
                    PersonalizationDecision(
                        decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                        proposal_id=None,
                        outcome=PersonalizationDecisionOutcome.DEFERRED,
                        operation=PersonalizationOperation.NO_OP,
                        requires_clarification=False,
                        explanation="max_changes_per_cycle_budget_reached",
                        strategy_used=strat.selected_strategy,
                        lifecycle_state=PersonalizationLifecycleState.CANDIDATE,
                        decided_at=resolved_now,
                    )
                )
                continue

            prop_id = uuid5(NAMESPACE_URL, f"orbi:m10:prop:{cycle_id}:{sig.signal_id}:{op.value}")
            cand = _build_memory_candidate(
                auth_ctx=auth_ctx,
                cycle_id=cycle_id,
                signal=sig,
                operation=cand_op,
                target_memory_unit_id=existing_exact.source_memory_unit_id if existing_exact else None,
                reason=reason,
                requires_clarification=req_clar,
                now_utc=resolved_now,
            )
            prop = PersonalizationProposal(
                proposal_id=prop_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                operation=op,
                dimension=sig.dimension,
                key=sig.key,
                value=sig.value,
                contextual_scope=sig.contextual_scope,
                trust_tier=sig.trust_tier,
                is_explicit=sig.is_explicit,
                confidence=sig.current_preference_confidence,
                signals=(sig,),
                reason=reason,
                target_entry_id=existing_exact.entry_id if existing_exact else None,
                target_memory_unit_id=existing_exact.source_memory_unit_id if existing_exact else None,
                memory_candidate=cand,
            )
            proposals.append(prop)
            candidates.append(cand)
            decisions.append(
                PersonalizationDecision(
                    decision_id=uuid5(NAMESPACE_URL, f"m10:dec:{cycle_id}:{sig.signal_id}"),
                    proposal_id=prop_id,
                    outcome=(
                        PersonalizationDecisionOutcome.CLARIFICATION_REQUIRED
                        if req_clar
                        else PersonalizationDecisionOutcome.ACCEPTED_FOR_GOVERNANCE
                    ),
                    operation=op,
                    requires_clarification=req_clar,
                    explanation=reason,
                    strategy_used=strat.selected_strategy,
                    lifecycle_state=PersonalizationLifecycleState.REVIEW_PENDING,
                    decided_at=resolved_now,
                )
            )

        return PersonalizationCycleResult(
            proposals=tuple(proposals),
            decisions=tuple(decisions),
            memory_candidates=tuple(candidates),
            filtered_unauthorized_count=filtered_unauth,
            filtered_untrusted_count=filtered_untrusted,
            filtered_sensitive_count=filtered_sens,
        )


# ---------------------------------------------------------------------------
# Stage D & E: Authorized Read-Only Consumer Provider
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PersonalizationContextResponse:
    """Typed, read-only personalization context returned to downstream Orbi consumers."""

    tenant_id: UUID
    actor_user_id: UUID
    profile: PersonalizationProfile
    is_baseline_fallback: bool
    failed_closed: bool
    reason: str


def _parse_memory_unit_to_entry(
    mem: MemoryUnit,
    *,
    now_utc: datetime,
    min_recency: float,
) -> PersonalizationEntry | None:
    text = (mem.content or mem.summary or "").strip()
    if not text:
        return None
    age_days = max(0.0, (now_utc - mem.updated_at).total_seconds() / 86400.0)
    half_life = 90.0 if mem.memory_category in (None, "preference", "constraint") else 30.0
    recency = compute_half_life_decay(age_days, half_life)
    state = (
        PersonalizationLifecycleState.EXPIRED
        if recency < min_recency and mem.trust_tier != TrustTier.USER_EXPLICIT
        else PersonalizationLifecycleState.ACTIVE
    )
    dim = (
        PersonalizationDimension.CONSTRAINT
        if mem.memory_category == "constraint"
        else (
            PersonalizationDimension.WORKFLOW
            if mem.memory_category == "work"
            else PersonalizationDimension.COMMUNICATION
        )
    )
    scope = mem.subject_entity_ids[0] if mem.subject_entity_ids else None
    key = hashlib.sha256(text.lower().encode("utf-8")).hexdigest()[:12]
    return PersonalizationEntry(
        entry_id=mem.memory_unit_id,
        tenant_id=mem.tenant_id,
        actor_user_id=mem.created_by_user_id,
        dimension=dim,
        key=key,
        value=text,
        contextual_scope=scope,
        trust_tier=mem.trust_tier,
        is_explicit=(mem.trust_tier in (TrustTier.USER_EXPLICIT, TrustTier.SYSTEM_VERIFIED)),
        confidence=mem.confidence,
        lifecycle_state=state,
        valid_from=mem.valid_from,
        last_reinforced_at=mem.updated_at,
        source_memory_unit_id=mem.memory_unit_id,
        is_sensitive=mem.is_sensitive,
        explanation="derived_from_authorized_mod10_memory",
    )


class PersonalizationContextProvider:
    """Fail-closed, read-only personalization provider for downstream Orbi consumers."""

    def __init__(
        self,
        *,
        memory_gateway: MemoryGatewayPort | None = None,
        feedback_store: FeedbackStorePort | None = None,
        config: PersonalizationConfig | None = None,
    ) -> None:
        self._memory_gateway = memory_gateway
        self._feedback_store = feedback_store
        self._config = config or PersonalizationConfig()

    def get_personalization_context(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        subject_entity_ids: Sequence[str] = (),
        include_sensitive: bool = False,
        now_utc: datetime | None = None,
    ) -> PersonalizationContextResponse:
        """Retrieve authorized personalization state or fail closed to safe baseline."""
        ts = now_utc or datetime.now(timezone.utc)
        empty_profile = PersonalizationProfile(
            profile_id=uuid5(NAMESPACE_URL, f"orbi:m10:profile:{auth_ctx.tenant_id}:{auth_ctx.actor_user_id}"),
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            actor_principal=auth_ctx.actor_principal,
            entries=(),
            exclusions=(),
            generated_at=ts,
            is_baseline_empty=True,
        )

        if not self._config.enabled:
            return PersonalizationContextResponse(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                profile=empty_profile,
                is_baseline_fallback=True,
                failed_closed=False,
                reason="personalization_disabled",
            )

        if self._memory_gateway is None:
            return PersonalizationContextResponse(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                profile=empty_profile,
                is_baseline_fallback=True,
                failed_closed=True,
                reason="memory_gateway_unavailable",
            )

        res = self._memory_gateway.search_existing_memories(
            auth_ctx=auth_ctx,
            subject_entity_ids=tuple(subject_entity_ids),
            temporal_mode=TemporalQueryMode.CURRENT,
            limit=100,
        )
        if res.failed_closed:
            return PersonalizationContextResponse(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                profile=empty_profile,
                is_baseline_fallback=True,
                failed_closed=True,
                reason=res.reason,
            )

        post_corr_hashes: set[str] = set()
        if self._feedback_store is not None:
            for ev in self._feedback_store.list_feedback(auth_ctx=auth_ctx):
                if ev.feedback_type == FeedbackType.POST_APPROVAL_CORRECTION and not ev.is_temporary:
                    post_corr_hashes.add(ev.content_hash)

        entries: list[PersonalizationEntry] = []
        for mem in res.items:
            if mem.tenant_id != auth_ctx.tenant_id or mem.deletion_state != DeletionState.ACTIVE:
                continue
            if mem.visibility_scope == VisibilityScope.PRIVATE_USER and mem.owner_principal != auth_ctx.actor_principal:
                continue
            if mem.is_sensitive and not include_sensitive:
                continue
            if mem.trust_tier == TrustTier.UNTRUSTED_EXTERNAL:
                continue
            if compute_claim_content_hash(mem.content or mem.summary or "") in post_corr_hashes:
                continue
            entry = _parse_memory_unit_to_entry(
                mem,
                now_utc=ts,
                min_recency=self._config.min_recency_for_active,
            )
            if entry is not None and entry.lifecycle_state == PersonalizationLifecycleState.ACTIVE:
                entries.append(entry)

        profile = PersonalizationProfile(
            profile_id=empty_profile.profile_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            actor_principal=auth_ctx.actor_principal,
            entries=tuple(entries),
            exclusions=(),
            generated_at=ts,
            is_baseline_empty=(len(entries) == 0),
        )
        return PersonalizationContextResponse(
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            profile=profile,
            is_baseline_fallback=(len(entries) == 0),
            failed_closed=False,
            reason="OK",
        )
