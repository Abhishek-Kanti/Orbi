"""MOD-11 Milestone 5: Memory Abstraction & Candidate Generation.

Transforms M4 ``PatternEvaluation`` results into structured ``MemoryCandidate`` proposals
for MOD-10 without directly mutating long-term memory.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Protocol, runtime_checkable
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemoryCategory,
    TrustTier,
)
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    EvaluationBatchResult,
    InterpretationStatus,
    MemoryCandidate,
    MemoryRelationship,
    Pattern,
    PatternEvaluation,
    PatternKind,
    Provenance,
)
from orbi.modules.mod11_dreaming.feedback import (
    FeedbackEvent,
    FeedbackInfluence,
    FeedbackSignalExtractor,
    FeedbackSignalKind,
)
from orbi.modules.mod11_dreaming.temporal import (
    TemporalClassification,
    TemporalStabilityAnalyzer,
)


@runtime_checkable
class CandidateAbstractionPort(Protocol):
    """Optional provider-independent abstraction port for refining candidate phrasing."""

    def abstract_candidate(
        self,
        *,
        pattern: Pattern,
        evaluation: PatternEvaluation,
    ) -> tuple[str, str]:
        """Return ``(content, summary)`` for ``pattern`` without altering trust or provenance."""
        ...


@dataclass(frozen=True)
class CandidateBuilderConfig:
    """Configurable thresholds for M5 memory abstraction and candidate filtering."""

    min_existence_confidence: float = 0.45
    min_recurrence_for_inferred_preference: int = 2
    propose_archive_for_outdated_memories: bool = False
    enable_temporal_gating: bool = True
    min_inferred_category_recency: float = 0.60

    def __post_init__(self) -> None:
        if not (0.0 <= self.min_existence_confidence <= 1.0):
            raise ValueError("min_existence_confidence must be between 0.0 and 1.0")
        if self.min_recurrence_for_inferred_preference < 1:
            raise ValueError("min_recurrence_for_inferred_preference must be >= 1")
        if not (0.0 <= self.min_inferred_category_recency <= 1.0):
            raise ValueError("min_inferred_category_recency must be between 0.0 and 1.0")


@dataclass(frozen=True)
class CandidateGenerationResult:
    """Output of M5 CandidateBuilder separating actionable proposals from rejected/deferred ones."""

    proposals: tuple[MemoryCandidate, ...]  # CREATE, UPDATE, MERGE, ARCHIVE, EXPIRE
    rejected: tuple[MemoryCandidate, ...]   # REJECT (audit trail with reasons)
    filtered_unauthorized_count: int = 0
    filtered_sensitive_count: int = 0
    deduplicated_count: int = 0
    abstraction_fallback_count: int = 0
    memory_authz_failed_closed: bool = False
    memory_authz_reason: str = "OK"
    feedback_influences: tuple[FeedbackInfluence, ...] = ()


def _deterministic_abstract(pattern: Pattern, evaluation: PatternEvaluation) -> tuple[str, str]:
    """Produce reusable, canonical memory phrasing from a pattern and its M4 evaluation."""
    raw = " ".join(pattern.statement.split())
    scrubbed, _ = scrub_tier_a_secrets(raw)

    # Normalize first-person phrasing into durable third-person Orbi memory form
    lower = scrubbed.lower()
    if lower.startswith("i now prefer "):
        body = "User prefers " + scrubbed[13:]
    elif lower.startswith("i prefer "):
        body = "User prefers " + scrubbed[9:]
    elif lower.startswith("i always "):
        body = "User always " + scrubbed[9:]
    elif lower.startswith("i never preferred "):
        body = "Correction: user does not prefer " + scrubbed[18:]
    else:
        body = scrubbed

    if evaluation.interpretation_status == InterpretationStatus.CONTEXT_DEPENDENT and pattern.contextual_scope:
        scope = pattern.contextual_scope.strip()
        if scope.lower() not in body.lower():
            body = f"[{scope}] {body}"
    elif evaluation.interpretation_status == InterpretationStatus.WORKFLOW_REGRESSED:
        if "regression" not in body.lower():
            body = f"Workflow regression observed: {body}"

    summary = body[:120] + ("..." if len(body) > 120 else "")
    return body, summary


class CandidateBuilder:
    """Transforms M4 ``PatternEvaluation`` results into provenance-preserving ``MemoryCandidate``s."""

    def __init__(
        self,
        config: CandidateBuilderConfig | None = None,
        *,
        abstraction_port: CandidateAbstractionPort | None = None,
        temporal_analyzer: TemporalStabilityAnalyzer | None = None,
        feedback_extractor: FeedbackSignalExtractor | None = None,
    ) -> None:
        self._config = config or CandidateBuilderConfig()
        self._abstraction_port = abstraction_port
        self._temporal_analyzer = temporal_analyzer or TemporalStabilityAnalyzer()
        self._feedback_extractor = feedback_extractor or FeedbackSignalExtractor()

    def build_candidates(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cycle_id: UUID,
        patterns: Sequence[Pattern],
        evaluation_result: EvaluationBatchResult,
        include_sensitive: bool = False,
        feedback_events: Sequence[FeedbackEvent] = (),
        now_utc: datetime | None = None,
    ) -> CandidateGenerationResult:
        """Abstract evaluated patterns into MOD-10-ready ``MemoryCandidate`` proposals."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        if evaluation_result.memory_authz_failed_closed:
            return CandidateGenerationResult(
                proposals=(),
                rejected=(),
                memory_authz_failed_closed=True,
                memory_authz_reason=evaluation_result.memory_authz_reason,
            )

        pattern_by_id = {p.pattern_id: p for p in patterns}

        proposals: list[MemoryCandidate] = []
        rejected: list[MemoryCandidate] = []
        feedback_influences: list[FeedbackInfluence] = []
        seen_dedupe_keys: set[tuple[str, str, str | None, tuple[str, ...], UUID | None]] = set()
        filtered_unauth = 0
        filtered_sens = 0
        deduped = 0
        fallback_count = 0

        for ev in evaluation_result.evaluations:
            pattern = pattern_by_id.get(ev.pattern_id)
            if pattern is None:
                continue

            # Defense-in-depth authorization & sensitivity boundary
            if pattern.tenant_id != auth_ctx.tenant_id or pattern.actor_user_id != auth_ctx.actor_user_id:
                filtered_unauth += 1
                continue
            is_sensitive_pattern = pattern.is_sensitive
            if is_sensitive_pattern and not include_sensitive:
                filtered_sens += 1
                continue

            # Abstract content & summary (optional port with deterministic fallback)
            content, summary, used_fallback = self._abstract_text(pattern, ev)
            if used_fallback:
                fallback_count += 1

            source_types = tuple(dict.fromkeys(ref.source_type for ref in ev.evidence_references))
            provenance = Provenance(
                cycle_id=cycle_id,
                source_experience_ids=ev.provenance_experience_ids or pattern.supporting_experience_ids,
                source_episode_ids=ev.provenance_episode_ids or pattern.supporting_episode_ids,
                evidence_references=ev.evidence_references or pattern.evidence_references,
                source_types=source_types or (pattern.evidence_references[0].source_type,),
                earliest_observed_at=pattern.first_observed_at,
                latest_observed_at=pattern.last_observed_at,
                consolidation_timestamp=resolved_now,
                pattern_id=pattern.pattern_id,
            )

            operation, target_id, merged_ids, reason, req_clarification = self._classify_operation(
                pattern=pattern,
                evaluation=ev,
            )

            # Prevent single-observation inferred preference from becoming CREATE
            explicit_confirmed = pattern.trust_tier in (TrustTier.USER_EXPLICIT, TrustTier.SYSTEM_VERIFIED)
            if (
                operation == CandidateOperation.CREATE
                and pattern.category == MemoryCategory.PREFERENCE
                and not explicit_confirmed
                and pattern.score.recurrence_count < self._config.min_recurrence_for_inferred_preference
            ):
                operation = CandidateOperation.REJECT
                reason = "single_unconfirmed_preference_rejected"

            # M9.3 temporal eligibility gate for new CREATE proposals
            if self._config.enable_temporal_gating and operation == CandidateOperation.CREATE:
                t_profile = self._temporal_analyzer.analyze_pattern(pattern, now_utc=resolved_now)
                if pattern.category == MemoryCategory.EVENT and t_profile.classification in (
                    TemporalClassification.STALE,
                    TemporalClassification.DECLINING,
                    TemporalClassification.SHORT_LIVED_BURST,
                ):
                    operation = CandidateOperation.REJECT
                    reason = "transient_event_not_promoted"
                elif not explicit_confirmed:
                    if t_profile.classification == TemporalClassification.STALE:
                        operation = CandidateOperation.REJECT
                        reason = "stale_unreinforced_pattern"
                    elif t_profile.classification == TemporalClassification.SHORT_LIVED_BURST:
                        operation = CandidateOperation.REJECT
                        reason = "short_lived_burst_insufficient_spread"
                    elif t_profile.category_recency < self._config.min_inferred_category_recency:
                        operation = CandidateOperation.REJECT
                        reason = "low_temporal_recency_unreinforced"

            # Deduplicate equivalent proposals within the same batch (including subject_entity_ids)
            dedupe_key = (
                operation.value,
                content.strip().lower(),
                pattern.contextual_scope,
                tuple(sorted(pattern.subject_entity_ids)),
                target_id,
            )
            if operation != CandidateOperation.REJECT and dedupe_key in seen_dedupe_keys:
                deduped += 1
                continue
            if operation != CandidateOperation.REJECT:
                seen_dedupe_keys.add(dedupe_key)

            cand_id = uuid5(
                NAMESPACE_URL,
                f"orbi:dreaming:candidate:{cycle_id}:{pattern.pattern_id}:{operation.value}",
            )
            candidate = MemoryCandidate(
                candidate_id=cand_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                actor_principal=auth_ctx.actor_principal,
                operation=operation,
                content=content,
                summary=summary,
                category=pattern.category,
                confidence=ev.current_preference_confidence,
                importance=pattern.score.importance,
                provenance=provenance,
                reason=reason,
                visibility_scope=pattern.visibility_scope,
                is_sensitive=is_sensitive_pattern,
                trust_tier=pattern.trust_tier,
                target_memory_unit_id=target_id,
                merged_memory_unit_ids=merged_ids,
                subject_entity_ids=pattern.subject_entity_ids,
                contradictions=ev.contradictions,
                valid_from=pattern.first_observed_at,
                valid_to=pattern.last_observed_at if operation in (CandidateOperation.ARCHIVE, CandidateOperation.EXPIRE) else None,
                explicit_user_confirmation=explicit_confirmed,
                contextual_scope=pattern.contextual_scope,
                recurrence_count=pattern.score.recurrence_count,
                interpretation_status=ev.interpretation_status,
                pattern_existence_confidence=ev.pattern_existence_confidence,
                interpretation_confidence=ev.interpretation_confidence,
                current_preference_confidence=ev.current_preference_confidence,
                recency=ev.recency,
                requires_clarification=req_clarification,
                historical_pattern_ids=ev.historical_pattern_ids,
                superseded_by_pattern_id=ev.superseded_by_pattern_id,
            )

            if feedback_events and operation != CandidateOperation.REJECT:
                influence = self._feedback_extractor.evaluate_candidate_feedback(
                    auth_ctx=auth_ctx,
                    candidate=candidate,
                    feedback_events=feedback_events,
                    now_utc=resolved_now,
                )
                feedback_influences.append(influence)
                if operation == CandidateOperation.CREATE and (
                    influence.should_suppress_create
                    or (
                        influence.signal_kind == FeedbackSignalKind.REPEATED_SCOPE_DAMPENING
                        and not explicit_confirmed
                        and ev.pattern_existence_confidence < self._config.min_existence_confidence + 0.20
                    )
                ):
                    rej_id = uuid5(
                        NAMESPACE_URL,
                        f"orbi:dreaming:candidate:{cycle_id}:{pattern.pattern_id}:{CandidateOperation.REJECT.value}",
                    )
                    candidate = replace(
                        candidate,
                        candidate_id=rej_id,
                        operation=CandidateOperation.REJECT,
                        reason=influence.reason,
                    )
                    operation = CandidateOperation.REJECT
                elif influence.requires_clarification:
                    candidate = replace(candidate, requires_clarification=True)

            if operation == CandidateOperation.REJECT:
                rejected.append(candidate)
            else:
                proposals.append(candidate)

        return CandidateGenerationResult(
            proposals=tuple(proposals),
            rejected=tuple(rejected),
            filtered_unauthorized_count=filtered_unauth,
            filtered_sensitive_count=filtered_sens,
            deduplicated_count=deduped,
            abstraction_fallback_count=fallback_count,
            feedback_influences=tuple(feedback_influences),
        )

    def _abstract_text(
        self,
        pattern: Pattern,
        evaluation: PatternEvaluation,
    ) -> tuple[str, str, bool]:
        if self._abstraction_port is not None:
            try:
                content, summary = self._abstraction_port.abstract_candidate(
                    pattern=pattern,
                    evaluation=evaluation,
                )
                scrubbed_c, det_c = scrub_tier_a_secrets(content.strip())
                scrubbed_s, det_s = scrub_tier_a_secrets(summary.strip())
                if scrubbed_c and not det_c and not det_s:
                    return scrubbed_c, scrubbed_s or scrubbed_c[:120], False
            except (OSError, TimeoutError, ConnectionError, RuntimeError):
                pass
            c, s = _deterministic_abstract(pattern, evaluation)
            return c, s, True

        c, s = _deterministic_abstract(pattern, evaluation)
        return c, s, False

    def _classify_operation(
        self,
        *,
        pattern: Pattern,
        evaluation: PatternEvaluation,
    ) -> tuple[CandidateOperation, UUID | None, tuple[UUID, ...], str, bool]:
        status = evaluation.interpretation_status
        explicit = pattern.trust_tier in (TrustTier.USER_EXPLICIT, TrustTier.SYSTEM_VERIFIED)

        # 1. Insufficient evidence or temporary exception -> REJECT
        if status == InterpretationStatus.INSUFFICIENT_EVIDENCE or (
            not explicit and evaluation.pattern_existence_confidence < self._config.min_existence_confidence
        ):
            return (
                CandidateOperation.REJECT,
                None,
                (),
                "insufficient_evidence_confidence",
                False,
            )

        if status == InterpretationStatus.TEMPORARY_EXCEPTION:
            return (
                CandidateOperation.REJECT,
                None,
                (),
                "temporary_exception_not_promoted",
                False,
            )

        supporting_ids = [
            mc.memory_unit_id
            for mc in evaluation.memory_comparisons
            if mc.relationship == MemoryRelationship.SUPPORTING
        ]
        outdated_ids = [
            mc.memory_unit_id
            for mc in evaluation.memory_comparisons
            if mc.relationship in (MemoryRelationship.OUTDATED, MemoryRelationship.EXPLICIT_CORRECTION)
        ]
        conflicting_ids = [
            mc.memory_unit_id
            for mc in evaluation.memory_comparisons
            if mc.relationship == MemoryRelationship.CONTRADICTING
        ]

        # 2. Historical superseded -> ARCHIVE existing outdated memory if present, else preserve in lineage & REJECT
        if status == InterpretationStatus.HISTORICAL_SUPERSEDED:
            if self._config.propose_archive_for_outdated_memories and supporting_ids:
                return (
                    CandidateOperation.ARCHIVE,
                    supporting_ids[0],
                    (),
                    "archive_historically_superseded_memory",
                    False,
                )
            return (
                CandidateOperation.REJECT,
                None,
                (),
                "historical_superseded_preserved_in_lineage",
                False,
            )

        # 3. Ambiguous conflict -> quarantine existing memory conflict or defer
        if status == InterpretationStatus.AMBIGUOUS_CONFLICT:
            if conflicting_ids:
                return (
                    CandidateOperation.UPDATE,
                    conflicting_ids[0],
                    (),
                    "ambiguous_conflict_requires_clarification",
                    True,
                )
            return (
                CandidateOperation.REJECT,
                None,
                (),
                "ambiguous_contradiction_deferred",
                True,
            )

        # 4. Outdated or explicit correction of existing MOD-10 memory -> UPDATE
        if outdated_ids:
            return (
                CandidateOperation.UPDATE,
                outdated_ids[0],
                (),
                "update_outdated_or_corrected_memory",
                evaluation.requires_clarification,
            )

        # 5. Multiple supporting MOD-10 memories -> MERGE (quarantined by MOD-10 unless confirmed)
        if len(supporting_ids) >= 2:
            return (
                CandidateOperation.MERGE,
                supporting_ids[0],
                tuple(supporting_ids),
                "consolidate_compatible_memories",
                not explicit,
            )

        # 6. Single supporting MOD-10 memory -> UPDATE if enriching, else REJECT redundant
        if len(supporting_ids) == 1:
            if pattern.kind == PatternKind.PREFERENCE_SHIFT or pattern.score.recurrence_count >= 3:
                return (
                    CandidateOperation.UPDATE,
                    supporting_ids[0],
                    (),
                    "reinforce_and_enrich_existing_memory",
                    evaluation.requires_clarification,
                )
            return (
                CandidateOperation.REJECT,
                None,
                (),
                "redundant_with_existing_memory",
                False,
            )

        # 7. Novel confirmed current, context-dependent, or workflow regression -> CREATE
        return (
            CandidateOperation.CREATE,
            None,
            (),
            f"new_{status.value.lower()}_knowledge",
            evaluation.requires_clarification,
        )
