"""MOD-11: Typed domain contracts for Orbi's Dreaming Engine.

Dreaming reasons over accumulated experiences, groups them into episodes, discovers
recurring patterns, evaluates contradictions/confidence, and proposes structured
``MemoryCandidate`` operations to MOD-10 (never directly mutating long-term memory).
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import UUID

from orbi.modules.mod10_memory.models import (
    MemoryCandidateInput,
    MemoryCategory,
    ResolutionOutcome,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets


def _require_tz_aware(dt: datetime, field_name: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return dt


def _require_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    return cleaned


def _require_unit_interval(value: float, field_name: str) -> float:
    if not (0.0 <= value <= 1.0):
        raise ValueError(f"{field_name} must be between 0.0 and 1.0, got {value}")
    return float(value)


def _parse_dt(raw: str | datetime, field_name: str) -> datetime:
    if isinstance(raw, datetime):
        return _require_tz_aware(raw, field_name)
    parsed = datetime.fromisoformat(raw)
    return _require_tz_aware(parsed, field_name)


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class CandidateOperation(StrEnum):
    """Conceptual Dreaming Engine candidate operations (distinct from MOD-10 ResolutionOutcome)."""

    CREATE = "CREATE"
    UPDATE = "UPDATE"
    MERGE = "MERGE"
    ARCHIVE = "ARCHIVE"
    EXPIRE = "EXPIRE"
    REJECT = "REJECT"


class CycleState(StrEnum):
    """Lifecycle states of a Dreaming Engine consolidation cycle."""

    PENDING = "PENDING"
    INITIALIZING = "INITIALIZING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    RECOVERABLE = "RECOVERABLE"
    INGESTING = "INGESTING"
    EPISODE_FORMATION = "EPISODE_FORMATION"
    PATTERN_DISCOVERY = "PATTERN_DISCOVERY"
    EVALUATION = "EVALUATION"
    CANDIDATE_GENERATION = "CANDIDATE_GENERATION"
    PROPOSING = "PROPOSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


_ACTIVE_PROCESSING_STATES: frozenset[CycleState] = frozenset(
    {
        CycleState.INITIALIZING,
        CycleState.RUNNING,
        CycleState.INGESTING,
        CycleState.EPISODE_FORMATION,
        CycleState.PATTERN_DISCOVERY,
        CycleState.EVALUATION,
        CycleState.CANDIDATE_GENERATION,
        CycleState.PROPOSING,
    }
)

ALLOWED_CYCLE_TRANSITIONS: dict[CycleState, frozenset[CycleState]] = {
    CycleState.PENDING: frozenset(
        {CycleState.INITIALIZING, CycleState.RUNNING, CycleState.PAUSED, CycleState.CANCELLED, CycleState.FAILED}
    ),
    CycleState.INITIALIZING: frozenset(
        {CycleState.RUNNING, CycleState.INGESTING, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.RUNNING: frozenset(
        {
            CycleState.INGESTING,
            CycleState.EPISODE_FORMATION,
            CycleState.PATTERN_DISCOVERY,
            CycleState.EVALUATION,
            CycleState.CANDIDATE_GENERATION,
            CycleState.PROPOSING,
            CycleState.PAUSED,
            CycleState.RECOVERABLE,
            CycleState.COMPLETED,
            CycleState.FAILED,
            CycleState.CANCELLED,
        }
    ),
    CycleState.PAUSED: frozenset(
        {*_ACTIVE_PROCESSING_STATES, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.RECOVERABLE: frozenset(
        {*_ACTIVE_PROCESSING_STATES, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.INGESTING: frozenset(
        {CycleState.EPISODE_FORMATION, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.COMPLETED, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.EPISODE_FORMATION: frozenset(
        {CycleState.PATTERN_DISCOVERY, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.PATTERN_DISCOVERY: frozenset(
        {CycleState.EVALUATION, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.EVALUATION: frozenset(
        {CycleState.CANDIDATE_GENERATION, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.CANDIDATE_GENERATION: frozenset(
        {CycleState.PROPOSING, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.COMPLETED, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.PROPOSING: frozenset(
        {CycleState.COMPLETED, CycleState.PAUSED, CycleState.RECOVERABLE, CycleState.FAILED, CycleState.CANCELLED}
    ),
    CycleState.COMPLETED: frozenset(),
    CycleState.FAILED: frozenset({CycleState.RECOVERABLE, *_ACTIVE_PROCESSING_STATES}),
    CycleState.CANCELLED: frozenset(),
}


def validate_cycle_transition(current: CycleState, target: CycleState) -> None:
    """Validate a ``DreamingCycle`` state transition, raising ``ValueError`` if invalid."""
    allowed = ALLOWED_CYCLE_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise ValueError(
            f"Invalid dreaming cycle transition: {current.value} -> {target.value}"
        )


class ExperienceSourceType(StrEnum):
    """Originating Orbi subsystem for an ingested experience."""

    CONVERSATION_TURN = "conversation_turn"
    TASK_EXECUTION = "task_execution"
    VERIFICATION_OUTCOME = "verification_outcome"
    USER_CORRECTION = "user_correction"
    SYSTEM_OBSERVATION = "system_observation"


class PatternKind(StrEnum):
    """Categories of cross-episode patterns discovered by Dreaming."""

    PREFERENCE = "preference"
    BEHAVIOURAL = "behavioural"
    PROJECT_KNOWLEDGE = "project_knowledge"
    WORKFLOW_SUCCESS = "workflow_success"
    WORKFLOW_FAILURE = "workflow_failure"
    REPEATED_CORRECTION = "repeated_correction"
    TEMPORAL_PATTERN = "temporal_pattern"
    PREFERENCE_SHIFT = "preference_shift"


class ContradictionType(StrEnum):
    """Types of contradictions detected against existing memories or competing patterns."""

    DIRECT_CONFLICT = "direct_conflict"
    PREFERENCE_SHIFT = "preference_shift"
    TEMPORAL_OVERLAP = "temporal_overlap"
    WORKFLOW_REGRESSION = "workflow_regression"
    FACTUAL_CORRECTION = "factual_correction"


class ConsolidationOutcomeStatus(StrEnum):
    """Outcome of processing or proposing a ``MemoryCandidate``."""

    PROPOSED_PENDING_MOD10 = "PROPOSED_PENDING_MOD10"
    APPLIED = "APPLIED"
    QUARANTINED_NEEDS_CLARIFICATION = "QUARANTINED_NEEDS_CLARIFICATION"
    SUPPRESSED_TOMBSTONED = "SUPPRESSED_TOMBSTONED"
    RETIRED = "RETIRED"
    REJECTED_BY_DREAMING = "REJECTED_BY_DREAMING"
    FAILED = "FAILED"


class DreamingStage(StrEnum):
    """Ordered checkpoint stages of a Dreaming cycle."""

    EXPERIENCE_INGESTION = "EXPERIENCE_INGESTION"
    EPISODE_FORMATION = "EPISODE_FORMATION"
    PATTERN_DISCOVERY = "PATTERN_DISCOVERY"
    EVALUATION = "EVALUATION"
    CANDIDATE_GENERATION = "CANDIDATE_GENERATION"
    CONSOLIDATION_RESULT = "CONSOLIDATION_RESULT"


class InterpretationStatus(StrEnum):
    """M4 evaluation status of a discovered ``Pattern``."""

    CONFIRMED_CURRENT = "CONFIRMED_CURRENT"
    HISTORICAL_SUPERSEDED = "HISTORICAL_SUPERSEDED"
    CONTEXT_DEPENDENT = "CONTEXT_DEPENDENT"
    TEMPORARY_EXCEPTION = "TEMPORARY_EXCEPTION"
    AMBIGUOUS_CONFLICT = "AMBIGUOUS_CONFLICT"
    WORKFLOW_REGRESSED = "WORKFLOW_REGRESSED"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"


class MemoryRelationship(StrEnum):
    """M4 relationship between a discovered ``Pattern`` and an existing MOD-10 ``MemoryUnit``."""

    SUPPORTING = "SUPPORTING"
    CONTRADICTING = "CONTRADICTING"
    OUTDATED = "OUTDATED"
    CONTEXT_COMPLEMENT = "CONTEXT_COMPLEMENT"
    EXPLICIT_CORRECTION = "EXPLICIT_CORRECTION"


# ---------------------------------------------------------------------------
# Provenance & Evidence
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EvidenceReference:
    """Traceable pointer back to a single supporting experience without copying raw sensitive text."""

    experience_id: UUID
    source_type: ExperienceSourceType
    source_record_id: str
    occurred_at: datetime
    episode_id: UUID | None = None
    excerpt: str | None = None
    content_hash: str | None = None

    def __post_init__(self) -> None:
        _require_non_empty(self.source_record_id, "EvidenceReference.source_record_id")
        _require_tz_aware(self.occurred_at, "EvidenceReference.occurred_at")
        if self.excerpt is not None:
            if len(self.excerpt) > 512:
                raise ValueError("EvidenceReference.excerpt must be <= 512 characters")
            scrubbed, detected = scrub_tier_a_secrets(self.excerpt)
            if detected or scrubbed != self.excerpt:
                raise ValueError(
                    "EvidenceReference.excerpt must not contain unredacted Tier-A secrets"
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            "experience_id": str(self.experience_id),
            "source_type": self.source_type.value,
            "source_record_id": self.source_record_id,
            "occurred_at": self.occurred_at.isoformat(),
            "episode_id": str(self.episode_id) if self.episode_id is not None else None,
            "excerpt": self.excerpt,
            "content_hash": self.content_hash,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> EvidenceReference:
        return cls(
            experience_id=UUID(str(data["experience_id"])),
            source_type=ExperienceSourceType(data["source_type"]),
            source_record_id=str(data["source_record_id"]),
            occurred_at=_parse_dt(data["occurred_at"], "EvidenceReference.occurred_at"),
            episode_id=UUID(str(data["episode_id"])) if data.get("episode_id") else None,
            excerpt=data.get("excerpt"),
            content_hash=data.get("content_hash"),
        )


@dataclass(frozen=True)
class Provenance:
    """First-class provenance lineage attached to every consolidated ``MemoryCandidate``."""

    cycle_id: UUID
    source_experience_ids: tuple[UUID, ...]
    source_episode_ids: tuple[UUID, ...]
    evidence_references: tuple[EvidenceReference, ...]
    source_types: tuple[ExperienceSourceType, ...]
    earliest_observed_at: datetime
    latest_observed_at: datetime
    consolidation_timestamp: datetime
    pattern_id: UUID | None = None

    def __post_init__(self) -> None:
        if not self.source_experience_ids:
            raise ValueError("Provenance.source_experience_ids must not be empty")
        if not self.evidence_references:
            raise ValueError("Provenance.evidence_references must not be empty")
        if not self.source_types:
            raise ValueError("Provenance.source_types must not be empty")
        _require_tz_aware(self.earliest_observed_at, "Provenance.earliest_observed_at")
        _require_tz_aware(self.latest_observed_at, "Provenance.latest_observed_at")
        _require_tz_aware(self.consolidation_timestamp, "Provenance.consolidation_timestamp")
        if self.latest_observed_at < self.earliest_observed_at:
            raise ValueError("Provenance.latest_observed_at must be >= earliest_observed_at")
        ev_exp_ids = {ref.experience_id for ref in self.evidence_references}
        if not ev_exp_ids.issubset(set(self.source_experience_ids)):
            raise ValueError("EvidenceReference.experience_id must be listed in source_experience_ids")

    def to_dict(self) -> dict[str, Any]:
        return {
            "cycle_id": str(self.cycle_id),
            "source_experience_ids": [str(x) for x in self.source_experience_ids],
            "source_episode_ids": [str(x) for x in self.source_episode_ids],
            "evidence_references": [ref.to_dict() for ref in self.evidence_references],
            "source_types": [st.value for st in self.source_types],
            "earliest_observed_at": self.earliest_observed_at.isoformat(),
            "latest_observed_at": self.latest_observed_at.isoformat(),
            "consolidation_timestamp": self.consolidation_timestamp.isoformat(),
            "pattern_id": str(self.pattern_id) if self.pattern_id is not None else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Provenance:
        return cls(
            cycle_id=UUID(str(data["cycle_id"])),
            source_experience_ids=tuple(UUID(str(x)) for x in data["source_experience_ids"]),
            source_episode_ids=tuple(UUID(str(x)) for x in data.get("source_episode_ids", ())),
            evidence_references=tuple(
                EvidenceReference.from_dict(r) for r in data["evidence_references"]
            ),
            source_types=tuple(ExperienceSourceType(st) for st in data["source_types"]),
            earliest_observed_at=_parse_dt(data["earliest_observed_at"], "earliest_observed_at"),
            latest_observed_at=_parse_dt(data["latest_observed_at"], "latest_observed_at"),
            consolidation_timestamp=_parse_dt(data["consolidation_timestamp"], "consolidation_timestamp"),
            pattern_id=UUID(str(data["pattern_id"])) if data.get("pattern_id") else None,
        )


# ---------------------------------------------------------------------------
# Experiences, Episodes, Patterns, Contradictions
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Experience:
    """Normalized, authorization-scoped episodic event ingested by Dreaming."""

    experience_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    source_type: ExperienceSourceType
    source_record_id: str
    occurred_at: datetime
    summary: str
    content_hash: str
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER
    is_sensitive: bool = False
    trust_tier: TrustTier = TrustTier.USER_INFERRED
    conversation_id: UUID | None = None
    task_id: UUID | None = None
    subject_entity_ids: tuple[str, ...] = ()
    outcome_status: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_non_empty(self.actor_principal, "Experience.actor_principal")
        _require_non_empty(self.source_record_id, "Experience.source_record_id")
        _require_non_empty(self.summary, "Experience.summary")
        _require_non_empty(self.content_hash, "Experience.content_hash")
        _require_tz_aware(self.occurred_at, "Experience.occurred_at")

    def to_dict(self) -> dict[str, Any]:
        return {
            "experience_id": str(self.experience_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "source_type": self.source_type.value,
            "source_record_id": self.source_record_id,
            "occurred_at": self.occurred_at.isoformat(),
            "summary": self.summary,
            "content_hash": self.content_hash,
            "visibility_scope": self.visibility_scope.value,
            "is_sensitive": self.is_sensitive,
            "trust_tier": self.trust_tier.value,
            "conversation_id": str(self.conversation_id) if self.conversation_id else None,
            "task_id": str(self.task_id) if self.task_id else None,
            "subject_entity_ids": list(self.subject_entity_ids),
            "outcome_status": self.outcome_status,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Experience:
        return cls(
            experience_id=UUID(str(data["experience_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            actor_principal=str(data["actor_principal"]),
            source_type=ExperienceSourceType(data["source_type"]),
            source_record_id=str(data["source_record_id"]),
            occurred_at=_parse_dt(data["occurred_at"], "Experience.occurred_at"),
            summary=str(data["summary"]),
            content_hash=str(data["content_hash"]),
            visibility_scope=VisibilityScope(data.get("visibility_scope", VisibilityScope.PRIVATE_USER.value)),
            is_sensitive=bool(data.get("is_sensitive", False)),
            trust_tier=TrustTier(data.get("trust_tier", TrustTier.USER_INFERRED.value)),
            conversation_id=UUID(str(data["conversation_id"])) if data.get("conversation_id") else None,
            task_id=UUID(str(data["task_id"])) if data.get("task_id") else None,
            subject_entity_ids=tuple(data.get("subject_entity_ids", ())),
            outcome_status=data.get("outcome_status"),
            metadata=dict(data.get("metadata", {})),
        )


@dataclass(frozen=True)
class Episode:
    """Coherent temporal/semantic cluster of related ``Experience`` records."""

    episode_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    title: str
    summary: str
    experience_ids: tuple[UUID, ...]
    started_at: datetime
    ended_at: datetime
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER
    is_sensitive: bool = False
    subject_entity_ids: tuple[str, ...] = ()
    duplicate_experience_ids: tuple[UUID, ...] = ()
    boundary_reason: str = "temporal_semantic"

    def __post_init__(self) -> None:
        _require_non_empty(self.actor_principal, "Episode.actor_principal")
        _require_non_empty(self.title, "Episode.title")
        _require_non_empty(self.summary, "Episode.summary")
        if not self.experience_ids:
            raise ValueError("Episode.experience_ids must not be empty")
        _require_tz_aware(self.started_at, "Episode.started_at")
        _require_tz_aware(self.ended_at, "Episode.ended_at")
        if self.ended_at < self.started_at:
            raise ValueError("Episode.ended_at must be >= started_at")

    def to_dict(self) -> dict[str, Any]:
        return {
            "episode_id": str(self.episode_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "title": self.title,
            "summary": self.summary,
            "experience_ids": [str(x) for x in self.experience_ids],
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat(),
            "visibility_scope": self.visibility_scope.value,
            "is_sensitive": self.is_sensitive,
            "subject_entity_ids": list(self.subject_entity_ids),
            "duplicate_experience_ids": [str(x) for x in self.duplicate_experience_ids],
            "boundary_reason": self.boundary_reason,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Episode:
        return cls(
            episode_id=UUID(str(data["episode_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            actor_principal=str(data["actor_principal"]),
            title=str(data["title"]),
            summary=str(data["summary"]),
            experience_ids=tuple(UUID(str(x)) for x in data["experience_ids"]),
            started_at=_parse_dt(data["started_at"], "Episode.started_at"),
            ended_at=_parse_dt(data["ended_at"], "Episode.ended_at"),
            visibility_scope=VisibilityScope(data.get("visibility_scope", VisibilityScope.PRIVATE_USER.value)),
            is_sensitive=bool(data.get("is_sensitive", False)),
            subject_entity_ids=tuple(data.get("subject_entity_ids", ())),
            duplicate_experience_ids=tuple(UUID(str(x)) for x in data.get("duplicate_experience_ids", ())),
            boundary_reason=str(data.get("boundary_reason", "temporal_semantic")),
        )


@dataclass(frozen=True)
class Contradiction:
    """Detected conflict between a discovered pattern/candidate and an existing memory or pattern."""

    contradiction_id: UUID
    contradiction_type: ContradictionType
    description: str
    severity: float
    detected_at: datetime
    conflicting_memory_unit_id: UUID | None = None
    conflicting_pattern_id: UUID | None = None
    evidence_references: tuple[EvidenceReference, ...] = ()

    def __post_init__(self) -> None:
        _require_non_empty(self.description, "Contradiction.description")
        _require_unit_interval(self.severity, "Contradiction.severity")
        _require_tz_aware(self.detected_at, "Contradiction.detected_at")
        if self.conflicting_memory_unit_id is None and self.conflicting_pattern_id is None:
            raise ValueError(
                "Contradiction must reference either conflicting_memory_unit_id or conflicting_pattern_id"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "contradiction_id": str(self.contradiction_id),
            "contradiction_type": self.contradiction_type.value,
            "description": self.description,
            "severity": self.severity,
            "detected_at": self.detected_at.isoformat(),
            "conflicting_memory_unit_id": (
                str(self.conflicting_memory_unit_id) if self.conflicting_memory_unit_id else None
            ),
            "conflicting_pattern_id": (
                str(self.conflicting_pattern_id) if self.conflicting_pattern_id else None
            ),
            "evidence_references": [ref.to_dict() for ref in self.evidence_references],
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Contradiction:
        return cls(
            contradiction_id=UUID(str(data["contradiction_id"])),
            contradiction_type=ContradictionType(data["contradiction_type"]),
            description=str(data["description"]),
            severity=float(data["severity"]),
            detected_at=_parse_dt(data["detected_at"], "Contradiction.detected_at"),
            conflicting_memory_unit_id=(
                UUID(str(data["conflicting_memory_unit_id"]))
                if data.get("conflicting_memory_unit_id")
                else None
            ),
            conflicting_pattern_id=(
                UUID(str(data["conflicting_pattern_id"]))
                if data.get("conflicting_pattern_id")
                else None
            ),
            evidence_references=tuple(
                EvidenceReference.from_dict(r) for r in data.get("evidence_references", ())
            ),
        )


@dataclass(frozen=True)
class ScoreBreakdown:
    """Explainable, deterministic scoring breakdown for a pattern or candidate."""

    importance: float
    confidence: float
    recency: float
    recurrence_count: int
    source_reliability: float
    contradiction_penalty: float = 0.0
    explanation: str = ""

    def __post_init__(self) -> None:
        _require_unit_interval(self.importance, "ScoreBreakdown.importance")
        _require_unit_interval(self.confidence, "ScoreBreakdown.confidence")
        _require_unit_interval(self.recency, "ScoreBreakdown.recency")
        _require_unit_interval(self.source_reliability, "ScoreBreakdown.source_reliability")
        _require_unit_interval(self.contradiction_penalty, "ScoreBreakdown.contradiction_penalty")
        if self.recurrence_count < 1:
            raise ValueError("ScoreBreakdown.recurrence_count must be >= 1")

    def to_dict(self) -> dict[str, Any]:
        return {
            "importance": self.importance,
            "confidence": self.confidence,
            "recency": self.recency,
            "recurrence_count": self.recurrence_count,
            "source_reliability": self.source_reliability,
            "contradiction_penalty": self.contradiction_penalty,
            "explanation": self.explanation,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ScoreBreakdown:
        return cls(
            importance=float(data["importance"]),
            confidence=float(data["confidence"]),
            recency=float(data["recency"]),
            recurrence_count=int(data["recurrence_count"]),
            source_reliability=float(data["source_reliability"]),
            contradiction_penalty=float(data.get("contradiction_penalty", 0.0)),
            explanation=str(data.get("explanation", "")),
        )


@dataclass(frozen=True)
class Pattern:
    """Recurring or high-signal pattern discovered across one or more ``Episode`` records."""

    pattern_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    kind: PatternKind
    statement: str
    supporting_experience_ids: tuple[UUID, ...]
    supporting_episode_ids: tuple[UUID, ...]
    evidence_references: tuple[EvidenceReference, ...]
    score: ScoreBreakdown
    first_observed_at: datetime
    last_observed_at: datetime
    category: MemoryCategory = MemoryCategory.GENERAL
    trust_tier: TrustTier = TrustTier.USER_INFERRED
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER
    contextual_scope: str | None = None
    subject_entity_ids: tuple[str, ...] = ()
    contradictions: tuple[Contradiction, ...] = ()
    discovery_method: str = "deterministic"
    trend: str = "stable"
    is_sensitive: bool = False

    def __post_init__(self) -> None:
        _require_non_empty(self.statement, "Pattern.statement")
        if not self.supporting_experience_ids:
            raise ValueError("Pattern.supporting_experience_ids must not be empty")
        if not self.evidence_references:
            raise ValueError("Pattern.evidence_references must not be empty")
        _require_tz_aware(self.first_observed_at, "Pattern.first_observed_at")
        _require_tz_aware(self.last_observed_at, "Pattern.last_observed_at")
        if self.last_observed_at < self.first_observed_at:
            raise ValueError("Pattern.last_observed_at must be >= first_observed_at")

    @property
    def is_recurring(self) -> bool:
        """Return True only when supported by multiple observations (recurrence_count >= 2)."""
        return self.score.recurrence_count >= 2

    def to_dict(self) -> dict[str, Any]:
        return {
            "pattern_id": str(self.pattern_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "kind": self.kind.value,
            "statement": self.statement,
            "supporting_experience_ids": [str(x) for x in self.supporting_experience_ids],
            "supporting_episode_ids": [str(x) for x in self.supporting_episode_ids],
            "evidence_references": [ref.to_dict() for ref in self.evidence_references],
            "score": self.score.to_dict(),
            "first_observed_at": self.first_observed_at.isoformat(),
            "last_observed_at": self.last_observed_at.isoformat(),
            "category": self.category.value,
            "trust_tier": self.trust_tier.value,
            "visibility_scope": self.visibility_scope.value,
            "contextual_scope": self.contextual_scope,
            "subject_entity_ids": list(self.subject_entity_ids),
            "contradictions": [c.to_dict() for c in self.contradictions],
            "discovery_method": self.discovery_method,
            "trend": self.trend,
            "is_sensitive": self.is_sensitive,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Pattern:
        return cls(
            pattern_id=UUID(str(data["pattern_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            kind=PatternKind(data["kind"]),
            statement=str(data["statement"]),
            supporting_experience_ids=tuple(UUID(str(x)) for x in data["supporting_experience_ids"]),
            supporting_episode_ids=tuple(UUID(str(x)) for x in data.get("supporting_episode_ids", ())),
            evidence_references=tuple(EvidenceReference.from_dict(r) for r in data["evidence_references"]),
            score=ScoreBreakdown.from_dict(data["score"]),
            first_observed_at=_parse_dt(data["first_observed_at"], "Pattern.first_observed_at"),
            last_observed_at=_parse_dt(data["last_observed_at"], "Pattern.last_observed_at"),
            category=MemoryCategory(data.get("category", MemoryCategory.GENERAL.value)),
            trust_tier=TrustTier(data.get("trust_tier", TrustTier.USER_INFERRED.value)),
            visibility_scope=VisibilityScope(data.get("visibility_scope", VisibilityScope.PRIVATE_USER.value)),
            contextual_scope=data.get("contextual_scope"),
            subject_entity_ids=tuple(data.get("subject_entity_ids", ())),
            contradictions=tuple(Contradiction.from_dict(c) for c in data.get("contradictions", ())),
            discovery_method=str(data.get("discovery_method", "deterministic")),
            trend=str(data.get("trend", "stable")),
            is_sensitive=bool(data.get("is_sensitive", False)),
        )


# ---------------------------------------------------------------------------
# Memory Candidates, MOD-10 Translation & Consolidation Results
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MemoryCandidate:
    """Structured long-term memory proposal generated by Dreaming for MOD-10 validation."""

    candidate_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    operation: CandidateOperation
    content: str
    summary: str
    category: MemoryCategory
    confidence: float
    importance: float
    provenance: Provenance
    reason: str
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER
    is_sensitive: bool = False
    trust_tier: TrustTier = TrustTier.USER_INFERRED
    target_memory_unit_id: UUID | None = None
    merged_memory_unit_ids: tuple[UUID, ...] = ()
    subject_entity_ids: tuple[str, ...] = ()
    contradictions: tuple[Contradiction, ...] = ()
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    explicit_user_confirmation: bool = False
    contextual_scope: str | None = None
    recurrence_count: int = 1
    interpretation_status: InterpretationStatus | None = None
    pattern_existence_confidence: float | None = None
    interpretation_confidence: float | None = None
    current_preference_confidence: float | None = None
    recency: float | None = None
    requires_clarification: bool = False
    historical_pattern_ids: tuple[UUID, ...] = ()
    superseded_by_pattern_id: UUID | None = None

    def __post_init__(self) -> None:
        _require_non_empty(self.actor_principal, "MemoryCandidate.actor_principal")
        _require_non_empty(self.content, "MemoryCandidate.content")
        _require_non_empty(self.reason, "MemoryCandidate.reason")
        _require_unit_interval(self.confidence, "MemoryCandidate.confidence")
        _require_unit_interval(self.importance, "MemoryCandidate.importance")
        if self.recurrence_count < 1:
            raise ValueError("MemoryCandidate.recurrence_count must be >= 1")
        if self.valid_from is not None:
            _require_tz_aware(self.valid_from, "MemoryCandidate.valid_from")
        if self.valid_to is not None:
            _require_tz_aware(self.valid_to, "MemoryCandidate.valid_to")
        if self.valid_from is not None and self.valid_to is not None and self.valid_to < self.valid_from:
            raise ValueError("MemoryCandidate.valid_to must be >= valid_from")

        # Operation-specific structural invariants
        if self.operation == CandidateOperation.CREATE and self.target_memory_unit_id is not None:
            raise ValueError("CREATE candidate must not set target_memory_unit_id")
        if self.operation in (
            CandidateOperation.UPDATE,
            CandidateOperation.ARCHIVE,
            CandidateOperation.EXPIRE,
        ) and self.target_memory_unit_id is None:
            raise ValueError(f"{self.operation.value} candidate requires target_memory_unit_id")
        if self.operation == CandidateOperation.MERGE and (
            self.target_memory_unit_id is None and len(self.merged_memory_unit_ids) < 2
        ):
            raise ValueError("MERGE candidate requires target_memory_unit_id or >= 2 merged_memory_unit_ids")

        # Guard: a single unconfirmed observation must not be proposed as a permanent CREATE preference.
        if (
            self.operation == CandidateOperation.CREATE
            and self.category == MemoryCategory.PREFERENCE
            and not self.explicit_user_confirmation
            and self.recurrence_count < 2
        ):
            raise ValueError(
                "A single unconfirmed observation cannot be proposed as a permanent PREFERENCE"
            )

    def to_mod10_candidate_input(self) -> MemoryCandidateInput:
        """Translate a CREATE/UPDATE/MERGE ``MemoryCandidate`` into a MOD-10 ``MemoryCandidateInput``.

        Note: ARCHIVE, EXPIRE, and REJECT do not map to ``MemoryCandidateInput``; ARCHIVE/EXPIRE
        route through ``MemoryFoundationStore.retire_memory_unit_belief``, and REJECT is never
        submitted to MOD-10.
        """
        if self.operation in (CandidateOperation.ARCHIVE, CandidateOperation.EXPIRE, CandidateOperation.REJECT):
            raise ValueError(
                f"CandidateOperation.{self.operation.value} cannot be translated to MemoryCandidateInput"
            )

        if self.operation == CandidateOperation.CREATE:
            proposed_outcome = ResolutionOutcome.CREATE
        elif self.operation == CandidateOperation.MERGE:
            # MOD-10 ResolutionOutcome.REFINE only refines a single target_memory_unit_id and
            # never automatically retires secondary memories. Multi-unit or unconfirmed MERGEs
            # must quarantine for explicit user/curator resolution.
            if (
                self.target_memory_unit_id is None
                or len(self.merged_memory_unit_ids) > 1
                or not self.explicit_user_confirmation
            ):
                proposed_outcome = ResolutionOutcome.NEEDS_CLARIFICATION
            else:
                proposed_outcome = ResolutionOutcome.REFINE
        elif self.contradictions or self.requires_clarification:
            proposed_outcome = ResolutionOutcome.NEEDS_CLARIFICATION
        else:
            proposed_outcome = ResolutionOutcome.REFINE

        # MOD-10 enforces that USER_INFERRED never auto-supersedes; we also keep
        # allow_auto_supersede=False unless explicitly confirmed by the user.
        allow_auto_supersede = bool(
            self.explicit_user_confirmation and self.trust_tier != TrustTier.USER_INFERRED
        )

        return MemoryCandidateInput(
            content=self.content,
            summary=self.summary,
            subject_entity_ids=self.subject_entity_ids,
            proposed_visibility=self.visibility_scope,
            explicit_user_confirmation=self.explicit_user_confirmation,
            category=self.category.value,
            is_sensitive=self.is_sensitive,
            source_provenance=f"dreaming:cycle:{self.provenance.cycle_id}:cand:{self.candidate_id}",
            trust_tier=self.trust_tier,
            confidence=self.confidence,
            valid_from=self.valid_from,
            valid_to=self.valid_to,
            proposed_outcome=proposed_outcome,
            target_memory_unit_id=self.target_memory_unit_id,
            allow_auto_supersede=allow_auto_supersede,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": str(self.candidate_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "operation": self.operation.value,
            "content": self.content,
            "summary": self.summary,
            "category": self.category.value,
            "confidence": self.confidence,
            "importance": self.importance,
            "provenance": self.provenance.to_dict(),
            "reason": self.reason,
            "visibility_scope": self.visibility_scope.value,
            "is_sensitive": self.is_sensitive,
            "trust_tier": self.trust_tier.value,
            "target_memory_unit_id": str(self.target_memory_unit_id) if self.target_memory_unit_id else None,
            "merged_memory_unit_ids": [str(x) for x in self.merged_memory_unit_ids],
            "subject_entity_ids": list(self.subject_entity_ids),
            "contradictions": [c.to_dict() for c in self.contradictions],
            "valid_from": self.valid_from.isoformat() if self.valid_from else None,
            "valid_to": self.valid_to.isoformat() if self.valid_to else None,
            "explicit_user_confirmation": self.explicit_user_confirmation,
            "contextual_scope": self.contextual_scope,
            "recurrence_count": self.recurrence_count,
            "interpretation_status": self.interpretation_status.value if self.interpretation_status else None,
            "pattern_existence_confidence": self.pattern_existence_confidence,
            "interpretation_confidence": self.interpretation_confidence,
            "current_preference_confidence": self.current_preference_confidence,
            "recency": self.recency,
            "requires_clarification": self.requires_clarification,
            "historical_pattern_ids": [str(x) for x in self.historical_pattern_ids],
            "superseded_by_pattern_id": str(self.superseded_by_pattern_id) if self.superseded_by_pattern_id else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> MemoryCandidate:
        return cls(
            candidate_id=UUID(str(data["candidate_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            actor_principal=str(data["actor_principal"]),
            operation=CandidateOperation(data["operation"]),
            content=str(data["content"]),
            summary=str(data.get("summary", "")),
            category=MemoryCategory(data["category"]),
            confidence=float(data["confidence"]),
            importance=float(data["importance"]),
            provenance=Provenance.from_dict(data["provenance"]),
            reason=str(data["reason"]),
            visibility_scope=VisibilityScope(data.get("visibility_scope", VisibilityScope.PRIVATE_USER.value)),
            is_sensitive=bool(data.get("is_sensitive", False)),
            trust_tier=TrustTier(data.get("trust_tier", TrustTier.USER_INFERRED.value)),
            target_memory_unit_id=(
                UUID(str(data["target_memory_unit_id"])) if data.get("target_memory_unit_id") else None
            ),
            merged_memory_unit_ids=tuple(UUID(str(x)) for x in data.get("merged_memory_unit_ids", ())),
            subject_entity_ids=tuple(data.get("subject_entity_ids", ())),
            contradictions=tuple(Contradiction.from_dict(c) for c in data.get("contradictions", ())),
            valid_from=_parse_dt(data["valid_from"], "valid_from") if data.get("valid_from") else None,
            valid_to=_parse_dt(data["valid_to"], "valid_to") if data.get("valid_to") else None,
            explicit_user_confirmation=bool(data.get("explicit_user_confirmation", False)),
            contextual_scope=data.get("contextual_scope"),
            recurrence_count=int(data.get("recurrence_count", 1)),
            interpretation_status=(
                InterpretationStatus(data["interpretation_status"])
                if data.get("interpretation_status")
                else None
            ),
            pattern_existence_confidence=(
                float(data["pattern_existence_confidence"])
                if data.get("pattern_existence_confidence") is not None
                else None
            ),
            interpretation_confidence=(
                float(data["interpretation_confidence"])
                if data.get("interpretation_confidence") is not None
                else None
            ),
            current_preference_confidence=(
                float(data["current_preference_confidence"])
                if data.get("current_preference_confidence") is not None
                else None
            ),
            recency=(float(data["recency"]) if data.get("recency") is not None else None),
            requires_clarification=bool(data.get("requires_clarification", False)),
            historical_pattern_ids=tuple(UUID(str(x)) for x in data.get("historical_pattern_ids", ())),
            superseded_by_pattern_id=(
                UUID(str(data["superseded_by_pattern_id"]))
                if data.get("superseded_by_pattern_id")
                else None
            ),
        )


@dataclass(frozen=True)
class ConsolidationResult:
    """Result of processing a single ``MemoryCandidate`` through Dreaming + MOD-10."""

    candidate_id: UUID
    cycle_id: UUID
    operation: CandidateOperation
    status: ConsolidationOutcomeStatus
    processed_at: datetime
    mod10_resolution_outcome: ResolutionOutcome | None = None
    resulting_memory_unit_id: UUID | None = None
    superseded_memory_unit_id: UUID | None = None
    quarantined_candidate_id: UUID | None = None
    reason: str = "OK"

    def __post_init__(self) -> None:
        _require_tz_aware(self.processed_at, "ConsolidationResult.processed_at")
        _require_non_empty(self.reason, "ConsolidationResult.reason")

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": str(self.candidate_id),
            "cycle_id": str(self.cycle_id),
            "operation": self.operation.value,
            "status": self.status.value,
            "processed_at": self.processed_at.isoformat(),
            "mod10_resolution_outcome": (
                self.mod10_resolution_outcome.value if self.mod10_resolution_outcome else None
            ),
            "resulting_memory_unit_id": (
                str(self.resulting_memory_unit_id) if self.resulting_memory_unit_id else None
            ),
            "superseded_memory_unit_id": (
                str(self.superseded_memory_unit_id) if self.superseded_memory_unit_id else None
            ),
            "quarantined_candidate_id": (
                str(self.quarantined_candidate_id) if self.quarantined_candidate_id else None
            ),
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ConsolidationResult:
        return cls(
            candidate_id=UUID(str(data["candidate_id"])),
            cycle_id=UUID(str(data["cycle_id"])),
            operation=CandidateOperation(data["operation"]),
            status=ConsolidationOutcomeStatus(data["status"]),
            processed_at=_parse_dt(data["processed_at"], "ConsolidationResult.processed_at"),
            mod10_resolution_outcome=(
                ResolutionOutcome(data["mod10_resolution_outcome"])
                if data.get("mod10_resolution_outcome")
                else None
            ),
            resulting_memory_unit_id=(
                UUID(str(data["resulting_memory_unit_id"]))
                if data.get("resulting_memory_unit_id")
                else None
            ),
            superseded_memory_unit_id=(
                UUID(str(data["superseded_memory_unit_id"]))
                if data.get("superseded_memory_unit_id")
                else None
            ),
            quarantined_candidate_id=(
                UUID(str(data["quarantined_candidate_id"]))
                if data.get("quarantined_candidate_id")
                else None
            ),
            reason=str(data.get("reason", "OK")),
        )


# ---------------------------------------------------------------------------
# Dreaming Cycle State & Record
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DreamingCycle:
    """Persistent state and audit summary of a single Dreaming consolidation cycle."""

    cycle_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    state: CycleState
    trigger: str
    window_start: datetime
    window_end: datetime
    idempotency_key: str
    created_at: datetime
    updated_at: datetime
    experience_count: int = 0
    episode_count: int = 0
    pattern_count: int = 0
    candidate_count: int = 0
    consolidation_results: tuple[ConsolidationResult, ...] = ()
    checkpoint_stage: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    completed_at: datetime | None = None
    version: int = 1
    locked_by: str | None = None
    lease_token: UUID | None = None
    lease_expires_at: datetime | None = None
    retryable_failure: bool = True

    def __post_init__(self) -> None:
        _require_non_empty(self.actor_principal, "DreamingCycle.actor_principal")
        _require_non_empty(self.trigger, "DreamingCycle.trigger")
        _require_non_empty(self.idempotency_key, "DreamingCycle.idempotency_key")
        _require_tz_aware(self.window_start, "DreamingCycle.window_start")
        _require_tz_aware(self.window_end, "DreamingCycle.window_end")
        _require_tz_aware(self.created_at, "DreamingCycle.created_at")
        _require_tz_aware(self.updated_at, "DreamingCycle.updated_at")
        if self.window_end < self.window_start:
            raise ValueError("DreamingCycle.window_end must be >= window_start")
        if self.completed_at is not None:
            _require_tz_aware(self.completed_at, "DreamingCycle.completed_at")

    def transition_to(
        self,
        target: CycleState,
        *,
        now_utc: datetime | None = None,
        checkpoint_stage: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> DreamingCycle:
        """Return a new ``DreamingCycle`` in ``target`` state after validating the transition."""
        validate_cycle_transition(self.state, target)
        ts = _require_tz_aware(now_utc or datetime.now(timezone.utc), "now_utc")
        completed_at = ts if target == CycleState.COMPLETED else self.completed_at
        if target == CycleState.FAILED:
            resolved_checkpoint = checkpoint_stage if checkpoint_stage is not None else self.checkpoint_stage
        elif target == CycleState.RECOVERABLE:
            resolved_checkpoint = checkpoint_stage if checkpoint_stage is not None else self.checkpoint_stage
        else:
            resolved_checkpoint = checkpoint_stage if checkpoint_stage is not None else target.value
        return replace(
            self,
            state=target,
            updated_at=ts,
            checkpoint_stage=resolved_checkpoint,
            error_code=error_code if target in (CycleState.FAILED, CycleState.RECOVERABLE) else None,
            error_message=error_message if target in (CycleState.FAILED, CycleState.RECOVERABLE) else None,
            completed_at=completed_at,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "cycle_id": str(self.cycle_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "state": self.state.value,
            "trigger": self.trigger,
            "window_start": self.window_start.isoformat(),
            "window_end": self.window_end.isoformat(),
            "idempotency_key": self.idempotency_key,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "experience_count": self.experience_count,
            "episode_count": self.episode_count,
            "pattern_count": self.pattern_count,
            "candidate_count": self.candidate_count,
            "consolidation_results": [r.to_dict() for r in self.consolidation_results],
            "checkpoint_stage": self.checkpoint_stage,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "version": self.version,
            "locked_by": self.locked_by,
            "lease_token": str(self.lease_token) if self.lease_token else None,
            "lease_expires_at": self.lease_expires_at.isoformat() if self.lease_expires_at else None,
            "retryable_failure": self.retryable_failure,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DreamingCycle:
        return cls(
            cycle_id=UUID(str(data["cycle_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            actor_principal=str(data["actor_principal"]),
            state=CycleState(data["state"]),
            trigger=str(data["trigger"]),
            window_start=_parse_dt(data["window_start"], "DreamingCycle.window_start"),
            window_end=_parse_dt(data["window_end"], "DreamingCycle.window_end"),
            idempotency_key=str(data["idempotency_key"]),
            created_at=_parse_dt(data["created_at"], "DreamingCycle.created_at"),
            updated_at=_parse_dt(data["updated_at"], "DreamingCycle.updated_at"),
            experience_count=int(data.get("experience_count", 0)),
            episode_count=int(data.get("episode_count", 0)),
            pattern_count=int(data.get("pattern_count", 0)),
            candidate_count=int(data.get("candidate_count", 0)),
            consolidation_results=tuple(
                ConsolidationResult.from_dict(r) for r in data.get("consolidation_results", ())
            ),
            checkpoint_stage=data.get("checkpoint_stage"),
            error_code=data.get("error_code"),
            error_message=data.get("error_message"),
            completed_at=(
                _parse_dt(data["completed_at"], "DreamingCycle.completed_at")
                if data.get("completed_at")
                else None
            ),
            version=int(data.get("version", 1)),
            locked_by=data.get("locked_by"),
            lease_token=UUID(str(data["lease_token"])) if data.get("lease_token") else None,
            lease_expires_at=(
                _parse_dt(data["lease_expires_at"], "DreamingCycle.lease_expires_at")
                if data.get("lease_expires_at")
                else None
            ),
            retryable_failure=bool(data.get("retryable_failure", True)),
        )


# ---------------------------------------------------------------------------
# M4: Evaluation & Contradiction Handling Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MemoryComparison:
    """Read-only comparison between a discovered ``Pattern`` and an authorized MOD-10 ``MemoryUnit``."""

    memory_unit_id: UUID
    relationship: MemoryRelationship
    description: str
    confidence: float
    contradiction_type: ContradictionType | None = None

    def __post_init__(self) -> None:
        _require_non_empty(self.description, "MemoryComparison.description")
        _require_unit_interval(self.confidence, "MemoryComparison.confidence")


@dataclass(frozen=True)
class PatternEvaluation:
    """M4 evaluation result preserving 4 distinct score dimensions and historical lineage."""

    pattern_id: UUID
    interpretation_status: InterpretationStatus
    pattern_existence_confidence: float
    interpretation_confidence: float
    current_preference_confidence: float
    recency: float
    explanation: str
    contradictions: tuple[Contradiction, ...] = ()
    memory_comparisons: tuple[MemoryComparison, ...] = ()
    historical_pattern_ids: tuple[UUID, ...] = ()
    superseded_by_pattern_id: UUID | None = None
    requires_clarification: bool = False
    context_compatibility: str = "unknown"  # "matched" | "disjoint" | "unknown"
    provenance_experience_ids: tuple[UUID, ...] = ()
    provenance_episode_ids: tuple[UUID, ...] = ()
    evidence_references: tuple[EvidenceReference, ...] = ()

    def __post_init__(self) -> None:
        _require_unit_interval(
            self.pattern_existence_confidence, "PatternEvaluation.pattern_existence_confidence"
        )
        _require_unit_interval(
            self.interpretation_confidence, "PatternEvaluation.interpretation_confidence"
        )
        _require_unit_interval(
            self.current_preference_confidence, "PatternEvaluation.current_preference_confidence"
        )
        _require_unit_interval(self.recency, "PatternEvaluation.recency")
        _require_non_empty(self.explanation, "PatternEvaluation.explanation")


@dataclass(frozen=True)
class EvaluationBatchResult:
    """Batch output of M4 ``PatternEvaluator``."""

    evaluations: tuple[PatternEvaluation, ...]
    filtered_unauthorized_count: int = 0
    filtered_sensitive_count: int = 0
    memory_authz_failed_closed: bool = False
    memory_authz_reason: str = "OK"


# ---------------------------------------------------------------------------
# M6: Durable Checkpoints & Resolvable Provenance Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CycleStageCheckpoint:
    """Durably persisted stage output and checkpoint state for crash recovery."""

    cycle_id: UUID
    tenant_id: UUID
    stage: DreamingStage
    stage_idempotency_key: str
    completed_at: datetime
    output_payload: dict[str, Any]

    def __post_init__(self) -> None:
        _require_non_empty(self.stage_idempotency_key, "CycleStageCheckpoint.stage_idempotency_key")
        _require_tz_aware(self.completed_at, "CycleStageCheckpoint.completed_at")

    def to_dict(self) -> dict[str, Any]:
        return {
            "cycle_id": str(self.cycle_id),
            "tenant_id": str(self.tenant_id),
            "stage": self.stage.value,
            "stage_idempotency_key": self.stage_idempotency_key,
            "completed_at": self.completed_at.isoformat(),
            "output_payload": dict(self.output_payload),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CycleStageCheckpoint:
        return cls(
            cycle_id=UUID(str(data["cycle_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            stage=DreamingStage(data["stage"]),
            stage_idempotency_key=str(data["stage_idempotency_key"]),
            completed_at=_parse_dt(data["completed_at"], "CycleStageCheckpoint.completed_at"),
            output_payload=dict(data.get("output_payload", {})),
        )


@dataclass(frozen=True)
class ProvenanceRecord:
    """Resolvable provenance record linking a compact MOD-10 reference to full Dreaming lineage."""

    reference_key: str
    cycle_id: UUID
    candidate_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    operation: CandidateOperation
    provenance: Provenance
    interpretation_status: InterpretationStatus | None = None
    historical_pattern_ids: tuple[UUID, ...] = ()
    superseded_by_pattern_id: UUID | None = None
    reason: str = ""

    def __post_init__(self) -> None:
        _require_non_empty(self.reference_key, "ProvenanceRecord.reference_key")
        _require_non_empty(self.actor_principal, "ProvenanceRecord.actor_principal")

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference_key": self.reference_key,
            "cycle_id": str(self.cycle_id),
            "candidate_id": str(self.candidate_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "operation": self.operation.value,
            "provenance": self.provenance.to_dict(),
            "interpretation_status": self.interpretation_status.value if self.interpretation_status else None,
            "historical_pattern_ids": [str(x) for x in self.historical_pattern_ids],
            "superseded_by_pattern_id": str(self.superseded_by_pattern_id) if self.superseded_by_pattern_id else None,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProvenanceRecord:
        return cls(
            reference_key=str(data["reference_key"]),
            cycle_id=UUID(str(data["cycle_id"])),
            candidate_id=UUID(str(data["candidate_id"])),
            tenant_id=UUID(str(data["tenant_id"])),
            actor_user_id=UUID(str(data["actor_user_id"])),
            actor_principal=str(data["actor_principal"]),
            operation=CandidateOperation(data["operation"]),
            provenance=Provenance.from_dict(data["provenance"]),
            interpretation_status=(
                InterpretationStatus(data["interpretation_status"])
                if data.get("interpretation_status")
                else None
            ),
            historical_pattern_ids=tuple(UUID(str(x)) for x in data.get("historical_pattern_ids", ())),
            superseded_by_pattern_id=(
                UUID(str(data["superseded_by_pattern_id"]))
                if data.get("superseded_by_pattern_id")
                else None
            ),
            reason=str(data.get("reason", "")),
        )

