"""MOD-10: Canonical bitemporal memory, resolution, clarification, and relational graph contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class VisibilityScope(StrEnum):
    """Access visibility scopes governed by MOD-09 OpenFGA."""

    PRIVATE_USER = "private_user"
    SHARED_TENANT = "shared_tenant"
    CUSTOM_ACL = "custom_acl"


class MemoryCategory(StrEnum):
    """Canonical MOD-10 persistent memory categories (`CM-3` / extraction ontology)."""

    PREFERENCE = "preference"
    FACT = "fact"
    PROJECT = "project"
    WORK = "work"
    PERSON = "person"
    RELATIONSHIP = "relationship"
    LOCATION = "location"
    EVENT = "event"
    CONSTRAINT = "constraint"
    GENERAL = "general"


CANONICAL_MEMORY_CATEGORIES: frozenset[str] = frozenset(c.value for c in MemoryCategory)

_MEMORY_CATEGORY_ALIASES: dict[str, MemoryCategory] = {
    "preference": MemoryCategory.PREFERENCE,
    "preferences": MemoryCategory.PREFERENCE,
    "pref": MemoryCategory.PREFERENCE,
    "fact": MemoryCategory.FACT,
    "facts": MemoryCategory.FACT,
    "profile": MemoryCategory.FACT,
    "project": MemoryCategory.PROJECT,
    "projects": MemoryCategory.PROJECT,
    "work": MemoryCategory.WORK,
    "career": MemoryCategory.WORK,
    "job": MemoryCategory.WORK,
    "person": MemoryCategory.PERSON,
    "people": MemoryCategory.PERSON,
    "contact": MemoryCategory.PERSON,
    "relationship": MemoryCategory.RELATIONSHIP,
    "relationships": MemoryCategory.RELATIONSHIP,
    "family": MemoryCategory.RELATIONSHIP,
    "location": MemoryCategory.LOCATION,
    "locations": MemoryCategory.LOCATION,
    "place": MemoryCategory.LOCATION,
    "places": MemoryCategory.LOCATION,
    "event": MemoryCategory.EVENT,
    "events": MemoryCategory.EVENT,
    "constraint": MemoryCategory.CONSTRAINT,
    "constraints": MemoryCategory.CONSTRAINT,
    "rule": MemoryCategory.CONSTRAINT,
    "rules": MemoryCategory.CONSTRAINT,
    "general": MemoryCategory.GENERAL,
}


def normalize_memory_category(
    raw: str | MemoryCategory | None,
    *,
    strict: bool = True,
    fallback: MemoryCategory | None = None,
) -> str | None:
    """Validate and normalize a memory category into the canonical MOD-10 taxonomy.

    Returns ``None`` for ``None`` or whitespace-only inputs so legacy/uncategorized records are
    never silently misclassified. When ``strict=True`` (default), raises ``ValueError`` for
    unrecognized category strings; when ``strict=False``, returns ``fallback.value`` (or ``None``).
    """
    if raw is None:
        return None
    if isinstance(raw, MemoryCategory):
        return raw.value
    cleaned = str(raw).strip().lower()
    if not cleaned:
        return None
    mapped = _MEMORY_CATEGORY_ALIASES.get(cleaned)
    if mapped is not None:
        return mapped.value
    if strict:
        allowed = ", ".join(sorted(CANONICAL_MEMORY_CATEGORIES))
        raise ValueError(f"Unsupported memory_category {raw!r}; expected one of: {allowed}")
    return fallback.value if fallback is not None else None


class TrustTier(StrEnum):
    """Source provenance trust levels (`DOC-HLD-001` §3, M6.5 hierarchy).

    Strict dominance hierarchy:
    ``SYSTEM_VERIFIED > USER_EXPLICIT > USER_INFERRED > UNTRUSTED_EXTERNAL``.
    """

    USER_EXPLICIT = "user_explicit"
    USER_INFERRED = "user_inferred"
    SYSTEM_VERIFIED = "system_verified"
    UNTRUSTED_EXTERNAL = "untrusted_external"


class ResolutionOrigin(StrEnum):
    """Originating MOD-10 lifecycle mutation that created a ``MemoryUnit`` version."""

    CREATE = "CREATE"
    REINFORCE = "REINFORCE"
    REFINE = "REFINE"
    SUPERSEDE_SUCCESSION = "SUPERSEDE_SUCCESSION"
    SUPERSEDE_CORRECTION = "SUPERSEDE_CORRECTION"


class ResolutionOutcome(StrEnum):
    """Deterministic MOD-10 Memory Resolution Engine outcomes (`DOC-HLD-001` §5.1)."""

    CREATE = "CREATE"
    REINFORCE = "REINFORCE"
    REFINE = "REFINE"
    SUPERSEDE_SUCCESSION = "SUPERSEDE_SUCCESSION"
    SUPERSEDE_CORRECTION = "SUPERSEDE_CORRECTION"
    NEEDS_CLARIFICATION = "NEEDS_CLARIFICATION"
    SUPPRESSED_TOMBSTONED = "SUPPRESSED_TOMBSTONED"


class ClarificationCandidateStatus(StrEnum):
    """Lifecycle states of quarantined rows in ``orbi_memory.memory_resolution_candidates``."""

    PENDING_CLARIFICATION = "PENDING_CLARIFICATION"
    RESOLVED_COMMITTED = "RESOLVED_COMMITTED"
    REJECTED_DISCARDED = "REJECTED_DISCARDED"
    EXPIRED = "EXPIRED"


class ClarificationOperation(StrEnum):
    """Bound operation type stored on a quarantined clarification candidate."""

    MEMORY_RESOLUTION = "MEMORY_RESOLUTION"
    CONFIRM_SHARE = "CONFIRM_SHARE"
    CONFIRM_DELETION = "CONFIRM_DELETION"
    DISAMBIGUATE_DELETION = "DISAMBIGUATE_DELETION"
    DISAMBIGUATE_ENTITY = "DISAMBIGUATE_ENTITY"


class ClarificationDecisionAction(StrEnum):
    """Explicit user choices accepted by ``submit_clarification_decision``."""

    COMMIT_CREATE = "COMMIT_CREATE"
    COMMIT_REINFORCE = "COMMIT_REINFORCE"
    COMMIT_REFINE = "COMMIT_REFINE"
    COMMIT_SUPERSEDE_SUCCESSION = "COMMIT_SUPERSEDE_SUCCESSION"
    COMMIT_SUPERSEDE_CORRECTION = "COMMIT_SUPERSEDE_CORRECTION"
    CONFIRM_SHARE = "CONFIRM_SHARE"
    CONFIRM_DELETION = "CONFIRM_DELETION"
    RESOLVE_ENTITY_EXISTING = "RESOLVE_ENTITY_EXISTING"
    RESOLVE_ENTITY_NEW = "RESOLVE_ENTITY_NEW"
    REJECT_DISCARD = "REJECT_DISCARD"


class TemporalQueryMode(StrEnum):
    """Bitemporal filter modes for authorized memory search."""

    CURRENT = "CURRENT"
    HISTORICAL = "HISTORICAL"
    RANGE = "RANGE"


class QueryIntent(StrEnum):
    """Stage-1 provider-independent query intent classification (`DOC-HLD-001` §4)."""

    FACT_LOOKUP = "FACT_LOOKUP"
    ENTITY_RELATION = "ENTITY_RELATION"
    PREFERENCE_CHECK = "PREFERENCE_CHECK"
    TEMPORAL_RECALL = "TEMPORAL_RECALL"
    MULTI_HOP_SYNTHESIS = "MULTI_HOP_SYNTHESIS"


class DeletionState(StrEnum):
    """Authoritative tombstone lifecycle states on ``orbi_memory.memory_units``."""

    ACTIVE = "ACTIVE"
    REQUESTED = "REQUESTED"
    PENDING_PROPAGATION = "PENDING_PROPAGATION"
    COMPLETED = "COMPLETED"
    FAILED_REQUIRES_RECONCILIATION = "FAILED_REQUIRES_RECONCILIATION"


class SyncState(StrEnum):
    """Outbox synchronization state for OpenFGA ACL convergence."""

    PENDING_OUTBOX = "PENDING_OUTBOX"
    SYNCED = "SYNCED"
    FAILED_DLQ = "FAILED_DLQ"


class EmbeddingSyncState(StrEnum):
    """Independent synchronization state for pgvector embedding indexing."""

    PENDING = "PENDING"
    INDEXED = "INDEXED"
    FAILED_DLQ = "FAILED_DLQ"


class OpenFGAHygieneState(StrEnum):
    """Durable OpenFGA tombstone hygiene status for a ``COMPLETED`` deleted ``MemoryUnit``."""

    CLEAN = "CLEAN"
    REPAIR_PENDING = "REPAIR_PENDING"


@dataclass(frozen=True)
class MemoryAuthContext:
    """Authenticated principal and tenant context supplied to MOD-10 read/write gates."""

    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    correlation_id: UUID | None = None


@dataclass(frozen=True)
class MemoryUnit:
    """Authoritative bitemporal memory record stored in ``orbi_memory.memory_units``."""

    memory_unit_id: UUID
    tenant_id: UUID
    created_by_user_id: UUID
    owner_principal: str
    subject_entity_ids: tuple[str, ...]
    visibility_scope: VisibilityScope
    sharing_basis: str | None
    is_sensitive: bool
    content: str | None
    summary: str | None
    content_hash: str
    source_provenance: str | None
    corroborating_provenance: tuple[str, ...]
    confirmation_count: int
    last_confirmed_at: datetime | None
    trust_tier: TrustTier
    confidence: float
    source_task_id: UUID | None
    resolution_origin: ResolutionOrigin
    valid_from: datetime
    valid_to: datetime | None
    recorded_from: datetime
    recorded_to: datetime | None
    superseded_by: UUID | None
    deletion_state: DeletionState
    deleted_at: datetime | None
    deletion_request_id: UUID | None
    sync_state: SyncState
    created_at: datetime
    updated_at: datetime
    embedding_sync_state: EmbeddingSyncState = EmbeddingSyncState.PENDING
    source_version: int = 1
    deletion_completed_at: datetime | None = None
    openfga_hygiene_state: OpenFGAHygieneState = OpenFGAHygieneState.CLEAN
    openfga_hygiene_checked_at: datetime | None = None
    openfga_hygiene_last_error: str | None = None
    memory_category: str | None = None


@dataclass(frozen=True)
class StartupPreferencesResult:
    """Result of MOD-10 fail-closed startup preference and durable-fact retrieval."""

    items: tuple[MemoryUnit, ...]
    failed_closed: bool = False
    reason: str = "OK"
    category_counts: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class GraphEntityAssertionInput:
    """Source-attributed entity facet attached to a ``MemoryUnit``."""

    entity_id: str
    entity_type: str
    canonical_key: str
    label: str = ""
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class GraphEdgeInput:
    """Source-attributed directed relationship edge attached to a ``MemoryUnit``."""

    from_entity_id: str
    predicate: str
    to_entity_id: str
    attributes: dict[str, Any] = field(default_factory=dict)
    valid_from: datetime | None = None
    valid_to: datetime | None = None


@dataclass(frozen=True)
class MemoryCandidateInput:
    """Candidate memory proposal submitted to MOD-10 Memory Resolution Engine.

    An LLM or caller may propose content, entities, visibility, and an advisory
    ``proposed_outcome`` hint, but MOD-10 deterministically validates and commits.
    """

    content: str
    summary: str = ""
    subject_entity_ids: tuple[str, ...] = ()
    proposed_visibility: VisibilityScope | None = None
    explicit_user_confirmation: bool = False
    approved_sharing_rule_id: str | None = None
    category: str | None = None
    is_sensitive: bool = False
    custom_reader_user_ids: tuple[UUID, ...] = ()
    source_provenance: str = "user:direct"
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT
    confidence: float = 1.0
    source_task_id: UUID | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    proposed_outcome: ResolutionOutcome | None = None
    target_memory_unit_id: UUID | None = None
    graph_entities: tuple[GraphEntityAssertionInput, ...] = ()
    graph_edges: tuple[GraphEdgeInput, ...] = ()
    allow_auto_supersede: bool = True


@dataclass(frozen=True)
class MemoryResolutionCandidateRecord:
    """Quarantined candidate row from ``orbi_memory.memory_resolution_candidates``."""

    candidate_id: UUID
    tenant_id: UUID
    created_by_user_id: UUID
    owner_principal: str
    subject_entity_ids: tuple[str, ...]
    visibility_scope: VisibilityScope
    sharing_basis: str | None
    is_sensitive: bool
    proposed_content: str
    proposed_summary: str
    proposed_valid_from: datetime
    proposed_valid_to: datetime | None
    original_source_provenance: str
    original_trust_tier: TrustTier
    confidence: float
    conflicting_memory_unit_ids: tuple[UUID, ...]
    proposed_outcome: str
    interaction_id: UUID | None
    status: ClarificationCandidateStatus
    source_task_id: UUID | None
    proposed_metadata: dict[str, Any]
    resolved_memory_unit_id: UUID | None
    resolved_deletion_request_id: UUID | None
    resolution_reason: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class MemoryResolutionResult:
    """Outcome of ``MemoryResolutionEngine.resolve_candidate``."""

    outcome: ResolutionOutcome
    memory_unit: MemoryUnit | None = None
    superseded_memory_unit_id: UUID | None = None
    candidate: MemoryResolutionCandidateRecord | None = None
    interaction_id: UUID | None = None
    reason: str = "OK"
    idempotent_replay: bool = False


@dataclass(frozen=True)
class ClarificationDecisionResult:
    """Outcome of ``MemoryResolutionEngine.submit_clarification_decision``."""

    candidate: MemoryResolutionCandidateRecord
    action: ClarificationDecisionAction
    memory_unit: MemoryUnit | None = None
    deletion_request: DeletionRequestRecord | None = None
    idempotent_replay: bool = False
    reason: str = "OK"


@dataclass(frozen=True)
class MemorySearchResult:
    """Result of authorized M6.2 PostgreSQL memory lookup."""

    items: tuple[MemoryUnit, ...]
    temporal_mode: TemporalQueryMode
    failed_closed: bool = False
    reason: str = "OK"


@dataclass(frozen=True)
class ForgetConfirmationInitResult:
    """Result of initiating a ``memory.forget`` confirmation or disambiguation request."""

    status: str  # NOT_FOUND | CONFIRMATION_REQUIRED | DISAMBIGUATION_REQUIRED
    candidate: MemoryResolutionCandidateRecord | None = None
    interaction_id: UUID | None = None
    target_memory_unit_ids: tuple[UUID, ...] = ()
    candidate_summaries: tuple[dict[str, Any], ...] = ()
    idempotent_replay: bool = False
    reason: str = "OK"


@dataclass(frozen=True)
class MemoryEntityProjection:
    """Authorized, source-filtered projection of a tenant graph entity."""

    tenant_id: UUID
    entity_id: str
    entity_type: str
    canonical_key: str
    labels: tuple[str, ...]
    attributes_by_source: tuple[tuple[UUID, dict[str, Any]], ...]
    source_memory_unit_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class MemoryEdgeProjection:
    """Authorized, source-filtered projection of a directed graph relationship."""

    edge_id: UUID
    tenant_id: UUID
    from_entity_id: str
    predicate: str
    to_entity_id: str
    attributes_by_source: tuple[tuple[UUID, dict[str, Any]], ...]
    source_memory_unit_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class GraphPathProjection:
    """Authorized multi-hop path where every hop passed source-level tombstone & OpenFGA checks."""

    entity_ids: tuple[str, ...]
    edges: tuple[MemoryEdgeProjection, ...]
    source_memory_unit_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class GraphTraversalResult:
    """Result of a source-authorized, pre-fusion graph traversal in ``orbi_memory``."""

    entities: tuple[MemoryEntityProjection, ...]
    edges: tuple[MemoryEdgeProjection, ...]
    paths: tuple[GraphPathProjection, ...]
    failed_closed: bool = False
    reason: str = "OK"


@dataclass(frozen=True)
class AuthorizedMemoryFilterResult:
    """Outcome of Stage-3 authoritative PG tombstone + fail-closed OpenFGA gate."""

    authorized_ids: tuple[UUID, ...]
    blocked_tombstone_or_inactive_ids: tuple[UUID, ...]
    denied_authz_ids: tuple[UUID, ...]
    policy_version: int | None
    failed_closed: bool
    reason: str


@dataclass(frozen=True)
class DeletionRequestRecord:
    """Row from ``orbi_memory.memory_deletion_requests`` tracking explicit erasure."""

    deletion_request_id: UUID
    tenant_id: UUID
    requested_by_user_id: UUID
    requested_by_principal: str
    target_memory_unit_ids: tuple[UUID, ...]
    status: DeletionState
    deletion_dependency_manifest: dict[str, Any]
    pg_lexical_done: bool
    vector_done: bool
    graph_recomputed_done: bool
    openfga_done: bool
    last_error: str | None
    completed_at: datetime | None
    created_at: datetime
    updated_at: datetime
    pg_graph_done: bool = False
    propagation_sla_deadline_at: datetime | None = None


@dataclass(frozen=True)
class DeletionReconcileSummary:
    """Counts reported by ``reconcile_pending_deletions``."""

    advanced_from_requested: int
    claimed: int
    completed: int
    retried: int
    failed_reconciliation: int
    deferred_for_active_acl: int = 0
    deferred_for_projection_lag: int = 0
    swept_cancelled: int = 0
    swept_dead_lettered: int = 0


@dataclass(frozen=True)
class OpenFGAHygieneSummary:
    """Counts reported by ``reconcile_openfga_tombstone_hygiene``."""

    checked: int
    repair_checked: int
    ordinary_checked: int
    late_tuples_repaired: int
    repair_failures: int
    repair_pending_remaining: int


@dataclass(frozen=True)
class OutboxPruneSummary:
    """Counts reported by ``prune_terminal_outbox_events``."""

    pruned: int
    retention_days: int


@dataclass(frozen=True)
class MemoryEmbeddingRecord:
    """Row metadata from ``orbi_memory.memory_embeddings`` scoped to one embedding space."""

    embedding_id: UUID
    tenant_id: UUID
    memory_unit_id: UUID
    embedding_provider: str
    embedding_model: str
    embedding_config_hash: str
    embedding_dim: int
    content_hash: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class EmbeddingReconcileSummary:
    """Counts reported by ``reconcile_pending_embeddings``."""

    claimed: int
    indexed: int
    skipped_stale_or_deleted: int
    failed: int
    dead_lettered: int
    cancelled: int = 0
    swept_cancelled: int = 0
    swept_dead_lettered: int = 0


@dataclass(frozen=True)
class TemporalConstraint:
    """Shared bitemporal filter specification across FTS, Vector, and Temporal branches."""

    mode: TemporalQueryMode = TemporalQueryMode.CURRENT
    target_ts: datetime | None = None
    range_start: datetime | None = None
    range_end: datetime | None = None
    as_of_recorded_ts: datetime | None = None

    def __post_init__(self) -> None:
        for name, val in (
            ("target_ts", self.target_ts),
            ("range_start", self.range_start),
            ("range_end", self.range_end),
            ("as_of_recorded_ts", self.as_of_recorded_ts),
        ):
            if val is not None and (val.tzinfo is None or val.utcoffset() is None):
                raise ValueError(f"{name} must be timezone-aware")
        if (
            self.range_start is not None
            and self.range_end is not None
            and self.range_end < self.range_start
        ):
            raise ValueError("range_end must be >= range_start")


@dataclass(frozen=True)
class BranchCandidate:
    """Authorized, pre-fusion-verified candidate returned by a single retrieval branch."""

    memory_unit_id: UUID
    branch_name: str
    rank: int
    raw_score: float
    unit: MemoryUnit
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BranchResult:
    """Output of a single Stage-2/Stage-3 authorized retrieval branch."""

    branch_name: str
    candidates: tuple[BranchCandidate, ...]
    failed_closed: bool = False
    degraded: bool = False
    reason: str = "OK"
    policy_version: int | None = None
    graph_traversal: GraphTraversalResult | None = None


@dataclass(frozen=True)
class QueryPlan:
    """Output of Stage-1 deterministic Query Understanding (`DOC-HLD-001` §4)."""

    raw_query: str
    intent: QueryIntent
    entities: tuple[str, ...]
    keywords: tuple[str, ...]
    identifier_tokens: tuple[str, ...]
    temporal_constraint: TemporalConstraint | None
    use_graph_traversal: bool
    activated_branches: frozenset[str]
    analyzer_mode: str = "DETERMINISTIC_PARSER"


@dataclass(frozen=True)
class FusedMemoryCandidate:
    """Pre-authorized memory candidate fused across retrieval branches via RRF (`DOC-HLD-001` §4)."""

    memory_unit_id: UUID
    unit: MemoryUnit
    fused_score: float
    fused_rank: int
    contributing_branches: tuple[str, ...]
    branch_ranks: dict[str, int]
    branch_raw_scores: dict[str, float]
    branch_metadata: dict[str, dict[str, Any]]
    source_provenance: str | None
    corroborating_provenance: tuple[str, ...]
    trust_tier: TrustTier
    visibility_scope: VisibilityScope
    valid_from: datetime
    valid_to: datetime | None
    recorded_from: datetime
    recorded_to: datetime | None
    reranker_score: float | None = None
    reranker_name: str | None = None


@dataclass(frozen=True)
class HybridRetrievalResult:
    """End-to-end output of ``HybridMemoryRetriever`` across activated branches, RRF, and reranking."""

    query_plan: QueryPlan
    items: tuple[FusedMemoryCandidate, ...]
    activated_branches: tuple[str, ...]
    branch_results: dict[str, BranchResult]
    graph_traversal: GraphTraversalResult | None = None
    failed_closed: bool = False
    degraded: bool = False
    degraded_branches: tuple[str, ...] = ()
    reranker_name: str = "noop"
    reranker_fallback_used: bool = False
    policy_version: int | None = None
    reason: str = "OK"


# ---------------------------------------------------------------------------
# M6.5 Stage 1: Sensitivity, Extraction Job State, & Entity Resolution Models
# ---------------------------------------------------------------------------


class SensitivityTier(StrEnum):
    """Deterministic MOD-10 sensitivity classification tiers."""

    NORMAL = "NORMAL"
    TIER_B_SENSITIVE = "TIER_B_SENSITIVE"
    TIER_A_SECRET = "TIER_A_SECRET"


@dataclass(frozen=True)
class SensitivityAssessment:
    """Result of deterministic MOD-10 sensitivity & secret assessment."""

    tier: SensitivityTier
    reasons: tuple[str, ...]
    scrubbed_text: str
    has_tier_a_secret: bool
    is_tier_b_sensitive: bool
    allow_auto_persist: bool
    llm_escalated: bool = False


class ExtractionJobStatus(StrEnum):
    """Lifecycle states of ``orbi_memory.memory_extraction_jobs``."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    SKIPPED = "SKIPPED"
    EXPIRED = "EXPIRED"
    DEAD_LETTERED = "DEAD_LETTERED"


class EntityAttributeCategory(StrEnum):
    """3-tier identity attribute taxonomy distinguishing identity from time-varying state."""

    STABLE_IDENTITY = "STABLE_IDENTITY"
    TIME_VARYING = "TIME_VARYING"
    CONTEXTUAL = "CONTEXTUAL"


class EntityResolutionOutcome(StrEnum):
    """Deterministic MOD-10 entity-resolution outcomes."""

    REUSE_EXISTING = "REUSE_EXISTING"
    CREATE_NEW = "CREATE_NEW"
    AMBIGUOUS_NEEDS_CLARIFICATION = "AMBIGUOUS_NEEDS_CLARIFICATION"


@dataclass(frozen=True)
class ProvisionalEntityMention:
    """Turn-scoped provisional entity mention emitted by an extractor.

    Extractors MUST NEVER supply canonical ``entity_id`` values; MOD-10 ``EntityResolver``
    exclusively owns canonical ID matching and allocation.
    """

    mention_ref: str
    entity_type: str
    surface_name: str
    aliases: tuple[str, ...] = ()
    attributes: dict[str, Any] = field(default_factory=dict)
    previous_attributes: dict[str, Any] = field(default_factory=dict)
    context_snippet: str = ""
    temporal_transition_cue: bool = False

    def __post_init__(self) -> None:
        if not self.mention_ref or not self.mention_ref.strip():
            raise ValueError("mention_ref must not be empty")
        if not self.entity_type or not self.entity_type.strip():
            raise ValueError("entity_type must not be empty")
        if not self.surface_name or not self.surface_name.strip():
            raise ValueError("surface_name must not be empty")
        for forbidden_key in ("entity_id", "canonical_entity_id"):
            if forbidden_key in self.attributes or forbidden_key in self.previous_attributes:
                raise ValueError(
                    f"ProvisionalEntityMention must not contain canonical {forbidden_key!r}; "
                    "only MOD-10 EntityResolver may assign or reuse canonical entity IDs"
                )


@dataclass(frozen=True)
class ProvisionalEdgeMention:
    """Turn-scoped provisional directed relationship referencing ``mention_ref`` values."""

    from_mention_ref: str
    predicate: str
    to_mention_ref: str
    attributes: dict[str, Any] = field(default_factory=dict)
    valid_from: datetime | None = None
    valid_to: datetime | None = None


@dataclass(frozen=True)
class EntityCandidateOption:
    """Authorized-only candidate entity projection safe for disambiguation prompts."""

    entity_id: str
    entity_type: str
    display_label: str
    distinguishing_summary: str
    authorized_source_unit_ids: tuple[UUID, ...] = ()


@dataclass(frozen=True)
class EntityResolutionEvidence:
    """Structured per-candidate identity evidence computed by MOD-10 ``EntityResolver``."""

    candidate_entity_id: str
    name_match_kind: str
    matching_stable_attrs: tuple[str, ...] = ()
    conflicting_stable_attrs: tuple[str, ...] = ()
    matching_time_varying_attrs: tuple[str, ...] = ()
    conflicting_time_varying_attrs: tuple[str, ...] = ()
    matching_contextual_attrs: tuple[str, ...] = ()
    conflicting_contextual_attrs: tuple[str, ...] = ()
    transition_cue_linked_prior_value: bool = False
    context_overlap_tokens: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResolvedEntityMention:
    """MOD-10 deterministic entity resolution outcome for one ``ProvisionalEntityMention``."""

    mention_ref: str
    entity_type: str
    surface_name: str
    outcome: EntityResolutionOutcome
    resolved_entity_id: str | None = None
    canonical_key: str | None = None
    candidate_options: tuple[EntityCandidateOption, ...] = ()
    evidence: tuple[EntityResolutionEvidence, ...] = ()
    reason: str = ""
    temporal_transition_detected: bool = False


@dataclass(frozen=True)
class EntityResolutionBatchResult:
    """Aggregated MOD-10 entity resolution result for all mentions in a candidate."""

    mentions: tuple[ResolvedEntityMention, ...]
    has_ambiguous: bool
    resolved_entity_map: dict[str, str]
    ambiguous_mentions: tuple[ResolvedEntityMention, ...]


# ---------------------------------------------------------------------------
# M6.5 Stage 2: Post-Turn Memory Extraction Port & Proposal Contracts
# ---------------------------------------------------------------------------


class ExtractionStatus(StrEnum):
    """Normalized outcome of a single ``MemoryExtractorPort.extract`` invocation."""

    EXTRACTED = "EXTRACTED"
    SKIPPED = "SKIPPED"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_TERMINAL = "FAILED_TERMINAL"


@dataclass(frozen=True)
class ExtractionLimits:
    """Strict hard limits enforced by Stage 2 extractors (input, output, timeout, candidates)."""

    max_input_chars: int = 4000
    max_output_tokens: int = 1600
    max_output_chars: int = 16000
    timeout_seconds: float = 15.0
    max_candidates_per_turn: int = 5
    max_mentions_per_candidate: int = 8
    max_edges_per_candidate: int = 8
    max_content_chars: int = 600
    max_summary_chars: int = 240
    min_quote_chars: int = 8

    def __post_init__(self) -> None:
        if not (64 <= self.max_input_chars <= 4000):
            raise ValueError("max_input_chars must be between 64 and 4000")
        if not (128 <= self.max_output_tokens <= 4096):
            raise ValueError("max_output_tokens must be between 128 and 4096")
        if not (512 <= self.max_output_chars <= 64000):
            raise ValueError("max_output_chars must be between 512 and 64000")
        if not (0.0 < self.timeout_seconds <= 60.0):
            raise ValueError("timeout_seconds must be > 0 and <= 60.0")
        if not (1 <= self.max_candidates_per_turn <= 10):
            raise ValueError("max_candidates_per_turn must be between 1 and 10")
        if not (1 <= self.max_mentions_per_candidate <= 16):
            raise ValueError("max_mentions_per_candidate must be between 1 and 16")
        if not (0 <= self.max_edges_per_candidate <= 16):
            raise ValueError("max_edges_per_candidate must be between 0 and 16")
        if not (32 <= self.max_content_chars <= 2000):
            raise ValueError("max_content_chars must be between 32 and 2000")
        if not (16 <= self.max_summary_chars <= 500):
            raise ValueError("max_summary_chars must be between 16 and 500")
        if not (3 <= self.min_quote_chars <= 64):
            raise ValueError("min_quote_chars must be between 3 and 64")


@dataclass(frozen=True)
class ExtractionTurnInput:
    """Single authenticated user turn supplied to a ``MemoryExtractorPort``.

    Untrusted tool outputs and raw assistant transcripts are structurally excluded.
    """

    user_utterance: str
    reference_time: datetime | None = None
    task_id: UUID | None = None
    correlation_id: UUID | None = None


@dataclass(frozen=True)
class Tier1SkipDecision:
    """Result of the zero-LLM Tier-1 deterministic skip filter."""

    should_skip: bool
    reason: str


@dataclass(frozen=True)
class ExtractedCandidateDraft:
    """Validated, textually grounded candidate proposal emitted by an extractor.

    IMPORTANT BOUNDARY:
    - ``grounding_verified=True`` proves ONLY that ``evidence_quote`` appears verbatim in the
      original user utterance. It does NOT independently authorize persistence, prove semantic
      correctness, resolve entities, or settle temporal scope.
    - MOD-10 remains solely authoritative for trust tier (``USER_INFERRED``), visibility
      (``PRIVATE_USER``), ``EntityResolver``, sensitivity, and ``MemoryResolutionEngine``.
    """

    content: str
    summary: str
    evidence_quote: str
    grounding_verified: bool
    confidence: float
    sensitivity_assessment: SensitivityAssessment
    category: str | None = None
    llm_flagged_sensitive: bool = False
    provisional_mentions: tuple[ProvisionalEntityMention, ...] = ()
    provisional_edges: tuple[ProvisionalEdgeMention, ...] = ()
    temporal_hint: str | None = None
    proposed_valid_from: datetime | None = None
    proposed_valid_to: datetime | None = None
    advisory_outcome_hint: str | None = None


@dataclass(frozen=True)
class RejectedCandidateRecord:
    """Redacted diagnostic record explaining why a raw proposed candidate was rejected."""

    index: int
    reason_code: str
    detail: str


@dataclass(frozen=True)
class ExtractionResult:
    """Structured output returned by ``MemoryExtractorPort.extract``."""

    status: ExtractionStatus
    extractor_name: str
    candidates: tuple[ExtractedCandidateDraft, ...] = ()
    rejected_candidates: tuple[RejectedCandidateRecord, ...] = ()
    skipped_sensitive_count: int = 0
    dropped_over_limit_count: int = 0
    skip_reason: str | None = None
    error_code: str | None = None
    error_detail: str | None = None
    retryable: bool = False
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    provider_name: str | None = None
    model_name: str | None = None


# ---------------------------------------------------------------------------
# M6.5 Stage 3: Durable Post-Turn Extraction Jobs & Reconciliation Summary
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MemoryExtractionJobRecord:
    """Durable job record from ``orbi_memory.memory_extraction_jobs``."""

    job_id: UUID
    tenant_id: UUID
    task_id: UUID
    execution_id: UUID
    owner_user_id: UUID
    owner_principal: str
    status: ExtractionJobStatus
    turn_snapshot: str | None
    snapshot_expires_at: datetime | None
    snapshot_scrubbed_at: datetime | None
    attempt_count: int
    max_attempts: int
    next_attempt_at: datetime
    claimed_by_worker_id: str | None
    locked_until: datetime | None
    last_error_code: str | None
    last_error: str | None
    candidates_extracted: int
    committed_count: int
    clarification_count: int
    skipped_sensitive_count: int
    completed_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ExtractionReconcileSummary:
    """Redacted operational counters for one bounded MOD-10 extraction worker pass."""

    outbox_drained: int = 0
    jobs_created: int = 0
    jobs_skipped_at_enqueue: int = 0
    jobs_claimed: int = 0
    jobs_completed: int = 0
    jobs_skipped: int = 0
    jobs_retried: int = 0
    jobs_expired: int = 0
    jobs_dead_lettered: int = 0
    stale_leases_reclaimed: int = 0
    terminal_rows_pruned: int = 0
    candidates_committed: int = 0
    candidates_clarification: int = 0
    candidates_skipped_sensitive: int = 0


# ---------------------------------------------------------------------------
# M6.7 Stage 3: Derived Graph Projection Worker & Receipt Reconciliation Summaries
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeletionReceiptReconcileSummary:
    """Bounded counters for one periodic deletion-receipt reconciliation pass."""

    scanned: int = 0
    verified_absent: int = 0
    still_present: int = 0
    pending_events: int = 0
    blocked_dead_lettered: int = 0
    already_terminal: int = 0
    adapter_errors: int = 0
    skipped_no_adapter: int = 0


@dataclass(frozen=True)
class GraphProjectionReconcileSummary:
    """Bounded counters for one ``GraphProjectionSyncWorker`` pass."""

    claimed: int = 0
    processed: int = 0
    stale_rejected: int = 0
    cancelled_draining_or_deleted: int = 0
    retried: int = 0
    dead_lettered: int = 0
    stale_lease: int = 0
    swept_cancelled: int = 0
    swept_dead_lettered: int = 0
    receipts_verified_absent: int = 0
    receipts_blocked_dead_lettered: int = 0
    receipts_pending: int = 0
