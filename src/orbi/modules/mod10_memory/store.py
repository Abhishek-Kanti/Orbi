"""MOD-10: M6.1 PostgreSQL memory catalog, relational graph store, and tombstone deletion foundation."""

from __future__ import annotations

import hashlib
import logging
import re
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAError, TupleKey, format_ref
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.bitemporal import build_bitemporal_sql_predicate
from orbi.modules.mod10_memory.graph_authz import authorize_and_reconstruct_graph
from orbi.modules.mod10_memory.graph_pg import (
    PostgresAuthoritativeGraphFactStore,
    PostgresKnowledgeGraphQueryAdapter,
)
from orbi.modules.mod10_memory.ports import (
    AuthoritativeGraphFactStore,
    DerivedGraphProjectionSyncPort,
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    MAX_BOUNDED_GRAPH_HOPS,
    MemoryRetrievalPort,
)
from orbi.modules.mod10_memory.projection_diagnostics import (
    sanitize_projection_diagnostic_text,
    validate_projection_absence_report,
)
from orbi.modules.mod10_memory.embeddings import (
    EmbeddingPort,
    EmbeddingSpaceIdentity,
    format_pgvector_literal,
)
from orbi.modules.mod10_memory.errors import (
    EmbeddingError,
    LeaseBudgetExceededError,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryDeletionDerivedTargetPendingError,
    MemoryDeletionError,
    MemoryNotFoundError,
    MemoryProjectionLiveVerificationMismatchError,
    MemoryResolutionError,
    MemorySharingConfirmationRequiredError,
    MemoryTenantMismatchError,
)
from orbi.modules.mod10_memory.models import (
    DeletionReconcileSummary,
    DeletionRequestRecord,
    DeletionState,
    EmbeddingReconcileSummary,
    EmbeddingSyncState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphPathProjection,
    GraphTraversalResult,
    MemoryAuthContext,
    MemoryCategory,
    MemoryEdgeProjection,
    MemoryEmbeddingRecord,
    MemoryEntityProjection,
    MemorySearchResult,
    MemoryUnit,
    OpenFGAHygieneState,
    OpenFGAHygieneSummary,
    OutboxPruneSummary,
    ResolutionOrigin,
    StartupPreferencesResult,
    SyncState,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    normalize_memory_category,
)
from orbi.modules.mod10_memory.policy import MemoryVisibilityPolicy
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory")

# Canonical Level 3.5 transaction-scoped PostgreSQL advisory lock key for
# projection registry membership (shared on producers & deletion Phase 2 / finalizer;
# exclusive on sanctioned target registration / generation lifecycle writers).
_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID = 1067
_PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID = 1

_MAX_PG_BIGINT = 9223372036854775807
_MAX_PG_BIGINT_DECIMAL_DIGITS = 19
_DIRECT_GENERATION_SPAN_LIMIT = 10_000
_STRICT_POSITIVE_INT_RE = re.compile(r"^[1-9][0-9]*$")
_WHITESPACE_TRIM_CHARS = " \t\n\r\f\x0b"

_IN_PROGRESS_BUILD_STATUSES: tuple[str, ...] = (
    "INITIALIZING",
    "BARRIER_A_WAIT",
    "SNAPSHOTTING",
    "BARRIER_C_WAIT",
    "CATCHING_UP",
    "VERIFYING",
)
_LIVE_TARGET_STATUSES: tuple[str, ...] = (
    "REBUILDING",
    "SHADOW",
    "ACTIVE",
    "DRAINING",
)
# Stage 3 dual DRAINING policy: producers stop generating new GRAPH_UPSERT / GRAPH_RETIRE
# events for DRAINING (and DISABLED) targets; GRAPH_DELETE still targets _LIVE_TARGET_STATUSES.
_PRODUCER_WRITE_TARGET_STATUSES: tuple[str, ...] = (
    "REBUILDING",
    "SHADOW",
    "ACTIVE",
)
_CATEGORY_1_PROJECTION_AUDIT_EVENTS: frozenset[str] = frozenset(
    {
        "memory.projection.rebuild_started",
        "memory.projection.cutover",
        "memory.projection.activated",
        "memory.projection.decommissioned",
        "memory.projection.decommissioned_break_glass",
        "memory.projection.decommissioned_entire_projection_break_glass",
        "memory.projection.tombstone_drift",
        "memory.projection.shadow_tombstone_leak_detected",
        "memory.projection.target_deleted",
    }
)
_CATEGORY_2_PROJECTION_AUDIT_EVENTS: frozenset[str] = frozenset(
    {"memory.projection.registered"}
)
_POST_DECOMM_LIFECYCLE_AUDIT_EVENTS: frozenset[str] = frozenset(
    {
        "memory.projection.registered",
        "memory.projection.rebuild_started",
        "memory.projection.cutover",
        "memory.projection.activated",
        "memory.projection.tombstone_drift",
        "memory.projection.shadow_tombstone_leak_detected",
    }
)


def _is_non_blank(value: object) -> bool:
    """Return True iff ``value`` is a string containing non-whitespace (incl. vertical tab)."""
    return isinstance(value, str) and len(value.strip(_WHITESPACE_TRIM_CHARS)) > 0


def _parse_audit_generation_id(
    raw_value: object,
    *,
    allow_zero: bool = False,
) -> tuple[int | None, str | None]:
    """Strictly validate an untrusted audit ``generation_id`` before calling ``int()`` or SQL casts.

    Returns ``(parsed_int_or_none, error_code_or_none)``.
    Enforces ``len(str) <= 19`` BEFORE ``int()`` to prevent excessive CPU/memory use,
    Python int-str-digit ValueError, or PostgreSQL ``NumericValueOutOfRange``.
    """
    if raw_value is None:
        return (None, None) if allow_zero else (None, "generation_id_invalid_or_out_of_range")
    if type(raw_value) is int:
        if allow_zero and raw_value == 0:
            return (0, None)
        if 1 <= raw_value <= _MAX_PG_BIGINT:
            return (raw_value, None)
        return (None, "generation_id_invalid_or_out_of_range")
    if isinstance(raw_value, str):
        if allow_zero and raw_value == "0":
            return (0, None)
        if len(raw_value) == 0 or len(raw_value) > _MAX_PG_BIGINT_DECIMAL_DIGITS:
            return (None, "generation_id_invalid_or_out_of_range")
        if _STRICT_POSITIVE_INT_RE.fullmatch(raw_value) is None:
            return (None, "generation_id_invalid_or_out_of_range")
        parsed = int(raw_value)
        if 1 <= parsed <= _MAX_PG_BIGINT:
            return (parsed, None)
        return (None, "generation_id_invalid_or_out_of_range")
    return (None, "generation_id_invalid_or_out_of_range")


def _consumer_sql_predicate(alias: str, target_consumer: str, legacy_op_type: str) -> str:
    """Match explicit ``target_consumer`` rows and legacy pre-0014 synthetic inserts."""
    return (
        f"({alias}.target_consumer = '{target_consumer}' "
        f"OR ({alias}.target_consumer = 'LEGACY' AND {alias}.op_type = '{legacy_op_type}'))"
    )


_MEMORY_UNIT_COLUMNS = """
    memory_unit_id,
    tenant_id,
    created_by_user_id,
    owner_principal,
    subject_entity_ids,
    visibility_scope,
    sharing_basis,
    is_sensitive,
    content,
    summary,
    content_hash,
    source_provenance,
    corroborating_provenance,
    confirmation_count,
    last_confirmed_at,
    trust_tier,
    confidence,
    source_task_id,
    resolution_origin,
    valid_from,
    valid_to,
    recorded_from,
    recorded_to,
    superseded_by,
    deletion_state,
    deleted_at,
    deletion_request_id,
    sync_state,
    embedding_sync_state,
    source_version,
    deletion_completed_at,
    openfga_hygiene_state,
    openfga_hygiene_checked_at,
    openfga_hygiene_last_error,
    memory_category,
    created_at,
    updated_at
"""

_EMBEDDING_COLUMNS = """
    embedding_id,
    tenant_id,
    memory_unit_id,
    embedding_provider,
    embedding_model,
    embedding_config_hash,
    embedding_dim,
    content_hash,
    created_at,
    updated_at
"""

_DELETION_REQUEST_COLUMNS = """
    deletion_request_id,
    tenant_id,
    requested_by_user_id,
    requested_by_principal,
    target_memory_unit_ids,
    status,
    deletion_dependency_manifest,
    pg_lexical_done,
    vector_done,
    pg_graph_done,
    graph_recomputed_done,
    openfga_done,
    last_error,
    completed_at,
    propagation_sla_deadline_at,
    created_at,
    updated_at
"""


_CANONICAL_HASH_TOKEN_RE = re.compile(r"[a-z0-9]+")


def compute_memory_content_hash(content: str) -> str:
    """Compute canonical SHA-256 hex digest of normalized memory content.

    Used strictly as an ingestion-time duplicate-detection signal within a single scope
    and for redacted audit digests — NEVER as a cross-scope or fusion merge key.
    """
    normalized = " ".join(content.strip().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def compute_canonical_memory_content_hash(content: str) -> str:
    """Compute case- and punctuation-insensitive SHA-256 digest for tombstone anti-resurrection."""
    tokens = _CANONICAL_HASH_TOKEN_RE.findall(content.lower())
    normalized = " ".join(tokens) if tokens else " ".join(content.strip().lower().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _row_to_memory_unit(row: Mapping[str, Any]) -> MemoryUnit:
    return MemoryUnit(
        memory_unit_id=row["memory_unit_id"],
        tenant_id=row["tenant_id"],
        created_by_user_id=row["created_by_user_id"],
        owner_principal=row["owner_principal"],
        subject_entity_ids=tuple(row["subject_entity_ids"] or ()),
        visibility_scope=VisibilityScope(row["visibility_scope"]),
        sharing_basis=row["sharing_basis"],
        is_sensitive=bool(row["is_sensitive"]),
        content=row["content"],
        summary=row["summary"],
        content_hash=row["content_hash"],
        source_provenance=row["source_provenance"],
        corroborating_provenance=tuple(row["corroborating_provenance"] or ()),
        confirmation_count=int(row["confirmation_count"]),
        last_confirmed_at=row["last_confirmed_at"],
        trust_tier=TrustTier(row["trust_tier"]),
        confidence=float(row["confidence"]),
        source_task_id=row["source_task_id"],
        resolution_origin=ResolutionOrigin(row["resolution_origin"]),
        valid_from=row["valid_from"],
        valid_to=row["valid_to"],
        recorded_from=row["recorded_from"],
        recorded_to=row["recorded_to"],
        superseded_by=row["superseded_by"],
        deletion_state=DeletionState(row["deletion_state"]),
        deleted_at=row["deleted_at"],
        deletion_request_id=row["deletion_request_id"],
        sync_state=SyncState(row["sync_state"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        embedding_sync_state=EmbeddingSyncState(
            row.get("embedding_sync_state") or EmbeddingSyncState.PENDING.value
        ),
        source_version=int(row.get("source_version") or 1),
        deletion_completed_at=row.get("deletion_completed_at"),
        openfga_hygiene_state=OpenFGAHygieneState(
            row.get("openfga_hygiene_state") or OpenFGAHygieneState.CLEAN.value
        ),
        openfga_hygiene_checked_at=row.get("openfga_hygiene_checked_at"),
        openfga_hygiene_last_error=row.get("openfga_hygiene_last_error"),
        memory_category=(
            str(row["memory_category"]) if row.get("memory_category") is not None else None
        ),
    )


def _row_to_embedding_record(row: Mapping[str, Any]) -> MemoryEmbeddingRecord:
    return MemoryEmbeddingRecord(
        embedding_id=row["embedding_id"],
        tenant_id=row["tenant_id"],
        memory_unit_id=row["memory_unit_id"],
        embedding_provider=row["embedding_provider"],
        embedding_model=row["embedding_model"],
        embedding_config_hash=row["embedding_config_hash"],
        embedding_dim=int(row["embedding_dim"]),
        content_hash=row["content_hash"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def build_memory_embedding_text(*, summary: str | None, content: str | None) -> str:
    """Build deterministic document text for embedding a ``MemoryUnit``."""
    clean_content = (content or "").strip()
    clean_summary = (summary or "").strip()
    if clean_summary and clean_content and clean_summary != clean_content:
        return f"{clean_summary}\n{clean_content}"
    return clean_content or clean_summary


def _row_to_deletion_request(row: Mapping[str, Any]) -> DeletionRequestRecord:
    return DeletionRequestRecord(
        deletion_request_id=row["deletion_request_id"],
        tenant_id=row["tenant_id"],
        requested_by_user_id=row["requested_by_user_id"],
        requested_by_principal=row["requested_by_principal"],
        target_memory_unit_ids=tuple(row["target_memory_unit_ids"] or ()),
        status=DeletionState(row["status"]),
        deletion_dependency_manifest=dict(row["deletion_dependency_manifest"] or {}),
        pg_lexical_done=bool(row["pg_lexical_done"]),
        vector_done=bool(row["vector_done"]),
        graph_recomputed_done=bool(row["graph_recomputed_done"]),
        openfga_done=bool(row["openfga_done"]),
        last_error=row["last_error"],
        completed_at=row["completed_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        pg_graph_done=bool(row.get("pg_graph_done", False)),
        propagation_sla_deadline_at=row.get("propagation_sla_deadline_at"),
    )


class MemoryFoundationStore:
    """M6.1 authoritative memory catalog, relational graph, and tombstone deletion foundation."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        visibility_policy: MemoryVisibilityPolicy | None = None,
        embedding_adapter: EmbeddingPort | None = None,
        graph_fact_store: AuthoritativeGraphFactStore | None = None,
        graph_query_port: KnowledgeGraphQueryPort | None = None,
        derived_projection_adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        openfga_acl_write_timeout_seconds: float = 5.0,
        projection_verify_timeout_seconds: float = 5.0,
        deletion_propagation_sla_seconds: float = 300.0,
        deletion_projection_deferral_max_backoff_seconds: float = 30.0,
        direct_generation_span_limit: int = _DIRECT_GENERATION_SPAN_LIMIT,
        hygiene_batch_size: int = 20,
        hygiene_repair_quota: int = 15,
        hygiene_fast_tier_hours: int = 24,
        hygiene_fast_interval_minutes: int = 15,
        hygiene_steady_interval_hours: int = 24,
        outbox_terminal_retention_days: int = 30,
        monotonic_clock: Callable[[], float] | None = None,
    ) -> None:
        if openfga_acl_write_timeout_seconds <= 0.0 or openfga_acl_write_timeout_seconds > 5.0:
            raise ValueError("openfga_acl_write_timeout_seconds must be in (0.0, 5.0]")
        if projection_verify_timeout_seconds <= 0.0:
            raise ValueError("projection_verify_timeout_seconds must be > 0")
        if deletion_propagation_sla_seconds <= 0.0:
            raise ValueError("deletion_propagation_sla_seconds must be > 0")
        if deletion_projection_deferral_max_backoff_seconds <= 0.0:
            raise ValueError("deletion_projection_deferral_max_backoff_seconds must be > 0")
        if direct_generation_span_limit < 1:
            raise ValueError("direct_generation_span_limit must be >= 1")
        if hygiene_batch_size < 1:
            raise ValueError("hygiene_batch_size must be >= 1")
        if hygiene_repair_quota < 0 or hygiene_repair_quota > hygiene_batch_size:
            raise ValueError("hygiene_repair_quota must be between 0 and hygiene_batch_size")
        if hygiene_batch_size > 1 and hygiene_repair_quota >= hygiene_batch_size:
            raise ValueError(
                "hygiene_repair_quota must be < hygiene_batch_size when hygiene_batch_size > 1"
            )
        self._pools = pools
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._visibility_policy = visibility_policy or MemoryVisibilityPolicy()
        self._authz_gate = BranchAuthzFilter(pools, authz_service=authz_service)
        self._embedding_adapter = embedding_adapter
        self._graph_fact_store: AuthoritativeGraphFactStore = (
            graph_fact_store or PostgresAuthoritativeGraphFactStore(pools)
        )
        self._graph_query_port: KnowledgeGraphQueryPort = (
            graph_query_port or PostgresKnowledgeGraphQueryAdapter(pools)
        )
        self._derived_projection_adapters: dict[str, DerivedGraphProjectionSyncPort] = (
            dict(derived_projection_adapters) if derived_projection_adapters else {}
        )
        self._openfga_acl_write_timeout_seconds = float(openfga_acl_write_timeout_seconds)
        self._projection_verify_timeout_seconds = float(projection_verify_timeout_seconds)
        self._deletion_propagation_sla_seconds = float(deletion_propagation_sla_seconds)
        self._deletion_projection_deferral_max_backoff_seconds = float(
            deletion_projection_deferral_max_backoff_seconds
        )
        self._direct_generation_span_limit = int(direct_generation_span_limit)
        self._hygiene_batch_size = int(hygiene_batch_size)
        self._hygiene_repair_quota = int(hygiene_repair_quota)
        self._hygiene_fast_tier_hours = int(hygiene_fast_tier_hours)
        self._hygiene_fast_interval_minutes = int(hygiene_fast_interval_minutes)
        self._hygiene_steady_interval_hours = int(hygiene_steady_interval_hours)
        self._outbox_terminal_retention_days = int(outbox_terminal_retention_days)
        self._monotonic_clock: Callable[[], float] = monotonic_clock or time.monotonic
        # Optional deterministic hooks for multi-connection PostgreSQL concurrency tests (None in prod).
        self._on_after_producer_advisory_lock: Callable[[], None] | None = None
        self._on_before_finalization_target_lock: Callable[[], None] | None = None
        self._on_after_finalization_target_lock: Callable[[], None] | None = None
        self._on_after_live_verification_before_finalize: Callable[[], None] | None = None
        self._on_before_prune_lock: Callable[[], None] | None = None
        self._on_after_sweep_discovery: Callable[[], None] | None = None
        self._on_after_claim_advisory_lock: Callable[[], None] | None = None

    @property
    def pools(self) -> DatabasePools:
        """Expose underlying ``DatabasePools`` for MOD-10 retrieval branch wiring."""
        return self._pools

    @property
    def embedding_adapter(self) -> EmbeddingPort | None:
        """Return configured provider-independent ``EmbeddingPort``, if enabled."""
        return self._embedding_adapter

    @property
    def authz_gate(self) -> BranchAuthzFilter:
        """Expose the Stage-3 pre-fusion PostgreSQL tombstone + OpenFGA gate."""
        return self._authz_gate

    @property
    def visibility_policy(self) -> MemoryVisibilityPolicy:
        """Expose the deterministic visibility policy."""
        return self._visibility_policy

    @property
    def graph_fact_store(self) -> AuthoritativeGraphFactStore:
        """Expose the PostgreSQL-transactional authoritative graph-fact store."""
        return self._graph_fact_store

    @property
    def graph_query_port(self) -> KnowledgeGraphQueryPort:
        """Expose the query-only derived knowledge graph query port."""
        return self._graph_query_port

    def build_default_retriever(
        self,
        *,
        embedding_adapter: EmbeddingPort | None = None,
    ) -> MemoryRetrievalPort:
        """Construct a default ``HybridMemoryRetriever`` wired to this store's ports."""
        from orbi.modules.mod10_memory.retriever import HybridMemoryRetriever

        return HybridMemoryRetriever.from_store(
            self._pools,
            store=self,
            embedding_adapter=(
                embedding_adapter if embedding_adapter is not None else self._embedding_adapter
            ),
            graph_query_port=self._graph_query_port,
        )

    def retrieve_startup_preferences(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        max_items: int = 5,
        categories: Sequence[str] = (
            MemoryCategory.PREFERENCE.value,
            MemoryCategory.CONSTRAINT.value,
            MemoryCategory.FACT.value,
        ),
        now_utc: datetime | None = None,
    ) -> StartupPreferencesResult:
        """Retrieve bounded, OpenFGA-authorized startup preferences & durable facts.

        Enforces:
        - Active beliefs only (``deletion_state = 'ACTIVE'``, ``recorded_to IS NULL``,
          and non-expired ``valid_to``).
        - Non-sensitive only (``is_sensitive = FALSE``).
        - Trusted tiers only (excludes ``untrusted_external``); explicit preferences strictly
          outrank inferred preferences.
        - Mandatory fail-closed OpenFGA verification via ``BranchAuthzFilter``.
        """
        resolved_max = max(1, min(25, int(max_items)))
        norm_cats = [
            c
            for c in (normalize_memory_category(raw, strict=False) for raw in categories)
            if c is not None
        ]
        if not norm_cats:
            return StartupPreferencesResult(items=(), failed_closed=False, reason="EMPTY_CATEGORIES")

        resolved_now = now_utc or datetime.now(timezone.utc)
        overfetch = min(max(resolved_max * 6, 30), 150)

        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_MEMORY_UNIT_COLUMNS}
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND deletion_state = 'ACTIVE'
                  AND recorded_to IS NULL
                  AND valid_from <= %s
                  AND (valid_to IS NULL OR valid_to > %s)
                  AND is_sensitive = FALSE
                  AND trust_tier IN ('system_verified', 'user_explicit', 'user_inferred')
                  AND memory_category = ANY(%s)
                  AND (visibility_scope <> 'private_user' OR owner_principal = %s)
                  AND (
                      (content IS NOT NULL AND char_length(btrim(content)) > 0)
                      OR (summary IS NOT NULL AND char_length(btrim(summary)) > 0)
                  )
                ORDER BY
                    CASE memory_category
                        WHEN 'preference' THEN 0
                        WHEN 'constraint' THEN 1
                        WHEN 'fact' THEN 2
                        ELSE 3
                    END ASC,
                    CASE trust_tier
                        WHEN 'system_verified' THEN 0
                        WHEN 'user_explicit' THEN 1
                        WHEN 'user_inferred' THEN 2
                        ELSE 3
                    END ASC,
                    confirmation_count DESC,
                    confidence DESC,
                    updated_at DESC,
                    memory_unit_id ASC
                LIMIT %s
                """,
                (
                    auth_ctx.tenant_id,
                    resolved_now,
                    resolved_now,
                    norm_cats,
                    auth_ctx.actor_principal,
                    overfetch,
                ),
            ).fetchall()

        if not rows:
            return StartupPreferencesResult(items=(), failed_closed=False, reason="EMPTY")

        ordered_units = [_row_to_memory_unit(r) for r in rows]
        candidate_ids = [u.memory_unit_id for u in ordered_units]

        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=candidate_ids,
            active_belief_only=True,
        )
        if gate.failed_closed:
            return StartupPreferencesResult(
                items=(),
                failed_closed=True,
                reason=gate.reason,
            )

        allowed_set = set(gate.authorized_ids)
        authorized_units = tuple(
            u for u in ordered_units if u.memory_unit_id in allowed_set
        )[:resolved_max]
        cat_counts: dict[str, int] = {}
        for u in authorized_units:
            cname = u.memory_category or "uncategorized"
            cat_counts[cname] = cat_counts.get(cname, 0) + 1

        return StartupPreferencesResult(
            items=authorized_units,
            failed_closed=False,
            reason="OK" if authorized_units else "EMPTY",
            category_counts=cat_counts,
        )

    def create_memory_unit(
        self,
        *,
        tenant_id: UUID,
        created_by_user_id: UUID,
        content: str,
        summary: str = "",
        subject_entity_ids: Sequence[str] = (),
        proposed_visibility: VisibilityScope | None = None,
        explicit_user_confirmation: bool = False,
        approved_sharing_rule_id: str | None = None,
        category: str | None = None,
        is_sensitive: bool = False,
        custom_reader_user_ids: Sequence[UUID] = (),
        source_provenance: str = "user:direct",
        trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
        confidence: float = 1.0,
        source_task_id: UUID | None = None,
        valid_from: datetime | None = None,
        valid_to: datetime | None = None,
        graph_entities: Sequence[GraphEntityAssertionInput] = (),
        graph_edges: Sequence[GraphEdgeInput] = (),
        correlation_id: UUID | None = None,
    ) -> MemoryUnit:
        """Persist a new ``MemoryUnit`` with coordinated tenant checks, OpenFGA tuples, and audit."""
        cleaned_content = content.strip()
        if not cleaned_content:
            raise ValueError("Memory content must not be empty")
        if not (0.0 <= confidence <= 1.0):
            raise ValueError("confidence must be between 0.0 and 1.0")
        if valid_from is not None and (valid_from.tzinfo is None or valid_from.utcoffset() is None):
            raise ValueError("valid_from must be timezone-aware")
        if valid_to is not None and (valid_to.tzinfo is None or valid_to.utcoffset() is None):
            raise ValueError("valid_to must be timezone-aware")

        corr_id = correlation_id or uuid4()
        now_utc = datetime.now(timezone.utc)
        resolved_valid_from = valid_from or now_utc
        if valid_to is not None and valid_to < resolved_valid_from:
            raise ValueError("valid_to must be >= valid_from")

        # 1. Deterministic MOD-10 visibility classification (defaults to PRIVATE_USER).
        decision = self._visibility_policy.evaluate(
            tenant_id=tenant_id,
            proposed_visibility=proposed_visibility,
            explicit_user_confirmation=explicit_user_confirmation,
            approved_sharing_rule_id=approved_sharing_rule_id,
            category=category,
            is_sensitive=is_sensitive,
            custom_reader_user_ids=custom_reader_user_ids,
        )
        if decision.requires_user_confirmation:
            raise MemorySharingConfirmationRequiredError(
                f"Sharing memory requires explicit user confirmation or an approved rule ({decision.reason})"
            )

        resolved_visibility = decision.resolved_visibility
        sharing_basis = decision.sharing_basis
        # Normalize canonical memory_category cleanly while allowing custom ApprovedSharingRule
        # tags (e.g. 'household_groceries') when an explicit approved_sharing_rule_id is present.
        persisted_category = normalize_memory_category(
            category,
            strict=(approved_sharing_rule_id is None),
            fallback=None,
        )
        owner_principal = format_ref("user", created_by_user_id)
        tenant_ref = format_ref("tenant", tenant_id)

        # 2. Verify MOD-09 sharing authorization before creating any shared/custom-ACL memory.
        if resolved_visibility in (VisibilityScope.SHARED_TENANT, VisibilityScope.CUSTOM_ACL):
            share_authz = self._authz_service.authorize_memory_share(
                tenant_id=tenant_id,
                user_id=created_by_user_id,
                correlation_id=corr_id,
            )
            if share_authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify sharing authorization fail-closed: {share_authz.reason}"
                )
            if not share_authz.allowed:
                raise MemoryAuthorizationError(
                    f"Contributor {owner_principal} is not authorized to share in {tenant_ref}"
                )

        memory_unit_id = uuid4()
        content_hash = compute_memory_content_hash(cleaned_content)
        normalized_subjects = list(
            dict.fromkeys(s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip())
        )
        normalized_custom_readers = [
            str(uid) for uid in dict.fromkeys(custom_reader_user_ids)
        ]
        resolved_summary = summary.strip() or cleaned_content[:240]
        outbox_event_id = uuid4()
        embedding_outbox_event_id = uuid4()

        # 3. Short atomic PostgreSQL transaction FIRST (zero OpenFGA HTTP I/O inside transaction).
        #    Commits memory_units + graph projections + durable ACL_UPDATE outbox + MOD-15 audit.
        with self._pools.memory_connection() as conn:
            # Explicit transactional tenant membership checks (in addition to composite FK).
            self._require_tenant_member(conn, tenant_id=tenant_id, user_id=created_by_user_id)
            if resolved_visibility == VisibilityScope.CUSTOM_ACL:
                for reader_uid in dict.fromkeys(custom_reader_user_ids):
                    self._require_tenant_member(conn, tenant_id=tenant_id, user_id=reader_uid)

            row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    subject_entity_ids,
                    visibility_scope,
                    sharing_basis,
                    is_sensitive,
                    content,
                    summary,
                    content_hash,
                    source_provenance,
                    corroborating_provenance,
                    confirmation_count,
                    trust_tier,
                    confidence,
                    source_task_id,
                    resolution_origin,
                    valid_from,
                    valid_to,
                    recorded_from,
                    deletion_state,
                    sync_state,
                    memory_category
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    '[]'::jsonb, 1, %s, %s, %s, %s, %s, %s, %s, 'ACTIVE', 'PENDING_OUTBOX', %s
                )
                RETURNING {_MEMORY_UNIT_COLUMNS}
                """,
                (
                    memory_unit_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    normalized_subjects,
                    resolved_visibility.value,
                    sharing_basis,
                    is_sensitive,
                    cleaned_content,
                    resolved_summary,
                    content_hash,
                    source_provenance,
                    trust_tier.value,
                    float(confidence),
                    source_task_id,
                    ResolutionOrigin.CREATE.value,
                    resolved_valid_from,
                    valid_to,
                    now_utc,
                    persisted_category,
                ),
            ).fetchone()
            assert row is not None
            unit = _row_to_memory_unit(row)

            self._graph_fact_store.write_unit_facts(
                conn,
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                graph_entities=graph_entities,
                graph_edges=graph_edges,
            )

            outbox_payload: dict[str, Any] = {
                "memory_unit_id": str(memory_unit_id),
                "content_hash": content_hash,
                "graph_entity_count": len(graph_entities),
                "graph_edge_count": len(graph_edges),
            }
            if resolved_visibility == VisibilityScope.CUSTOM_ACL and normalized_custom_readers:
                outbox_payload["custom_reader_user_ids"] = normalized_custom_readers

            # Canonical producer order: Level 3.5 (shared advisory lock) -> Level 4 (targets)
            # -> Level 5 (builds) -> Level 7 (outbox inserts), matching _commit_versioned_transition.
            self._fanout_graph_projection_events_in_conn(
                conn,
                tenant_id=tenant_id,
                events=(
                    (
                        memory_unit_id,
                        "GRAPH_UPSERT",
                        1,
                        {
                            "memory_unit_id": str(memory_unit_id),
                            "source_version": 1,
                            "resolution_origin": ResolutionOrigin.CREATE.value,
                        },
                    ),
                ),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id,
                    tenant_id,
                    memory_unit_id,
                    op_type,
                    target_consumer,
                    source_version,
                    payload,
                    status
                )
                VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', 1, %s, 'PENDING')
                """,
                (
                    outbox_event_id,
                    tenant_id,
                    memory_unit_id,
                    Jsonb(outbox_payload),
                ),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id,
                    tenant_id,
                    memory_unit_id,
                    op_type,
                    target_consumer,
                    source_version,
                    payload,
                    status
                )
                VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', 1, %s, 'PENDING')
                """,
                (
                    embedding_outbox_event_id,
                    tenant_id,
                    memory_unit_id,
                    Jsonb(
                        {
                            "memory_unit_id": str(memory_unit_id),
                            "content_hash": content_hash,
                            "operation": "EMBEDDING_UPSERT",
                        }
                    ),
                ),
            )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                task_id=source_task_id,
                event_type="memory.unit.created",
                actor=owner_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "memory_unit_id": str(memory_unit_id),
                    "visibility_scope": resolved_visibility.value,
                    "sharing_basis": sharing_basis,
                    "trust_tier": trust_tier.value,
                    "is_sensitive": is_sensitive,
                    "content_hash": content_hash,
                    "subject_count": len(normalized_subjects),
                    "graph_entity_count": len(graph_entities),
                    "graph_edge_count": len(graph_edges),
                    "outbox_event_id": str(outbox_event_id),
                    "embedding_outbox_event_id": str(embedding_outbox_event_id),
                },
                conn=conn,
            )

        # 4. Immediate post-commit OpenFGA convergence driven from latest PG state via outbox.
        #    If OpenFGA fails/times out, the durable PENDING outbox row remains for reconciliation
        #    and Gate B (OpenFGA) stays fail-closed (zero unauthorized exposure).
        self.sync_acl_outbox_event(
            tenant_id=tenant_id,
            event_id=outbox_event_id,
            worker_id="inline:create_memory_unit",
            actor=owner_principal,
            correlation_id=corr_id,
        )

        # 5. Best-effort post-commit embedding sync (strictly outside PG transaction; provider
        #    failures NEVER fail memory creation and leave UPSERT PENDING for retry).
        if self._embedding_adapter is not None:
            self.sync_embedding_outbox_event(
                tenant_id=tenant_id,
                event_id=embedding_outbox_event_id,
                worker_id="inline:create_memory_unit",
                actor=owner_principal,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )

        refreshed = self.get_memory_unit(memory_unit_id)
        if refreshed is not None:
            unit = refreshed

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.unit.created",
            "Created governed MemoryUnit in orbi_memory",
            module="MOD-10",
            task_id=source_task_id,
            correlation_id=corr_id,
            metadata={
                "memory_unit_id": str(memory_unit_id),
                "visibility_scope": resolved_visibility.value,
                "sharing_basis": sharing_basis,
                "trust_tier": trust_tier.value,
                "is_sensitive": is_sensitive,
                "sync_state": unit.sync_state.value,
                "graph_entity_count": len(graph_entities),
                "graph_edge_count": len(graph_edges),
            },
        )
        return unit

    def _derive_desired_tuples(
        self,
        unit: MemoryUnit | None,
        *,
        custom_reader_user_ids: Sequence[str] = (),
    ) -> set[TupleKey]:
        """Derive exact desired OpenFGA tuples strictly from latest authoritative PG state."""
        if unit is None or unit.deletion_state != DeletionState.ACTIVE:
            return set()

        mem_ref = format_ref("memory_unit", unit.memory_unit_id)
        tenant_ref = format_ref("tenant", unit.tenant_id)
        desired: set[TupleKey] = {
            TupleKey(user=unit.owner_principal, relation="owner_principal", object=mem_ref),
            TupleKey(user=tenant_ref, relation="tenant", object=mem_ref),
        }
        if unit.visibility_scope == VisibilityScope.SHARED_TENANT:
            desired.add(TupleKey(user=tenant_ref, relation="shared_tenant", object=mem_ref))
        elif unit.visibility_scope == VisibilityScope.CUSTOM_ACL:
            for raw_uid in dict.fromkeys(custom_reader_user_ids):
                desired.add(
                    TupleKey(
                        user=format_ref("user", raw_uid),
                        relation="reader",
                        object=mem_ref,
                    )
                )
        return desired

    def _compute_bounded_openfga_write_timeout(
        self,
        *,
        lease_deadline_monotonic: float | None,
        lease_safety_margin: float,
        operation: str,
    ) -> float:
        """Enforce monotonic lease-deadline guard immediately before an external OpenFGA write."""
        max_write_timeout = self._openfga_acl_write_timeout_seconds
        if lease_deadline_monotonic is None:
            return max_write_timeout
        remaining = lease_deadline_monotonic - self._monotonic_clock()
        if remaining <= lease_safety_margin:
            raise LeaseBudgetExceededError(
                f"Lease budget exhausted before {operation} "
                f"(remaining={remaining:.3f}s <= margin={lease_safety_margin:.3f}s)"
            )
        return min(max_write_timeout, remaining - lease_safety_margin)

    def _compensate_revoke_memory_openfga(
        self,
        *,
        memory_unit_id: UUID,
        actor: str,
        correlation_id: UUID,
    ) -> str | None:
        """Best-effort compensating OpenFGA revocation + exhaustive zero-tuple verification.

        Always executes strictly outside PostgreSQL transactions with timeout <= 5.0s.
        Returns ``None`` on verified zero tuples, or a redacted error summary string on failure.
        """
        mem_ref = format_ref("memory_unit", memory_unit_id)
        timeout = self._openfga_acl_write_timeout_seconds
        try:
            existing = self._authz_service.read_object_tuples(
                obj=mem_ref,
                timeout_seconds=timeout,
            )
            if existing:
                self._authz_service.delete_entity_tuples(
                    deletes=existing,
                    actor=actor,
                    correlation_id=correlation_id,
                    timeout_seconds=timeout,
                )
            remaining = self._authz_service.read_object_tuples(
                obj=mem_ref,
                timeout_seconds=timeout,
            )
            if remaining:
                return (
                    f"CompensatingOpenFGARevocationIncomplete: "
                    f"{len(remaining)} tuple(s) remained after revocation"
                )
            return None
        except Exception as exc:
            return f"{type(exc).__name__}: {str(exc)[:240]}"

    def _mark_unit_hygiene_repair_pending(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        error_text: str,
    ) -> None:
        """Mark a non-ACTIVE unit ``openfga_hygiene_state = 'REPAIR_PENDING'`` in a short TX."""
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET openfga_hygiene_state = 'REPAIR_PENDING',
                    openfga_hygiene_last_error = %s,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND deletion_state != 'ACTIVE'
                """,
                (error_text[:400], tenant_id, memory_unit_id),
            )

    def _sweep_cancelled_and_exhausted_outbox_rows(
        self,
        *,
        target_consumer: str,
        legacy_op_type: str,
        max_attempts: int,
        batch_size: int,
        actor: str,
        correlation_id: UUID,
        tenant_id: UUID | None = None,
        target_projection_name: str | None = None,
        generation_id: int | None = None,
    ) -> tuple[int, int]:
        """Two-TX canonical-order sweep enforcing strict P1 (CANCELLED) -> P2 (DEAD_LETTERED) precedence.

        Never holds an outbox lock while acquiring ``memory_units`` or ``memory_deletion_requests`` locks.
        Supports optional ``(target_projection_name, generation_id)`` scoping for ``GRAPH_PROJECTION``.
        """
        consumer_pred = _consumer_sql_predicate("o", target_consumer, legacy_op_type)
        tenant_clause = "AND o.tenant_id = %s" if tenant_id is not None else ""
        proj_clause = (
            "AND o.target_projection_name = %s" if target_projection_name is not None else ""
        )
        gen_clause = "AND o.generation_id = %s" if generation_id is not None else ""
        swept_cancelled = 0
        swept_dead_lettered = 0

        # ------------------------------------------------------------------
        # Step 1 (Priority 1 — Highest): cancel_requested = TRUE -> CANCELLED
        # Covers BOTH PENDING and expired PROCESSING rows, even when attempt_count >= max_attempts!
        # ------------------------------------------------------------------
        with self._pools.memory_connection() as conn:
            p1_params: list[Any] = []
            if tenant_id is not None:
                p1_params.append(tenant_id)
            if target_projection_name is not None:
                p1_params.append(target_projection_name)
            if generation_id is not None:
                p1_params.append(int(generation_id))
            p1_params.append(int(batch_size))
            p1_candidates = conn.execute(
                f"""
                SELECT o.event_id, o.tenant_id, o.memory_unit_id, o.lease_token, o.payload
                FROM orbi_memory.memory_sync_outbox o
                WHERE {consumer_pred}
                  {tenant_clause}
                  {proj_clause}
                  {gen_clause}
                  AND o.cancel_requested = TRUE
                  AND (
                      o.status = 'PENDING'
                      OR (o.status = 'PROCESSING' AND (o.locked_until IS NULL OR o.locked_until <= now()))
                  )
                ORDER BY o.event_seq ASC
                LIMIT %s
                """,
                tuple(p1_params),
            ).fetchall()

        for cand in p1_candidates:
            if self._finalize_swept_outbox_candidate(
                candidate=cand,
                target_consumer=target_consumer,
                max_attempts=max_attempts,
                actor=actor,
                correlation_id=correlation_id,
                expected_priority="P1",
            ) == "cancelled":
                swept_cancelled += 1

        # ------------------------------------------------------------------
        # Step 2 (Priority 2): cancel_requested = FALSE AND attempt_count >= max_attempts -> DEAD_LETTERED
        # TX 2 revalidates cancel_requested under lock: if flipped TRUE concurrently, applies P1 CANCELLED!
        # ------------------------------------------------------------------
        with self._pools.memory_connection() as conn:
            p2_params: list[Any] = []
            if tenant_id is not None:
                p2_params.append(tenant_id)
            if target_projection_name is not None:
                p2_params.append(target_projection_name)
            if generation_id is not None:
                p2_params.append(int(generation_id))
            p2_params.extend([int(max_attempts), int(batch_size)])
            p2_candidates = conn.execute(
                f"""
                SELECT o.event_id, o.tenant_id, o.memory_unit_id, o.lease_token, o.payload
                FROM orbi_memory.memory_sync_outbox o
                WHERE {consumer_pred}
                  {tenant_clause}
                  {proj_clause}
                  {gen_clause}
                  AND o.cancel_requested = FALSE
                  AND (o.attempt_count - o.deferral_count) >= %s
                  AND (
                      o.status = 'PENDING'
                      OR (o.status = 'PROCESSING' AND (o.locked_until IS NULL OR o.locked_until <= now()))
                  )
                ORDER BY o.event_seq ASC
                LIMIT %s
                """,
                tuple(p2_params),
            ).fetchall()

        if p2_candidates and self._on_after_sweep_discovery is not None:
            self._on_after_sweep_discovery()

        for cand in p2_candidates:
            outcome = self._finalize_swept_outbox_candidate(
                candidate=cand,
                target_consumer=target_consumer,
                max_attempts=max_attempts,
                actor=actor,
                correlation_id=correlation_id,
                expected_priority="P2",
            )
            if outcome == "cancelled":
                swept_cancelled += 1
            elif outcome == "dead_lettered":
                swept_dead_lettered += 1

        return swept_cancelled, swept_dead_lettered

    def _finalize_swept_outbox_candidate(
        self,
        *,
        candidate: Mapping[str, Any],
        target_consumer: str,
        max_attempts: int,
        actor: str,
        correlation_id: UUID,
        expected_priority: str,
    ) -> str:
        """Sweep TX 2: lock in strict canonical order, revalidate lease/expiry/cancel_requested, transition."""
        event_id: UUID = candidate["event_id"]
        tenant_id: UUID = candidate["tenant_id"]
        memory_unit_id: UUID = candidate["memory_unit_id"]
        expected_lease_token: UUID | None = candidate["lease_token"]
        payload = dict(candidate["payload"] or {})
        raw_del_req_id = payload.get("deletion_request_id")
        deletion_request_id: UUID | None = None
        if target_consumer == "DELETION_COORDINATOR" and raw_del_req_id:
            try:
                deletion_request_id = UUID(str(raw_del_req_id))
            except ValueError:
                deletion_request_id = None

        with self._pools.memory_connection() as conn:
            # Level 1: memory_deletion_requests (deletion coordinator only)
            del_req_row: dict[str, Any] | None = None
            unit_ids_to_lock: list[UUID] = [memory_unit_id]
            if deletion_request_id is not None:
                del_req_row = conn.execute(
                    """
                    SELECT deletion_request_id, status, target_memory_unit_ids
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, deletion_request_id),
                ).fetchone()
                if del_req_row is not None:
                    req_targets = list(del_req_row["target_memory_unit_ids"] or ())
                    unit_ids_to_lock = sorted(set([*req_targets, memory_unit_id]))

            # Level 2: memory_units ORDER BY memory_unit_id ASC FOR UPDATE
            conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                ORDER BY memory_unit_id ASC
                FOR UPDATE
                """,
                (tenant_id, unit_ids_to_lock),
            ).fetchall()

            # Level 7: memory_sync_outbox FOR UPDATE
            locked_outbox = conn.execute(
                """
                SELECT event_id,
                       status,
                       op_type,
                       target_projection_name,
                       generation_id,
                       source_version,
                       attempt_count,
                       deferral_count,
                       lease_token,
                       cancel_requested,
                       locked_until,
                       last_error,
                       payload,
                       (locked_until IS NULL OR locked_until <= now()) AS is_expired
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if locked_outbox is None:
                return "skipped"

            status = str(locked_outbox["status"])
            if status not in ("PENDING", "PROCESSING"):
                return "skipped"
            if status == "PROCESSING" and not bool(locked_outbox["is_expired"]):
                return "skipped"
            if locked_outbox["lease_token"] != expected_lease_token:
                return "skipped"

            # Priority 1 ALWAYS overrides Priority 2 (even if expected_priority == "P2" and
            # cancel_requested flipped TRUE concurrently between TX 1 and TX 2!).
            if bool(locked_outbox["cancel_requested"]):
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(processed_at, now()),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                # If an expired PROCESSING ACL lease is P1-cancelled after the unit already left
                # ACTIVE (e.g., COMPLETED deletion), flag REPAIR_PENDING so recurring OpenFGA
                # hygiene prioritizes reconciling any tuple written before the ACL worker crashed.
                if target_consumer == "ACL" and status == "PROCESSING":
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET openfga_hygiene_state = 'REPAIR_PENDING',
                            openfga_hygiene_last_error = COALESCE(
                                openfga_hygiene_last_error,
                                'Expired PROCESSING ACL lease cancelled by P1 sweep on non-ACTIVE unit'
                            ),
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state != 'ACTIVE'
                        """,
                        (tenant_id, memory_unit_id),
                    )
                return "cancelled"

            if expected_priority == "P1":
                return "skipped"

            current_attempts = int(locked_outbox["attempt_count"])
            current_deferrals = int(locked_outbox.get("deferral_count") or 0)
            if (current_attempts - current_deferrals) < int(max_attempts):
                return "skipped"

            # Priority 2: exhausted attempts -> DEAD_LETTERED
            if (
                target_consumer == "DELETION_COORDINATOR"
                and del_req_row is not None
                and str(del_req_row["status"]) == DeletionState.COMPLETED.value
            ):
                # R1 protection: never regress COMPLETED deletion request!
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(processed_at, now()),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "cancelled"

            if target_consumer == "GRAPH_PROJECTION":
                from orbi.modules.mod10_memory.projection_diagnostics import (
                    MAX_LAST_ERROR_LEN,
                    parse_and_resanitize_stored_error,
                )

                raw_prior = locked_outbox["last_error"]
                if raw_prior:
                    err_cat, resan = parse_and_resanitize_stored_error(
                        str(raw_prior), max_length=MAX_LAST_ERROR_LEN
                    )
                    dlq_error = resan or f"[{err_cat}] LEASE_EXPIRED_MAX_ATTEMPTS"
                else:
                    err_cat = "INTERNAL_ERROR"
                    dlq_error = "[INTERNAL_ERROR] LEASE_EXPIRED_MAX_ATTEMPTS"
            else:
                err_cat = "INTERNAL_ERROR"
                dlq_error = str(locked_outbox["last_error"] or "LEASE_EXPIRED_MAX_ATTEMPTS")[:400]
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'DEAD_LETTERED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (dlq_error, tenant_id, event_id),
            )

            if target_consumer == "GRAPH_PROJECTION":
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.dlq.graph_projection_dead_lettered",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "event_id": str(event_id),
                        "memory_unit_id": str(memory_unit_id),
                        "op_type": str(locked_outbox["op_type"]),
                        "projection_name": locked_outbox["target_projection_name"],
                        "generation_id": locked_outbox["generation_id"],
                        "source_version": int(locked_outbox["source_version"]),
                        "attempt_count": current_attempts,
                        "error_category": err_cat,
                        "error_summary": dlq_error[:200],
                    },
                    conn=conn,
                )
            elif target_consumer == "ACL":
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET sync_state = 'FAILED_DLQ',
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND deletion_state = 'ACTIVE'
                    """,
                    (tenant_id, memory_unit_id),
                )
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.acl.dead_lettered",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "event_id": str(event_id),
                        "memory_unit_id": str(memory_unit_id),
                        "attempt_count": current_attempts,
                        "error": dlq_error,
                    },
                    conn=conn,
                )
            elif target_consumer == "EMBEDDING":
                locked_payload = dict(locked_outbox["payload"] or {})
                expected_hash = locked_payload.get("content_hash")
                if expected_hash is not None:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET embedding_sync_state = 'FAILED_DLQ',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                          AND content_hash = %s
                        """,
                        (tenant_id, memory_unit_id, str(expected_hash)),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET embedding_sync_state = 'FAILED_DLQ',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                        """,
                        (tenant_id, memory_unit_id),
                    )
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.embedding.dead_lettered",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "event_id": str(event_id),
                        "memory_unit_id": str(memory_unit_id),
                        "attempt_count": current_attempts,
                        "error": dlq_error,
                    },
                    conn=conn,
                )
            elif target_consumer == "DELETION_COORDINATOR" and deletion_request_id is not None:
                updated_req = conn.execute(
                    """
                    UPDATE orbi_memory.memory_deletion_requests
                    SET status = 'FAILED_REQUIRES_RECONCILIATION',
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND deletion_request_id = %s
                      AND status != 'COMPLETED'
                    RETURNING target_memory_unit_ids
                    """,
                    (dlq_error, tenant_id, deletion_request_id),
                ).fetchone()
                if updated_req is not None:
                    t_ids = list(updated_req["target_memory_unit_ids"] or ())
                    if t_ids:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_units
                            SET deletion_state = 'FAILED_REQUIRES_RECONCILIATION',
                                sync_state = 'FAILED_DLQ',
                                updated_at = now()
                            WHERE tenant_id = %s
                              AND memory_unit_id = ANY(%s)
                              AND deletion_state != 'COMPLETED'
                            """,
                            (tenant_id, t_ids),
                        )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.deletion.failed_reconciliation",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "deletion_request_id": str(deletion_request_id),
                            "event_id": str(event_id),
                            "target_memory_unit_ids": [str(m) for m in t_ids],
                            "attempt_count": current_attempts,
                            "error": dlq_error,
                        },
                        conn=conn,
                    )
            return "dead_lettered"

    def _converge_memory_acl_to_latest_state(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        custom_reader_user_ids: Sequence[str] = (),
        actor: str = "system:memory_acl_reconciler",
        correlation_id: UUID | None = None,
        lease_deadline_monotonic: float | None = None,
        lease_safety_margin: float = 2.0,
    ) -> tuple[int, int]:
        """Converge OpenFGA tuples to the latest authoritative PostgreSQL state (revoke-first).

        Enforces the per-write monotonic lease-deadline guard immediately before EVERY
        external OpenFGA write (both ``delete_entity_tuples`` and ``register_entity_tuples``)
        and caps each write's HTTP timeout to ``<= openfga_acl_write_timeout_seconds`` (5.0s).
        """
        unit = self.get_memory_unit(memory_unit_id)
        if unit is not None and unit.tenant_id != tenant_id:
            raise MemoryTenantMismatchError("Outbox event tenant_id does not match MemoryUnit")

        desired = self._derive_desired_tuples(
            unit,
            custom_reader_user_ids=custom_reader_user_ids,
        )
        mem_ref = format_ref("memory_unit", memory_unit_id)

        read_timeout = self._compute_bounded_openfga_write_timeout(
            lease_deadline_monotonic=lease_deadline_monotonic,
            lease_safety_margin=lease_safety_margin,
            operation="read_object_tuples",
        )
        current = set(
            self._authz_service.read_object_tuples(
                obj=mem_ref,
                timeout_seconds=read_timeout,
            )
        )

        to_delete = sorted(current - desired, key=lambda t: (t.object, t.relation, t.user))
        to_write = sorted(desired - current, key=lambda t: (t.object, t.relation, t.user))

        def _make_timeout_provider(prefix: str) -> Callable[[str], float]:
            def _provide(operation: str) -> float:
                return self._compute_bounded_openfga_write_timeout(
                    lease_deadline_monotonic=lease_deadline_monotonic,
                    lease_safety_margin=lease_safety_margin,
                    operation=f"{prefix}.{operation}",
                )

            return _provide

        # Fail-closed ordering: always revoke obsolete tuples BEFORE writing any new tuples.
        # Per-Write Guard: check budget before entering AND recompute monotonic lease budget
        # immediately before EVERY internal read, initial write, and retry write inside
        # delete_entity_tuples / register_entity_tuples via timeout_provider.
        if to_delete:
            delete_timeout = self._compute_bounded_openfga_write_timeout(
                lease_deadline_monotonic=lease_deadline_monotonic,
                lease_safety_margin=lease_safety_margin,
                operation="delete_entity_tuples",
            )
            delete_provider = _make_timeout_provider("delete_entity_tuples")
            self._authz_service.delete_entity_tuples(
                deletes=to_delete,
                actor=actor,
                correlation_id=correlation_id,
                timeout_seconds=delete_timeout,
                timeout_provider=delete_provider,
            )
        if to_write:
            write_timeout = self._compute_bounded_openfga_write_timeout(
                lease_deadline_monotonic=lease_deadline_monotonic,
                lease_safety_margin=lease_safety_margin,
                operation="register_entity_tuples",
            )
            write_provider = _make_timeout_provider("register_entity_tuples")
            self._authz_service.register_entity_tuples(
                writes=to_write,
                actor=actor,
                correlation_id=correlation_id,
                timeout_seconds=write_timeout,
                timeout_provider=write_provider,
            )
        return len(to_delete), len(to_write)

    def _claim_single_outbox_event_tx(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        target_consumer: str,
        legacy_op_type: str,
        worker_id: str,
        lease_ttl_seconds: float,
        max_attempts: int,
        target_projection_name: str | None = None,
        generation_id: int | None = None,
    ) -> dict[str, Any] | None:
        """PostgreSQL-safe single-event claim TX under ``READ COMMITTED``.

        Acquires a non-blocking transaction-scoped advisory lock on
        ``(tenant_id, memory_unit_id, target_consumer[, projection_name, generation_id])``
        in Statement 1, then evaluates ``NOT EXISTS`` peer checks and claims the row in
        Statement 2's fresh snapshot.
        """
        consumer_pred = _consumer_sql_predicate("o", target_consumer, legacy_op_type)
        peer_pred = _consumer_sql_predicate("p", target_consumer, legacy_op_type)
        is_graph = target_consumer == "GRAPH_PROJECTION"
        if is_graph:
            advisory_expr = (
                "o.tenant_id::text || ':' || o.memory_unit_id::text || ':' || %s || ':' || "
                "COALESCE(o.target_projection_name, '') || ':' || COALESCE(o.generation_id::text, 'NULL')"
            )
            peer_scope_sql = (
                "AND p.target_projection_name = o.target_projection_name "
                "AND p.generation_id IS NOT DISTINCT FROM o.generation_id"
            )
        else:
            advisory_expr = "o.tenant_id::text || ':' || o.memory_unit_id::text || ':' || %s"
            peer_scope_sql = ""

        scope_clauses: list[str] = []
        scope_params: list[Any] = []
        if target_projection_name is not None:
            scope_clauses.append("AND o.target_projection_name = %s")
            scope_params.append(target_projection_name)
        if generation_id is not None:
            scope_clauses.append("AND o.generation_id = %s")
            scope_params.append(int(generation_id))
        scope_sql = "\n                  ".join(scope_clauses)

        with self._pools.memory_connection() as conn:
            lock_row = conn.execute(
                f"""
                SELECT o.event_id,
                       pg_try_advisory_xact_lock(
                           hashtextextended(
                               {advisory_expr},
                               1067
                           )
                       ) AS acquired
                FROM orbi_memory.memory_sync_outbox o
                WHERE o.tenant_id = %s
                  AND o.event_id = %s
                  AND {consumer_pred}
                  {scope_sql}
                """,
                (target_consumer, tenant_id, event_id, *scope_params),
            ).fetchone()
            if lock_row is None or not bool(lock_row["acquired"]):
                return None

            if self._on_after_claim_advisory_lock is not None:
                self._on_after_claim_advisory_lock()

            return conn.execute(
                f"""
                UPDATE orbi_memory.memory_sync_outbox o
                SET status = 'PROCESSING',
                    attempt_count = o.attempt_count + 1,
                    lease_token = gen_random_uuid(),
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE o.tenant_id = %s
                  AND o.event_id = %s
                  AND {consumer_pred}
                  {scope_sql}
                  AND o.cancel_requested = FALSE
                  AND (o.attempt_count - o.deferral_count) < %s
                  AND (
                      o.status = 'PENDING'
                      OR (o.status = 'PROCESSING' AND (o.locked_until IS NULL OR o.locked_until <= now()))
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_sync_outbox p
                      WHERE p.tenant_id = o.tenant_id
                        AND p.memory_unit_id = o.memory_unit_id
                        AND {peer_pred}
                        {peer_scope_sql}
                        AND p.status = 'PROCESSING'
                        AND p.locked_until > now()
                        AND p.event_id <> o.event_id
                  )
                RETURNING o.event_id,
                          o.tenant_id,
                          o.memory_unit_id,
                          o.op_type,
                          o.target_projection_name,
                          o.generation_id,
                          o.source_version,
                          o.payload,
                          o.attempt_count,
                          o.lease_token,
                          o.locked_until
                """,
                (
                    worker_id,
                    float(lease_ttl_seconds),
                    tenant_id,
                    event_id,
                    *scope_params,
                    int(max_attempts),
                ),
            ).fetchone()

    def _claim_outbox_batch_tx(
        self,
        *,
        target_consumer: str,
        legacy_op_type: str,
        worker_id: str,
        batch_size: int,
        lease_ttl_seconds: float,
        max_attempts: int,
        ignore_backoff: bool,
        tenant_id: UUID | None,
        target_projection_name: str | None = None,
        generation_id: int | None = None,
    ) -> list[dict[str, Any]]:
        """PostgreSQL-safe P3/P4 batch claim TX enforcing at most 1 active lease per scoped unit.

        1. Statement 1 deduplicates candidates per ``(tenant_id, memory_unit_id[, projection, gen])``
           (P3 expired ``PROCESSING`` ahead of P4 due ``PENDING``) and acquires non-blocking
           transaction-scoped advisory locks (``pg_try_advisory_xact_lock``) on up to ``batch_size`` units.
        2. Statement 2 runs in a fresh ``READ COMMITTED`` snapshot AFTER all unit advisory locks
           are held, re-verifying ``NOT EXISTS`` active peer leases and locking rows in canonical
           ``ORDER BY o.event_id ASC FOR UPDATE SKIP LOCKED``.
        """
        consumer_pred = _consumer_sql_predicate("o", target_consumer, legacy_op_type)
        peer_pred = _consumer_sql_predicate("p", target_consumer, legacy_op_type)
        tenant_clause = "AND o.tenant_id = %s" if tenant_id is not None else ""
        is_graph = target_consumer == "GRAPH_PROJECTION"

        if is_graph:
            if not target_projection_name or not target_projection_name.strip():
                raise ValueError("target_projection_name is required for GRAPH_PROJECTION batch claim")
            if generation_id is None or int(generation_id) < 1:
                raise ValueError("generation_id >= 1 is required for GRAPH_PROJECTION batch claim")
            distinct_cols = "o.tenant_id, o.memory_unit_id, o.target_projection_name, o.generation_id"
            advisory_expr = (
                "tenant_id::text || ':' || memory_unit_id::text || ':' || %s || ':' || "
                "COALESCE(target_projection_name, '') || ':' || COALESCE(generation_id::text, 'NULL')"
            )
            peer_scope_sql = (
                "AND p.target_projection_name = o.target_projection_name "
                "AND p.generation_id IS NOT DISTINCT FROM o.generation_id"
            )
            proj_clause = "AND o.target_projection_name = %s"
            gen_clause = "AND o.generation_id = %s"
            extra_select_cols = ", o.target_projection_name, o.generation_id"
            extra_ordered_cols = ", target_projection_name, generation_id"
        else:
            distinct_cols = "o.tenant_id, o.memory_unit_id"
            advisory_expr = "tenant_id::text || ':' || memory_unit_id::text || ':' || %s"
            peer_scope_sql = ""
            proj_clause = (
                "AND o.target_projection_name = %s" if target_projection_name is not None else ""
            )
            gen_clause = "AND o.generation_id = %s" if generation_id is not None else ""
            extra_select_cols = ""
            extra_ordered_cols = ""

        with self._pools.memory_connection() as conn:
            s1_params: list[Any] = []
            if tenant_id is not None:
                s1_params.append(tenant_id)
            if target_projection_name is not None:
                s1_params.append(target_projection_name)
            if generation_id is not None:
                s1_params.append(int(generation_id))
            s1_params.extend(
                [
                    int(max_attempts),
                    bool(ignore_backoff),
                    target_consumer,
                    int(batch_size),
                ]
            )
            picked = conn.execute(
                f"""
                WITH per_unit AS (
                    SELECT DISTINCT ON ({distinct_cols})
                           o.event_id,
                           o.tenant_id,
                           o.memory_unit_id,
                           CASE WHEN o.status = 'PROCESSING' THEN 0 ELSE 1 END AS prio,
                           o.event_seq
                           {extra_select_cols}
                    FROM orbi_memory.memory_sync_outbox o
                    WHERE {consumer_pred}
                      {tenant_clause}
                      {proj_clause}
                      {gen_clause}
                      AND o.cancel_requested = FALSE
                      AND (o.attempt_count - o.deferral_count) < %s
                      AND (
                          (o.status = 'PROCESSING' AND (o.locked_until IS NULL OR o.locked_until <= now()))
                          OR (o.status = 'PENDING' AND (%s::boolean OR o.next_attempt_at <= now()))
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM orbi_memory.memory_sync_outbox p
                          WHERE p.tenant_id = o.tenant_id
                            AND p.memory_unit_id = o.memory_unit_id
                            AND {peer_pred}
                            {peer_scope_sql}
                            AND p.status = 'PROCESSING'
                            AND p.locked_until > now()
                            AND p.event_id <> o.event_id
                      )
                    ORDER BY {distinct_cols},
                             CASE WHEN o.status = 'PROCESSING' THEN 0 ELSE 1 END,
                             o.event_seq ASC
                ),
                ordered AS MATERIALIZED (
                    SELECT event_id, tenant_id, memory_unit_id, prio, event_seq{extra_ordered_cols}
                    FROM per_unit
                    ORDER BY prio ASC, event_seq ASC
                )
                SELECT event_id
                FROM ordered
                WHERE pg_try_advisory_xact_lock(
                    hashtextextended(
                        {advisory_expr},
                        1067
                    )
                )
                LIMIT %s
                """,
                tuple(s1_params),
            ).fetchall()
            if not picked:
                return []

            ordered_ids = [r["event_id"] for r in picked]
            rank_by_id = {eid: idx for idx, eid in enumerate(ordered_ids)}

            if self._on_after_claim_advisory_lock is not None:
                self._on_after_claim_advisory_lock()

            # Statement 2: fresh READ COMMITTED snapshot with all unit advisory locks held!
            s2_params: list[Any] = [ordered_ids]
            if target_projection_name is not None:
                s2_params.append(target_projection_name)
            if generation_id is not None:
                s2_params.append(int(generation_id))
            s2_params.extend(
                [
                    int(max_attempts),
                    bool(ignore_backoff),
                    worker_id,
                    float(lease_ttl_seconds),
                ]
            )
            claimed = conn.execute(
                f"""
                WITH due AS (
                    SELECT o.event_id
                    FROM orbi_memory.memory_sync_outbox o
                    WHERE o.event_id = ANY(%s)
                      AND {consumer_pred}
                      {proj_clause}
                      {gen_clause}
                      AND o.cancel_requested = FALSE
                      AND (o.attempt_count - o.deferral_count) < %s
                      AND (
                          (o.status = 'PROCESSING' AND (o.locked_until IS NULL OR o.locked_until <= now()))
                          OR (o.status = 'PENDING' AND (%s::boolean OR o.next_attempt_at <= now()))
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM orbi_memory.memory_sync_outbox p
                          WHERE p.tenant_id = o.tenant_id
                            AND p.memory_unit_id = o.memory_unit_id
                            AND {peer_pred}
                            {peer_scope_sql}
                            AND p.status = 'PROCESSING'
                            AND p.locked_until > now()
                            AND p.event_id <> o.event_id
                      )
                    ORDER BY o.event_id ASC
                    FOR UPDATE OF o SKIP LOCKED
                )
                UPDATE orbi_memory.memory_sync_outbox o
                SET status = 'PROCESSING',
                    attempt_count = o.attempt_count + 1,
                    lease_token = gen_random_uuid(),
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id,
                          o.tenant_id,
                          o.memory_unit_id,
                          o.op_type,
                          o.target_projection_name,
                          o.generation_id,
                          o.source_version,
                          o.payload,
                          o.attempt_count,
                          o.lease_token,
                          o.locked_until
                """,
                tuple(s2_params),
            ).fetchall()

        claimed.sort(key=lambda r: rank_by_id.get(r["event_id"], 0))
        return claimed

    def sync_acl_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        worker_id: str = "inline:memory_acl_sync",
        actor: str = "system:memory_acl_sync",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
    ) -> bool:
        """Claim and execute a single ``memory_sync_outbox`` ACL convergence event."""
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()

        # Phase 1 — Short single-unit advisory-fenced Claim TX (committed before OpenFGA I/O).
        claimed_monotonic = self._monotonic_clock()
        claimed = self._claim_single_outbox_event_tx(
            tenant_id=tenant_id,
            event_id=event_id,
            target_consumer="ACL",
            legacy_op_type="ACL_UPDATE",
            worker_id=worker_id,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
        )
        if claimed is None:
            return False

        outcome = self._execute_claimed_acl_event(
            claimed=claimed,
            worker_id=worker_id,
            actor=actor,
            lease_ttl_seconds=float(lease_ttl_seconds),
            claimed_monotonic=claimed_monotonic,
            max_attempts=max_attempts,
            correlation_id=corr_id,
            reraise_on_failure=True,
        )
        return outcome in ("processed", "cancelled")

    def reconcile_pending_acl_sync(
        self,
        *,
        worker_id: str = "mod10-acl-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> dict[str, int]:
        """Run P1->P2 Two-TX sweeps, then claim P3/P4 ACL outbox events via SKIP LOCKED."""
        corr_id = correlation_id or uuid4()
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        swept_cancelled, swept_dead_lettered = self._sweep_cancelled_and_exhausted_outbox_rows(
            target_consumer="ACL",
            legacy_op_type="ACL_UPDATE",
            max_attempts=max_attempts,
            batch_size=batch_size,
            actor=f"system:{worker_id}",
            correlation_id=corr_id,
            tenant_id=tenant_id,
        )

        # Phase 1 — Atomically claim P3 (expired PROCESSING) & P4 (due PENDING) batch
        # (at most 1 active lease per (tenant_id, memory_unit_id, ACL) under READ COMMITTED).
        claimed_monotonic = self._monotonic_clock()
        rows = self._claim_outbox_batch_tx(
            target_consumer="ACL",
            legacy_op_type="ACL_UPDATE",
            worker_id=worker_id,
            batch_size=batch_size,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
            ignore_backoff=ignore_backoff,
            tenant_id=tenant_id,
        )

        processed = 0
        cancelled = 0
        failed = 0
        dead_lettered = swept_dead_lettered
        for claimed in rows:
            outcome = self._execute_claimed_acl_event(
                claimed=claimed,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                lease_ttl_seconds=float(lease_ttl_seconds),
                claimed_monotonic=claimed_monotonic,
                max_attempts=max_attempts,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )
            if outcome == "processed":
                processed += 1
            elif outcome == "cancelled":
                cancelled += 1
            elif outcome == "dead_lettered":
                failed += 1
                dead_lettered += 1
            elif outcome == "failed":
                failed += 1

        return {
            "claimed": len(rows),
            "processed": processed,
            "cancelled": cancelled,
            "failed": failed,
            "dead_lettered": dead_lettered,
            "swept_cancelled": swept_cancelled,
            "swept_dead_lettered": swept_dead_lettered,
        }

    def _execute_claimed_acl_event(
        self,
        *,
        claimed: Mapping[str, Any],
        worker_id: str,
        actor: str,
        lease_ttl_seconds: float,
        claimed_monotonic: float,
        max_attempts: int,
        correlation_id: UUID,
        reraise_on_failure: bool,
    ) -> str:
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        lease_token: UUID | None = claimed.get("lease_token")
        payload = dict(claimed["payload"] or {})
        custom_readers = tuple(str(uid) for uid in (payload.get("custom_reader_user_ids") or ()))

        local_lease_deadline = claimed_monotonic + float(lease_ttl_seconds)
        safety_margin = min(2.0, float(lease_ttl_seconds) * 0.2)

        # Phase 2a — Short unlocked pre-write check (released before any OpenFGA HTTP I/O).
        with self._pools.memory_connection() as conn:
            pre_outbox = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            ).fetchone()
            pre_unit = conn.execute(
                """
                SELECT tenant_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()

        if (
            pre_outbox is None
            or pre_outbox["status"] != "PROCESSING"
            or pre_outbox["lease_token"] != lease_token
            or pre_outbox["claimed_by_worker_id"] != worker_id
        ):
            return "stale_lease"

        if (
            bool(pre_outbox["cancel_requested"])
            or pre_unit is None
            or pre_unit["deletion_state"] != DeletionState.ACTIVE.value
        ):
            # Never grant tuples for a cancelled/non-ACTIVE unit; revoke any obsolete tuples
            # outside DB locks, then transition the outbox row to CANCELLED in canonical lock order.
            comp_err = self._compensate_revoke_memory_openfga(
                memory_unit_id=memory_unit_id,
                actor=actor,
                correlation_id=correlation_id,
            )
            return self._finalize_acl_cancelled_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                compensation_error=comp_err,
            )

        # Phase 2b — External OpenFGA convergence strictly OUTSIDE any DB lock.
        try:
            deleted_count, written_count = self._converge_memory_acl_to_latest_state(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                custom_reader_user_ids=custom_readers,
                actor=actor,
                correlation_id=correlation_id,
                lease_deadline_monotonic=local_lease_deadline,
                lease_safety_margin=safety_margin,
            )
        except Exception as exc:
            err_text = f"{type(exc).__name__}: {exc}"[:400]
            outcome, final_attempt, needs_compensation = self._finalize_acl_failure_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                actor=actor,
                max_attempts=max_attempts,
                err_text=err_text,
                correlation_id=correlation_id,
            )
            if outcome == "stale_lease":
                if needs_compensation:
                    # Even if our lease was superseded/cancelled after a client-side timeout/error
                    # whose server-side OpenFGA write may have succeeded, perform best-effort
                    # compensating revocation and mark REPAIR_PENDING if compensation fails!
                    comp_err = self._compensate_revoke_memory_openfga(
                        memory_unit_id=memory_unit_id,
                        actor=actor,
                        correlation_id=correlation_id,
                    )
                    if comp_err is not None:
                        self._mark_unit_hygiene_repair_pending(
                            tenant_id=tenant_id,
                            memory_unit_id=memory_unit_id,
                            error_text=comp_err,
                        )
                return "stale_lease"
            if needs_compensation:
                comp_err = self._compensate_revoke_memory_openfga(
                    memory_unit_id=memory_unit_id,
                    actor=actor,
                    correlation_id=correlation_id,
                )
                return self._finalize_acl_cancelled_tx(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    event_id=event_id,
                    lease_token=lease_token,
                    worker_id=worker_id,
                    compensation_error=comp_err,
                )

            exhausted = outcome == "dead_lettered"
            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.acl.sync_failed",
                f"Failed OpenFGA ACL sync for memory_unit ({'DEAD_LETTERED' if exhausted else 'PENDING'})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "event_id": str(event_id),
                    "memory_unit_id": str(memory_unit_id),
                    "worker_id": worker_id,
                    "attempt_count": final_attempt,
                    "status": "DEAD_LETTERED" if exhausted else "PENDING",
                    "error_type": type(exc).__name__,
                },
            )
            if reraise_on_failure:
                if isinstance(exc, OpenFGAError):
                    raise MemoryAuthorizationUnavailableError(
                        f"OpenFGA ACL sync failed after PostgreSQL commit (queued in outbox {event_id}): {exc}"
                    ) from exc
                raise MemoryAuthorizationUnavailableError(
                    f"ACL sync failed after PostgreSQL commit (queued in outbox {event_id}): {exc}"
                ) from exc
            return outcome

        # Phase 3 — Post-write validation in strict canonical lock order:
        # Level 2 memory_units FOR UPDATE FIRST -> Level 7 memory_sync_outbox FOR UPDATE SECOND.
        needs_post_write_compensation = False
        stale_needs_compensation = False
        acl_consumer_pred = _consumer_sql_predicate("o", "ACL", "ACL_UPDATE")
        with self._pools.memory_connection() as conn:
            live_unit = conn.execute(
                """
                SELECT tenant_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            locked_outbox = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()

            if (
                locked_outbox is None
                or locked_outbox["status"] != "PROCESSING"
                or locked_outbox["lease_token"] != lease_token
                or locked_outbox["claimed_by_worker_id"] != worker_id
            ):
                # Stale worker: ZERO outbox or sync_state mutations!
                if live_unit is None or live_unit["deletion_state"] != DeletionState.ACTIVE.value:
                    stale_needs_compensation = True
            elif (
                live_unit is None
                or live_unit["deletion_state"] != DeletionState.ACTIVE.value
                or bool(locked_outbox["cancel_requested"])
            ):
                needs_post_write_compensation = True
            else:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                remaining = conn.execute(
                    f"""
                    SELECT count(*) AS cnt
                    FROM orbi_memory.memory_sync_outbox o
                    WHERE o.tenant_id = %s
                      AND o.memory_unit_id = %s
                      AND {acl_consumer_pred}
                      AND o.status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, memory_unit_id),
                ).fetchone()
                if remaining is not None and int(remaining["cnt"]) == 0:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET sync_state = 'SYNCED',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                        """,
                        (tenant_id, memory_unit_id),
                    )

        if stale_needs_compensation:
            comp_err = self._compensate_revoke_memory_openfga(
                memory_unit_id=memory_unit_id,
                actor=actor,
                correlation_id=correlation_id,
            )
            if comp_err is not None:
                self._mark_unit_hygiene_repair_pending(
                    tenant_id=tenant_id,
                    memory_unit_id=memory_unit_id,
                    error_text=comp_err,
                )
            return "stale_lease"

        if (
            locked_outbox is None
            or locked_outbox["status"] != "PROCESSING"
            or locked_outbox["lease_token"] != lease_token
            or locked_outbox["claimed_by_worker_id"] != worker_id
        ):
            return "stale_lease"

        if needs_post_write_compensation:
            # DB locks already released; run compensating OpenFGA revocation then mark CANCELLED.
            comp_err = self._compensate_revoke_memory_openfga(
                memory_unit_id=memory_unit_id,
                actor=actor,
                correlation_id=correlation_id,
            )
            return self._finalize_acl_cancelled_tx(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                event_id=event_id,
                lease_token=lease_token,
                worker_id=worker_id,
                compensation_error=comp_err,
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.acl.synced",
            "Converged OpenFGA tuples from authoritative PostgreSQL memory state",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "event_id": str(event_id),
                "memory_unit_id": str(memory_unit_id),
                "worker_id": worker_id,
                "tuples_deleted": deleted_count,
                "tuples_written": written_count,
            },
        )
        return "processed"

    def _finalize_acl_cancelled_tx(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        event_id: UUID,
        lease_token: UUID | None,
        worker_id: str,
        compensation_error: str | None,
    ) -> str:
        """Canonical-order TX (`memory_units -> memory_sync_outbox`) transitioning an ACL row to CANCELLED."""
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            locked_outbox = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                locked_outbox is None
                or locked_outbox["status"] != "PROCESSING"
                or locked_outbox["lease_token"] != lease_token
                or locked_outbox["claimed_by_worker_id"] != worker_id
            ):
                if compensation_error is not None:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET openfga_hygiene_state = 'REPAIR_PENDING',
                            openfga_hygiene_last_error = %s,
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state != 'ACTIVE'
                        """,
                        (compensation_error[:400], tenant_id, memory_unit_id),
                    )
                return "stale_lease"

            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'CANCELLED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    processed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )
            if compensation_error is not None:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET openfga_hygiene_state = 'REPAIR_PENDING',
                        openfga_hygiene_last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND deletion_state != 'ACTIVE'
                    """,
                    (compensation_error[:400], tenant_id, memory_unit_id),
                )
        return "cancelled"

    def _finalize_acl_failure_tx(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        event_id: UUID,
        lease_token: UUID | None,
        worker_id: str,
        actor: str,
        max_attempts: int,
        err_text: str,
        correlation_id: UUID,
    ) -> tuple[str, int, bool]:
        """Canonical-order ACL failure TX (`memory_units -> memory_sync_outbox`) fenced by lease_token."""
        with self._pools.memory_connection() as conn:
            live_unit = conn.execute(
                """
                SELECT tenant_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            locked_outbox = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested, attempt_count
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                locked_outbox is None
                or locked_outbox["status"] != "PROCESSING"
                or locked_outbox["lease_token"] != lease_token
                or locked_outbox["claimed_by_worker_id"] != worker_id
            ):
                stale_non_active = (
                    live_unit is None
                    or live_unit["deletion_state"] != DeletionState.ACTIVE.value
                )
                return "stale_lease", 0, stale_non_active

            current_attempt = int(locked_outbox["attempt_count"])
            # P1 precedence: cancellation / non-ACTIVE overrides error & exhaustion.
            if (
                bool(locked_outbox["cancel_requested"])
                or live_unit is None
                or live_unit["deletion_state"] != DeletionState.ACTIVE.value
            ):
                return "cancelled", current_attempt, True

            exhausted = current_attempt >= int(max_attempts)
            new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
            backoff_seconds = min(60.0, float(2 ** min(current_attempt, 6)))
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = %s,
                    next_attempt_at = now() + (%s::double precision * interval '1 second'),
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (new_outbox_status, backoff_seconds, err_text, tenant_id, event_id),
            )
            if exhausted:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET sync_state = 'FAILED_DLQ',
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND deletion_state = 'ACTIVE'
                    """,
                    (tenant_id, memory_unit_id),
                )
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.acl.dead_lettered",
                    actor=actor,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "event_id": str(event_id),
                        "memory_unit_id": str(memory_unit_id),
                        "attempt_count": current_attempt,
                        "error": err_text,
                    },
                    conn=conn,
                )
            return ("dead_lettered" if exhausted else "failed"), current_attempt, False

    def get_memory_embedding(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        identity: EmbeddingSpaceIdentity,
    ) -> MemoryEmbeddingRecord | None:
        """Fetch persisted embedding metadata for one exact ``(provider, model, config_hash)`` space."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_EMBEDDING_COLUMNS}
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND embedding_provider = %s
                  AND embedding_model = %s
                  AND embedding_config_hash = %s
                """,
                (
                    tenant_id,
                    memory_unit_id,
                    identity.provider,
                    identity.model,
                    identity.config_hash,
                ),
            ).fetchone()
            return _row_to_embedding_record(row) if row is not None else None

    def list_memory_embeddings(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
    ) -> list[MemoryEmbeddingRecord]:
        """List all persisted embedding rows for ``memory_unit_id`` within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_EMBEDDING_COLUMNS}
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = %s
                ORDER BY created_at ASC, embedding_id ASC
                """,
                (tenant_id, memory_unit_id),
            ).fetchall()
            return [_row_to_embedding_record(r) for r in rows]

    def sync_embedding_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        embedding_adapter: EmbeddingPort | None = None,
        worker_id: str = "inline:memory_embedding_sync",
        actor: str = "system:memory_embedding_sync",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
        reraise_on_failure: bool = False,
    ) -> str:
        """Claim and execute a single embedding outbox event.

        Returns one of ``'indexed'``, ``'cancelled'``, ``'skipped'``, ``'stale_lease'``,
        ``'failed'``, ``'dead_lettered'``, or ``'not_claimed'``.
        Provider network calls run strictly outside PostgreSQL transactions.
        """
        adapter = embedding_adapter or self._embedding_adapter
        if adapter is None:
            return "not_claimed"
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()
        claimed = self._claim_single_outbox_event_tx(
            tenant_id=tenant_id,
            event_id=event_id,
            target_consumer="EMBEDDING",
            legacy_op_type="UPSERT",
            worker_id=worker_id,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
        )
        if claimed is None:
            return "not_claimed"

        return self._execute_claimed_embedding_event(
            claimed=claimed,
            adapter=adapter,
            worker_id=worker_id,
            actor=actor,
            max_attempts=max_attempts,
            correlation_id=corr_id,
            reraise_on_failure=reraise_on_failure,
        )

    def reconcile_pending_embeddings(
        self,
        *,
        embedding_adapter: EmbeddingPort | None = None,
        worker_id: str = "mod10-embedding-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        include_dead_lettered: bool = False,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> EmbeddingReconcileSummary:
        """Run P1->P2 Two-TX sweeps, then claim P3/P4 embedding outbox rows via SKIP LOCKED."""
        adapter = embedding_adapter or self._embedding_adapter
        if adapter is None:
            raise ValueError("An EmbeddingPort adapter must be configured or supplied")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()

        consumer_pred = _consumer_sql_predicate("o", "EMBEDDING", "UPSERT")
        tenant_filter = "AND o.tenant_id = %s" if tenant_id is not None else ""

        if include_dead_lettered:
            with self._pools.memory_connection() as conn:
                dlq_params: list[Any] = []
                if tenant_id is not None:
                    dlq_params.append(tenant_id)
                conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET status = 'PENDING',
                        attempt_count = 0,
                        deferral_count = 0,
                        next_attempt_at = now(),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        updated_at = now()
                    WHERE {consumer_pred}
                      AND o.status = 'DEAD_LETTERED'
                      {tenant_filter}
                    """,
                    tuple(dlq_params),
                )

        swept_cancelled, swept_dead_lettered = self._sweep_cancelled_and_exhausted_outbox_rows(
            target_consumer="EMBEDDING",
            legacy_op_type="UPSERT",
            max_attempts=max_attempts,
            batch_size=batch_size,
            actor=f"system:{worker_id}",
            correlation_id=corr_id,
            tenant_id=tenant_id,
        )

        # Phase 1 — Atomically claim P3 (expired PROCESSING) & P4 (due PENDING) batch
        # (at most 1 active lease per (tenant_id, memory_unit_id, EMBEDDING) under READ COMMITTED).
        rows = self._claim_outbox_batch_tx(
            target_consumer="EMBEDDING",
            legacy_op_type="UPSERT",
            worker_id=worker_id,
            batch_size=batch_size,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
            ignore_backoff=ignore_backoff,
            tenant_id=tenant_id,
        )

        indexed = 0
        skipped = 0
        cancelled = 0
        failed = 0
        dead_lettered = swept_dead_lettered
        for claimed in rows:
            outcome = self._execute_claimed_embedding_event(
                claimed=claimed,
                adapter=adapter,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                max_attempts=max_attempts,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )
            if outcome == "indexed":
                indexed += 1
            elif outcome == "cancelled":
                cancelled += 1
                skipped += 1
            elif outcome in ("skipped", "stale_lease"):
                skipped += 1
            elif outcome == "dead_lettered":
                failed += 1
                dead_lettered += 1
            else:
                failed += 1

        return EmbeddingReconcileSummary(
            claimed=len(rows),
            indexed=indexed,
            skipped_stale_or_deleted=skipped,
            failed=failed,
            dead_lettered=dead_lettered,
            cancelled=cancelled,
            swept_cancelled=swept_cancelled,
            swept_dead_lettered=swept_dead_lettered,
        )

    def _execute_claimed_embedding_event(
        self,
        *,
        claimed: Mapping[str, Any],
        adapter: EmbeddingPort,
        worker_id: str,
        actor: str,
        max_attempts: int,
        correlation_id: UUID,
        reraise_on_failure: bool,
    ) -> str:
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        lease_token: UUID | None = claimed.get("lease_token")
        payload = dict(claimed["payload"] or {})
        expected_payload_hash = (
            str(payload["content_hash"]) if payload.get("content_hash") is not None else None
        )
        identity = adapter.identity

        # Phase 2a — Unlocked pre-I/O lease/status/token/cancellation & unit check OUTSIDE write locks.
        with self._pools.memory_connection() as conn:
            pre_outbox = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            ).fetchone()
        if (
            pre_outbox is None
            or pre_outbox["status"] != "PROCESSING"
            or pre_outbox["lease_token"] != lease_token
            or pre_outbox["claimed_by_worker_id"] != worker_id
        ):
            return "stale_lease"

        unit_snapshot = self.get_memory_unit(memory_unit_id)
        if (
            bool(pre_outbox["cancel_requested"])
            or unit_snapshot is None
            or unit_snapshot.tenant_id != tenant_id
            or unit_snapshot.deletion_state != DeletionState.ACTIVE
            or unit_snapshot.content is None
        ):
            # Canonical Phase 3 cancel TX: memory_units FOR UPDATE FIRST -> outbox FOR UPDATE SECOND.
            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, memory_unit_id),
                ).fetchone()
                outbox_lock = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    outbox_lock is None
                    or outbox_lock["status"] != "PROCESSING"
                    or outbox_lock["lease_token"] != lease_token
                    or outbox_lock["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"
                conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, memory_unit_id),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
            return "cancelled"

        if expected_payload_hash is not None and unit_snapshot.content_hash != expected_payload_hash:
            # Stale outbox event referencing an older content_hash — cancel in canonical lock order.
            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, memory_unit_id),
                ).fetchone()
                outbox_lock = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    outbox_lock is None
                    or outbox_lock["status"] != "PROCESSING"
                    or outbox_lock["lease_token"] != lease_token
                    or outbox_lock["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
            return "cancelled"

        snapshot_hash = unit_snapshot.content_hash
        doc_text = build_memory_embedding_text(
            summary=unit_snapshot.summary,
            content=unit_snapshot.content,
        )

        # Phase 2b — Provider network call strictly OUTSIDE any PostgreSQL transaction.
        try:
            vectors = adapter.embed_documents([doc_text])
            if len(vectors) != 1:
                raise EmbeddingError(
                    f"Embedding adapter returned {len(vectors)} vectors for 1 document"
                )
            vector_literal = format_pgvector_literal(
                vectors[0],
                expected_dim=identity.dimensions,
            )
        except Exception as exc:
            err_text = f"{type(exc).__name__}: {str(exc)[:240]}"
            with self._pools.memory_connection() as conn:
                # Canonical Phase 3 failure TX: memory_units FIRST, memory_sync_outbox SECOND.
                live_unit = conn.execute(
                    """
                    SELECT tenant_id, deletion_state, content_hash, content
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, memory_unit_id),
                ).fetchone()
                outbox_lock = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id, cancel_requested, attempt_count
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    outbox_lock is None
                    or outbox_lock["status"] != "PROCESSING"
                    or outbox_lock["lease_token"] != lease_token
                    or outbox_lock["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"

                # P1 precedence: cancellation or deletion overrides error & exhaustion.
                if (
                    bool(outbox_lock["cancel_requested"])
                    or live_unit is None
                    or live_unit["deletion_state"] != DeletionState.ACTIVE.value
                    or live_unit["content"] is None
                ):
                    conn.execute(
                        """
                        DELETE FROM orbi_memory.memory_embeddings
                        WHERE tenant_id = %s AND memory_unit_id = %s
                        """,
                        (tenant_id, memory_unit_id),
                    )
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = now(),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "cancelled"

                current_attempt = int(outbox_lock["attempt_count"])
                exhausted = current_attempt >= int(max_attempts)
                new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
                backoff_seconds = min(60.0, float(2 ** min(current_attempt, 6)))
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = %s,
                        next_attempt_at = now() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (new_outbox_status, backoff_seconds, err_text, tenant_id, event_id),
                )
                if exhausted and live_unit["content_hash"] == snapshot_hash:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET embedding_sync_state = 'FAILED_DLQ',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                          AND content_hash = %s
                        """,
                        (tenant_id, memory_unit_id, snapshot_hash),
                    )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.embedding.dead_lettered",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "event_id": str(event_id),
                            "memory_unit_id": str(memory_unit_id),
                            "embedding_provider": identity.provider,
                            "embedding_model": identity.model,
                            "attempt_count": current_attempt,
                            "error_type": type(exc).__name__,
                        },
                        conn=conn,
                    )

            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.embedding.sync_failed",
                f"Failed memory embedding sync ({new_outbox_status})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "event_id": str(event_id),
                    "memory_unit_id": str(memory_unit_id),
                    "worker_id": worker_id,
                    "embedding_provider": identity.provider,
                    "embedding_model": identity.model,
                    "attempt_count": current_attempt,
                    "status": new_outbox_status,
                    "error_type": type(exc).__name__,
                },
            )
            if reraise_on_failure:
                raise
            return "dead_lettered" if exhausted else "failed"

        # Phase 3 — Canonical-Order Commit TX:
        # Level 2 memory_units FOR UPDATE FIRST -> Level 7 memory_sync_outbox FOR UPDATE SECOND.
        with self._pools.memory_connection() as conn:
            live_unit = conn.execute(
                """
                SELECT tenant_id, content_hash, deletion_state, content
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            outbox_lock = conn.execute(
                """
                SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                outbox_lock is None
                or outbox_lock["status"] != "PROCESSING"
                or outbox_lock["lease_token"] != lease_token
                or outbox_lock["claimed_by_worker_id"] != worker_id
            ):
                # Stale worker whose lease was superseded — abort with zero mutations.
                return "stale_lease"

            if (
                bool(outbox_lock["cancel_requested"])
                or live_unit is None
                or live_unit["deletion_state"] != DeletionState.ACTIVE.value
                or live_unit["content"] is None
            ):
                conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, memory_unit_id),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "cancelled"

            if live_unit["content_hash"] != snapshot_hash:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "cancelled"

            persisted = conn.execute(
                """
                INSERT INTO orbi_memory.memory_embeddings (
                    embedding_id,
                    tenant_id,
                    memory_unit_id,
                    embedding_provider,
                    embedding_model,
                    embedding_config_hash,
                    embedding_dim,
                    content_hash,
                    embedding
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector)
                ON CONFLICT (
                    tenant_id,
                    memory_unit_id,
                    embedding_provider,
                    embedding_model,
                    embedding_config_hash
                ) DO UPDATE
                    SET content_hash = EXCLUDED.content_hash,
                        embedding_dim = EXCLUDED.embedding_dim,
                        embedding = EXCLUDED.embedding,
                        updated_at = now()
                RETURNING embedding_id
                """,
                (
                    uuid4(),
                    tenant_id,
                    memory_unit_id,
                    identity.provider,
                    identity.model,
                    identity.config_hash,
                    identity.dimensions,
                    snapshot_hash,
                    vector_literal,
                ),
            ).fetchone()
            if persisted is None:
                raise EmbeddingError("Failed to persist memory_embeddings row")

            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET embedding_sync_state = 'INDEXED',
                    updated_at = now()
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND deletion_state = 'ACTIVE'
                  AND content_hash = %s
                """,
                (tenant_id, memory_unit_id, snapshot_hash),
            )
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error = NULL,
                    processed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.embedding.indexed",
            "Indexed validated 1024-d memory embedding in orbi_memory",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "event_id": str(event_id),
                "memory_unit_id": str(memory_unit_id),
                "worker_id": worker_id,
                "embedding_provider": identity.provider,
                "embedding_model": identity.model,
                "embedding_config_hash": identity.config_hash[:12],
            },
        )
        return "indexed"

    def get_memory_unit(self, memory_unit_id: UUID) -> MemoryUnit | None:
        """Fetch raw ``MemoryUnit`` row from PostgreSQL (internal/admin inspection only)."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"SELECT {_MEMORY_UNIT_COLUMNS} FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
                (memory_unit_id,),
            ).fetchone()
            return _row_to_memory_unit(row) if row is not None else None

    def get_authorized_memory_units(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_ids: Sequence[UUID],
        active_belief_only: bool = True,
    ) -> tuple[list[MemoryUnit], bool, str]:
        """Fetch only active, OpenFGA-authorized ``MemoryUnit`` records for ``auth_ctx``."""
        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=candidate_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed or not gate.authorized_ids:
            return [], gate.failed_closed, gate.reason

        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_MEMORY_UNIT_COLUMNS}
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND deletion_state = 'ACTIVE'
                """,
                (auth_ctx.tenant_id, list(gate.authorized_ids)),
            ).fetchall()
        by_id = {r["memory_unit_id"]: _row_to_memory_unit(r) for r in rows}
        ordered = [by_id[mid] for mid in gate.authorized_ids if mid in by_id]
        return ordered, False, gate.reason

    def search_authorized_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids: Sequence[str] = (),
        visibility_scope: VisibilityScope | None = None,
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        as_of: datetime | None = None,
        valid_from: datetime | None = None,
        valid_to: datetime | None = None,
        limit: int = 10,
    ) -> MemorySearchResult:
        """M6.2 authorized PostgreSQL memory lookup (non-hybrid; strictly gated by BranchAuthzFilter).

        Never queries ``memory_resolution_candidates`` (quarantined proposals have zero visibility).
        """
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
        for dt_name, dt_val in (("as_of", as_of), ("valid_from", valid_from), ("valid_to", valid_to)):
            if dt_val is not None and (dt_val.tzinfo is None or dt_val.utcoffset() is None):
                raise ValueError(f"{dt_name} must be timezone-aware")

        constraint = TemporalConstraint(
            mode=temporal_mode,
            target_ts=as_of,
            range_start=valid_from,
            range_end=valid_to,
        )
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            constraint,
            table_alias="u",
        )
        clauses: list[str] = [
            "u.tenant_id = %s",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        params: list[Any] = [auth_ctx.tenant_id, auth_ctx.actor_principal, *bt_params]

        if visibility_scope is not None:
            clauses.append("u.visibility_scope = %s")
            params.append(visibility_scope.value)

        normalized_subjects = [
            s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip()
        ]
        if normalized_subjects:
            clauses.append("u.subject_entity_ids && %s::text[]")
            params.append(normalized_subjects)

        raw_query = (query or "").strip()
        tokens = [tok for tok in raw_query.split() if tok]
        if tokens:
            token_clauses: list[str] = []
            for tok in tokens[:8]:
                escaped = tok.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                like_pat = f"%{escaped}%"
                token_clauses.append(
                    "(COALESCE(u.content, '') ILIKE %s ESCAPE '\\' OR COALESCE(u.summary, '') ILIKE %s ESCAPE '\\')"
                )
                params.extend([like_pat, like_pat])
            clauses.append("(" + " AND ".join(token_clauses) + ")")

        # Over-fetch moderately so post-OpenFGA filtering can still fill `limit`.
        fetch_cap = min(max(limit * 4, 40), 400)
        sql = f"""
            SELECT u.memory_unit_id
            FROM orbi_memory.memory_units u
            WHERE {" AND ".join(clauses)}
            ORDER BY u.updated_at DESC, u.created_at DESC, u.memory_unit_id ASC
            LIMIT %s
        """
        params.append(fetch_cap)

        with self._pools.memory_connection() as conn:
            cand_rows = conn.execute(sql, tuple(params)).fetchall()

        candidate_ids = [r["memory_unit_id"] for r in cand_rows]
        if not candidate_ids:
            return MemorySearchResult(
                items=(),
                temporal_mode=temporal_mode,
                failed_closed=False,
                reason="OK",
            )

        units, failed_closed, reason = self.get_authorized_memory_units(
            auth_ctx=auth_ctx,
            candidate_ids=candidate_ids,
            active_belief_only=active_belief_only,
        )
        if failed_closed:
            return MemorySearchResult(
                items=(),
                temporal_mode=temporal_mode,
                failed_closed=True,
                reason=reason,
            )
        return MemorySearchResult(
            items=tuple(units[:limit]),
            temporal_mode=temporal_mode,
            failed_closed=False,
            reason="OK",
        )

    def get_deletion_request(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
    ) -> DeletionRequestRecord | None:
        """Fetch a persisted ``DeletionRequestRecord`` within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            return _row_to_deletion_request(row) if row is not None else None

    def _resolve_verified_deletion_lineage(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        requested_target_ids: Sequence[UUID],
        lock_rows: bool = False,
        max_hops: int = 64,
    ) -> tuple[tuple[UUID, ...], tuple[UUID, ...], dict[UUID, Mapping[str, Any]]]:
        """Walk verified backward ``superseded_by`` predecessors within strict tenant/owner bounds.

        Returns ``(all_target_ids, predecessor_ids, rows_by_id)`` where:
        - ``all_target_ids`` begins with ``requested_target_ids`` followed by every verified
          same-tenant, same-owner, same-creator backward predecessor whose ``deletion_state``
          is not already ``COMPLETED``.
        - Already-``COMPLETED`` same-owner predecessors are still traversed through (in case an
          older ancestor was never scrubbed) without re-targeting or mutating the completed row.
        - Never crosses tenant, ``owner_principal``, or ``created_by_user_id`` boundaries and
          never follows unrelated memories.
        """
        requested = tuple(dict.fromkeys(requested_target_ids))
        lock_sql = "FOR UPDATE" if lock_rows else ""
        seed_rows = conn.execute(
            f"""
            SELECT memory_unit_id,
                   tenant_id,
                   owner_principal,
                   created_by_user_id,
                   content,
                   content_hash,
                   superseded_by,
                   deletion_state,
                   deletion_request_id
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = ANY(%s)
            ORDER BY memory_unit_id ASC
            {lock_sql}
            """,
            (list(requested),),
        ).fetchall()
        if len(seed_rows) != len(requested):
            found = {r["memory_unit_id"] for r in seed_rows}
            missing = [str(m) for m in requested if m not in found]
            raise MemoryNotFoundError(f"Unknown memory_unit_id(s): {', '.join(missing)}")

        rows_by_id: dict[UUID, Mapping[str, Any]] = {}
        for row in seed_rows:
            if row["tenant_id"] != tenant_id:
                raise MemoryTenantMismatchError("Cannot delete a MemoryUnit from another tenant")
            rows_by_id[row["memory_unit_id"]] = row

        visited: set[UUID] = set(requested)
        frontier: list[UUID] = list(requested)
        discovered_predecessors: list[UUID] = []

        hops = 0
        while frontier and hops < max_hops:
            hops += 1
            pred_rows = conn.execute(
                f"""
                SELECT memory_unit_id,
                       tenant_id,
                       owner_principal,
                       created_by_user_id,
                       content,
                       content_hash,
                       superseded_by,
                       deletion_state,
                       deletion_request_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND superseded_by = ANY(%s)
                ORDER BY memory_unit_id ASC
                {lock_sql}
                """,
                (tenant_id, frontier),
            ).fetchall()
            next_frontier: list[UUID] = []
            for pred in pred_rows:
                pred_id: UUID = pred["memory_unit_id"]
                child_id: UUID | None = pred["superseded_by"]
                if pred_id in visited or child_id is None:
                    continue
                child = rows_by_id.get(child_id)
                if child is None:
                    continue
                # Strict verified lineage ownership & tenant boundary check.
                if (
                    pred["tenant_id"] != tenant_id
                    or pred["tenant_id"] != child["tenant_id"]
                    or pred["owner_principal"] != child["owner_principal"]
                    or pred["created_by_user_id"] != child["created_by_user_id"]
                ):
                    continue
                visited.add(pred_id)
                rows_by_id[pred_id] = pred
                next_frontier.append(pred_id)
                if pred["deletion_state"] != DeletionState.COMPLETED.value:
                    discovered_predecessors.append(pred_id)
            frontier = next_frontier

        all_target_ids = (*requested, *discovered_predecessors)
        return all_target_ids, tuple(discovered_predecessors), rows_by_id

    def create_deletion_request(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_memory_unit_ids: Sequence[UUID],
        idempotency_key: str | None = None,
    ) -> DeletionRequestRecord:
        """Phase 1 of durable deletion: authorize full verified lineage and persist ``REQUESTED`` + manifest."""
        corr_id = auth_ctx.correlation_id or uuid4()
        requested_targets = tuple(dict.fromkeys(target_memory_unit_ids))
        if not requested_targets:
            raise ValueError("target_memory_unit_ids must not be empty")

        if idempotency_key:
            with self._pools.memory_connection() as conn:
                processed = conn.execute(
                    """
                    SELECT result_payload
                    FROM orbi_memory.memory_sync_processed_events
                    WHERE consumer_name = 'mod10_deletion_request'
                      AND idempotency_key = %s
                      AND tenant_id = %s
                    """,
                    (idempotency_key, auth_ctx.tenant_id),
                ).fetchone()
                if processed is not None:
                    existing_req_id = processed["result_payload"].get("deletion_request_id")
                    if existing_req_id:
                        existing = self.get_deletion_request(
                            tenant_id=auth_ctx.tenant_id,
                            deletion_request_id=UUID(str(existing_req_id)),
                        )
                        if existing is not None:
                            return existing

        def _is_already_pruned_owned_deleting_unit(unit_id: UUID) -> bool:
            """Allow re-referencing a unit owned by actor whose OpenFGA tuples were already revoked by an earlier deletion."""
            with self._pools.memory_connection() as check_conn:
                urow = check_conn.execute(
                    """
                    SELECT created_by_user_id, deletion_state, deleted_at
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (auth_ctx.tenant_id, unit_id),
                ).fetchone()
            if (
                urow is None
                or urow["created_by_user_id"] != auth_ctx.actor_user_id
                or urow["deleted_at"] is None
                or str(urow["deletion_state"])
                not in (
                    DeletionState.PENDING_PROPAGATION.value,
                    DeletionState.FAILED_REQUIRES_RECONCILIATION.value,
                    DeletionState.COMPLETED.value,
                )
            ):
                return False
            existing_tuples = self._authz_service.read_object_tuples(
                obj=format_ref("memory_unit", unit_id)
            )
            return len(existing_tuples) == 0

        # 1. Fail-closed MOD-09 deleter authorization check on EVERY requested target BEFORE any DB read/write.
        openfga_tuples_by_unit: dict[str, list[dict[str, str]]] = {}
        all_openfga_tuples: list[dict[str, str]] = []
        authorized_ids: set[UUID] = set()
        for mid in requested_targets:
            authz = self._authz_service.authorize_memory_mutation(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                memory_unit_id=mid,
                relation="deleter",
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify deletion authorization fail-closed: {authz.reason}"
                )
            if not authz.allowed and not _is_already_pruned_owned_deleting_unit(mid):
                raise MemoryAuthorizationError(
                    f"Actor {auth_ctx.actor_principal} lacks deleter permission on memory_unit:{mid}"
                )
            authorized_ids.add(mid)
            tuples = self._authz_service.read_object_tuples(obj=format_ref("memory_unit", mid))
            serialized = [t.to_api_dict() for t in tuples]
            openfga_tuples_by_unit[str(mid)] = serialized
            all_openfga_tuples.extend(serialized)

        # 2. Discover verified same-owner/same-tenant backward supersession predecessors (read-only).
        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            _, discovered_predecessors, _ = self._resolve_verified_deletion_lineage(
                conn,
                tenant_id=auth_ctx.tenant_id,
                requested_target_ids=requested_targets,
                lock_rows=False,
            )

        # 3. Fail-closed MOD-09 deleter authorization check on EVERY discovered predecessor BEFORE any DB write.
        for pred_id in discovered_predecessors:
            if pred_id in authorized_ids:
                continue
            authz = self._authz_service.authorize_memory_mutation(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                memory_unit_id=pred_id,
                relation="deleter",
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify deletion authorization fail-closed on predecessor memory_unit:{pred_id}: {authz.reason}"
                )
            if not authz.allowed and not _is_already_pruned_owned_deleting_unit(pred_id):
                raise MemoryAuthorizationError(
                    f"Actor {auth_ctx.actor_principal} lacks deleter permission on superseded predecessor memory_unit:{pred_id}"
                )
            authorized_ids.add(pred_id)
            tuples = self._authz_service.read_object_tuples(obj=format_ref("memory_unit", pred_id))
            serialized = [t.to_api_dict() for t in tuples]
            openfga_tuples_by_unit[str(pred_id)] = serialized
            all_openfga_tuples.extend(serialized)

        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            targets, locked_predecessors, rows_by_id = self._resolve_verified_deletion_lineage(
                conn,
                tenant_id=auth_ctx.tenant_id,
                requested_target_ids=requested_targets,
                lock_rows=True,
            )
            unauthorized_concurrent = [mid for mid in targets if mid not in authorized_ids]
            if unauthorized_concurrent:
                raise MemoryDeletionError(
                    "Concurrent supersession lineage changed during deletion authorization; retry required"
                )
            unit_rows = [rows_by_id[mid] for mid in targets]

            # Idempotent replay if all lineage units already belong to one existing deletion request.
            existing_req_ids = {
                urow["deletion_request_id"]
                for urow in unit_rows
                if urow["deletion_state"] != DeletionState.ACTIVE.value
                and urow["deletion_request_id"] is not None
            }
            if len(existing_req_ids) == 1 and all(
                urow["deletion_state"] != DeletionState.ACTIVE.value for urow in unit_rows
            ):
                existing_id = next(iter(existing_req_ids))
                req_row = conn.execute(
                    f"""
                    SELECT {_DELETION_REQUEST_COLUMNS}
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    """,
                    (auth_ctx.tenant_id, existing_id),
                ).fetchone()
                if req_row is not None:
                    return _row_to_deletion_request(req_row)

            graph_deps = self._graph_fact_store.collect_deletion_dependencies(
                conn,
                tenant_id=auth_ctx.tenant_id,
                memory_unit_ids=targets,
            )
            embedding_rows = conn.execute(
                """
                SELECT embedding_id, memory_unit_id
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (auth_ctx.tenant_id, list(targets)),
            ).fetchall()

            # Strictly non-plaintext manifest (hashes & identifiers only; zero content/summary).
            manifest = {
                "target_memory_unit_ids": [str(m) for m in targets],
                "requested_target_memory_unit_ids": [str(m) for m in requested_targets],
                "lineage_predecessor_memory_unit_ids": [str(m) for m in locked_predecessors],
                "content_hashes": {
                    str(r["memory_unit_id"]): str(r["content_hash"]) for r in unit_rows
                },
                **(
                    {"content_hash": str(unit_rows[0]["content_hash"])}
                    if len(unit_rows) == 1 and unit_rows[0].get("content_hash") is not None
                    else {}
                ),
                "canonical_content_hashes": {
                    str(r["memory_unit_id"]): compute_canonical_memory_content_hash(str(r["content"]))
                    for r in unit_rows
                    if isinstance(r.get("content"), str) and r["content"].strip()
                },
                "embedding_ids": sorted({str(r["embedding_id"]) for r in embedding_rows}),
                "graph_assertion_ids": [str(aid) for aid in graph_deps.assertion_ids],
                "graph_entity_ids": list(graph_deps.entity_ids),
                "graph_edge_ids": [str(eid) for eid in graph_deps.edge_ids],
                "openfga_tuple_keys": all_openfga_tuples,
                "openfga_tuples_by_unit": openfga_tuples_by_unit,
            }

            deletion_request_id = uuid4()
            req_row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_deletion_requests (
                    deletion_request_id,
                    tenant_id,
                    requested_by_user_id,
                    requested_by_principal,
                    target_memory_unit_ids,
                    status,
                    deletion_dependency_manifest
                )
                VALUES (%s, %s, %s, %s, %s, 'REQUESTED', %s)
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (
                    deletion_request_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    list(targets),
                    Jsonb(manifest),
                ),
            ).fetchone()
            assert req_row is not None

            # Immediately transition ACTIVE lineage units -> REQUESTED (blocked by Gate A!)
            # and increment source_version = v + 1 (v_req) once on ACTIVE units (0 graph events).
            # Never regress units already in PENDING_PROPAGATION or FAILED_REQUIRES_RECONCILIATION,
            # and preserve their original deletion_request_id and frozen v_del.
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET deletion_state = CASE
                        WHEN deletion_state = 'ACTIVE' THEN 'REQUESTED'
                        ELSE deletion_state
                    END,
                    deletion_request_id = CASE
                        WHEN deletion_state = 'ACTIVE' OR deletion_request_id IS NULL THEN %s
                        ELSE deletion_request_id
                    END,
                    source_version = CASE
                        WHEN deletion_state = 'ACTIVE' THEN source_version + 1
                        ELSE source_version
                    END,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND deletion_state != 'COMPLETED'
                """,
                (deletion_request_id, auth_ctx.tenant_id, list(targets)),
            )

            if idempotency_key:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_processed_events (
                        consumer_name, idempotency_key, tenant_id, result_payload
                    )
                    VALUES ('mod10_deletion_request', %s, %s, %s)
                    ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                    """,
                    (
                        idempotency_key,
                        auth_ctx.tenant_id,
                        Jsonb({"deletion_request_id": str(deletion_request_id)}),
                    ),
                )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="memory.deletion.requested",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "requested_target_memory_unit_ids": [str(m) for m in requested_targets],
                    "lineage_predecessor_memory_unit_ids": [str(m) for m in locked_predecessors],
                    "target_memory_unit_ids": [str(m) for m in targets],
                    "content_hashes": manifest["content_hashes"],
                    "graph_assertion_count": len(manifest["graph_assertion_ids"]),
                    "graph_edge_count": len(manifest["graph_edge_ids"]),
                    "openfga_tuple_count": len(all_openfga_tuples),
                },
                conn=conn,
            )
            return _row_to_deletion_request(req_row)

    def _collect_deletion_generation_dependencies(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        deletion_request_id: UUID | None,
        target_unit_ids: Sequence[UUID],
        locked_target_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Build the complete 5-source surviving-evidence generation inventory ``D(deletion_request_id)``.

        Implements v9 §2.3 Sources 1–5:
        - Source 1: All registered ``memory_projection_targets`` (all statuses incl. DISABLED) + all ``memory_projection_builds`` (all statuses).
        - Source 2: Global ``memory_deletion_target_states`` (all deletion requests) + exact rows for this deletion request.
        - Source 3: Global ``GRAPH_PROJECTION`` ``memory_sync_outbox`` history (all units) + active/null-gen checks.
        - Source 4: Immutable MOD-15 ``orbi_app.audit_events`` (``memory.projection.%``) with fail-closed 3-category classification & 19-digit pre-``int()`` BIGINT validation.
        - Source 5: Direct monotonic span ``1..max_gen(P)`` for ``max_gen(P) <= direct_generation_span_limit``, conservative fail-closed ``generation_span_exceeds_direct_evaluation_limit`` above the limit (never materializing or inferring completeness from record counts).
        """
        unique_unit_ids = list(dict.fromkeys(target_unit_ids))

        # Source 1: Registered targets (ALL statuses) & ALL builds (ALL statuses).
        if locked_target_rows is None:
            target_rows = conn.execute(
                """
                SELECT projection_name,
                       projection_kind,
                       backend_type,
                       status,
                       active_generation_id,
                       serving_generation_id,
                       decommissioned_at,
                       decommission_proof,
                       decommission_reason,
                       last_verified_at,
                       last_drift_count,
                       created_at,
                       updated_at
                FROM orbi_memory.memory_projection_targets
                ORDER BY projection_name ASC
                """
            ).fetchall()
        else:
            target_rows = list(locked_target_rows)

        targets_by_name: dict[str, dict[str, Any]] = {
            str(r["projection_name"]): dict(r) for r in target_rows
        }
        max_gen_by_projection: dict[str, int] = {}
        observed_gens_by_projection: dict[str, set[int]] = {}
        in_progress_builds_by_projection: dict[str, set[int]] = {}
        unestablished_blockers: list[dict[str, Any]] = []

        def _record_projection(pname: str, gen_id: int | None = None) -> None:
            if pname not in max_gen_by_projection:
                max_gen_by_projection[pname] = 0
                observed_gens_by_projection[pname] = set()
            if gen_id is not None and gen_id >= 1:
                observed_gens_by_projection[pname].add(gen_id)
                if gen_id > max_gen_by_projection[pname]:
                    max_gen_by_projection[pname] = gen_id

        for pname, trow in targets_by_name.items():
            _record_projection(pname)
            active_gen = int(trow["active_generation_id"] or 0)
            if active_gen >= 1:
                _record_projection(pname, active_gen)
            serving_gen = trow.get("serving_generation_id")
            if serving_gen is not None and int(serving_gen) >= 1:
                _record_projection(pname, int(serving_gen))

        all_build_rows = conn.execute(
            """
            SELECT projection_name, generation_id, status, tenant_id
            FROM orbi_memory.memory_projection_builds
            ORDER BY projection_name ASC, generation_id ASC
            """
        ).fetchall()
        for brow in all_build_rows:
            pname = str(brow["projection_name"])
            gen_id = int(brow["generation_id"])
            _record_projection(pname, gen_id)
            if str(brow["status"]) in _IN_PROGRESS_BUILD_STATUSES and (
                brow["tenant_id"] is None or brow["tenant_id"] == tenant_id
            ):
                in_progress_builds_by_projection.setdefault(pname, set()).add(gen_id)

        # Source 2: Global deletion receipts (ALL deletion requests) + exact receipts for this request.
        global_receipt_rows = conn.execute(
            """
            SELECT projection_name, MAX(generation_id) AS max_gen
            FROM orbi_memory.memory_deletion_target_states
            GROUP BY projection_name
            ORDER BY projection_name ASC
            """
        ).fetchall()
        for rrow in global_receipt_rows:
            pname = str(rrow["projection_name"])
            mgen = int(rrow["max_gen"]) if rrow["max_gen"] is not None else 0
            _record_projection(pname, mgen if mgen >= 1 else None)

        req_receipt_pairs: set[tuple[str, int]] = set()
        if deletion_request_id is not None:
            req_receipt_rows = conn.execute(
                """
                SELECT projection_name, generation_id
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s AND tenant_id = %s
                ORDER BY projection_name ASC, generation_id ASC
                """,
                (deletion_request_id, tenant_id),
            ).fetchall()
            for rrow in req_receipt_rows:
                pname = str(rrow["projection_name"])
                gen_id = int(rrow["generation_id"])
                _record_projection(pname, gen_id)
                req_receipt_pairs.add((pname, gen_id))

        # Source 3: Global GRAPH_PROJECTION outbox history (ALL units) + null-generation guard.
        # Note: Source 4 audit rows are fetched first so G.2 ENTIRE_PROJECTION_DESTROYED
        # break-glass audits can be checked against cancelled pre-audit NULL-gen rows.
        audit_rows = conn.execute(
            """
            SELECT audit_event_id, event_type, actor, outcome, details, created_at
            FROM orbi_app.audit_events
            WHERE event_type LIKE 'memory.projection.%'
            ORDER BY created_at ASC, audit_event_id ASC
            """
        ).fetchall()

        valid_entire_proj_break_glass: dict[str, list[Mapping[str, Any]]] = {}
        for arow in audit_rows:
            if (
                str(arow["event_type"])
                == "memory.projection.decommissioned_entire_projection_break_glass"
                and str(arow["outcome"]) == "SUCCESS"
                and _is_non_blank(arow.get("actor"))
            ):
                dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
                raw_p = dmap.get("projection_name")
                if (
                    _is_non_blank(raw_p)
                    and str(dmap.get("decommission_proof") or "") == "OPERATOR_ATTESTED_DESTROYED"
                    and str(dmap.get("scope") or "") == "ENTIRE_PROJECTION_DESTROYED"
                    and _is_non_blank(dmap.get("reason"))
                ):
                    p_clean = str(raw_p).strip(_WHITESPACE_TRIM_CHARS)
                    if self._audit_proof_passes_entire_projection_anti_reuse_guards(
                        conn,
                        target_row=targets_by_name.get(p_clean),
                        projection_name=p_clean,
                        audit_row=arow,
                    ):
                        valid_entire_proj_break_glass.setdefault(p_clean, []).append(arow)

        def _is_null_gen_row_cleared_by_entire_projection_break_glass(
            pname_raw: str | None,
            ev_id: UUID,
            ev_status: str,
            ev_created_at: datetime | None,
        ) -> bool:
            if not _is_non_blank(pname_raw) or ev_status != "CANCELLED" or ev_created_at is None:
                return False
            p_clean = str(pname_raw).strip(_WHITESPACE_TRIM_CHARS)
            for bg_row in valid_entire_proj_break_glass.get(p_clean, ()):
                bg_details = bg_row["details"] if isinstance(bg_row["details"], Mapping) else {}
                cleared_ids = bg_details.get("cleared_null_gen_event_ids")
                if not isinstance(cleared_ids, list):
                    continue
                if str(ev_id) in {str(x) for x in cleared_ids} and ev_created_at < bg_row["created_at"]:
                    return True
            return False

        global_outbox_rows = conn.execute(
            """
            SELECT target_projection_name, MAX(generation_id) AS max_gen
            FROM orbi_memory.memory_sync_outbox
            WHERE target_consumer = 'GRAPH_PROJECTION'
              AND target_projection_name IS NOT NULL
              AND generation_id IS NOT NULL
            GROUP BY target_projection_name
            ORDER BY target_projection_name ASC
            """
        ).fetchall()
        for orow in global_outbox_rows:
            pname = str(orow["target_projection_name"])
            mgen = int(orow["max_gen"]) if orow["max_gen"] is not None else 0
            _record_projection(pname, mgen if mgen >= 1 else None)

        if unique_unit_ids:
            null_gen_lineage = conn.execute(
                """
                SELECT event_id, target_projection_name, status, created_at
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND generation_id IS NULL
                ORDER BY event_seq ASC
                """,
                (tenant_id, unique_unit_ids),
            ).fetchall()
            for nrow in null_gen_lineage:
                if _is_null_gen_row_cleared_by_entire_projection_break_glass(
                    nrow["target_projection_name"],
                    nrow["event_id"],
                    str(nrow["status"]),
                    nrow["created_at"],
                ):
                    continue
                unestablished_blockers.append(
                    {
                        "projection_name": str(nrow["target_projection_name"] or "<UNKNOWN>"),
                        "generation_id": None,
                        "reason": "outbox_generation_id_null",
                        "event_id": str(nrow["event_id"]),
                    }
                )

        null_gen_orphaned = conn.execute(
            """
            SELECT o.event_id, o.target_projection_name, o.status, o.created_at
            FROM orbi_memory.memory_sync_outbox o
            WHERE o.target_consumer = 'GRAPH_PROJECTION'
              AND o.generation_id IS NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM orbi_memory.memory_projection_targets t
                  WHERE t.projection_name = o.target_projection_name
              )
            ORDER BY o.event_seq ASC
            """
        ).fetchall()
        for nrow in null_gen_orphaned:
            if _is_null_gen_row_cleared_by_entire_projection_break_glass(
                nrow["target_projection_name"],
                nrow["event_id"],
                str(nrow["status"]),
                nrow["created_at"],
            ):
                continue
            unestablished_blockers.append(
                {
                    "projection_name": str(nrow["target_projection_name"] or "<UNKNOWN>"),
                    "generation_id": None,
                    "reason": "orphaned_outbox_generation_id_null",
                    "event_id": str(nrow["event_id"]),
                }
            )

        # Source 4: Immutable MOD-15 projection audit history (`memory.projection.%`)
        # with fail-closed 3-category classification & 19-digit pre-int() BIGINT range validation.

        deleted_audited_projections: set[str] = set()
        for arow in audit_rows:
            if str(arow["event_type"]) == "memory.projection.target_deleted":
                details_map = arow["details"] if isinstance(arow["details"], Mapping) else {}
                raw_pname = details_map.get("projection_name")
                if _is_non_blank(raw_pname):
                    deleted_audited_projections.add(str(raw_pname).strip(_WHITESPACE_TRIM_CHARS))

        for arow in audit_rows:
            ev_type = str(arow["event_type"])
            audit_id = str(arow["audit_event_id"])
            details_map = arow["details"] if isinstance(arow["details"], Mapping) else {}
            raw_pname = details_map.get("projection_name")
            pname = (
                str(raw_pname).strip(_WHITESPACE_TRIM_CHARS)
                if _is_non_blank(raw_pname)
                else None
            )
            has_gen_key = "generation_id" in details_map
            raw_gen = details_map.get("generation_id")

            if pname is None:
                unestablished_blockers.append(
                    {
                        "projection_name": "<UNKNOWN>",
                        "generation_id": None,
                        "reason": "audit_missing_projection_name",
                        "event_type": ev_type,
                        "audit_event_id": audit_id,
                    }
                )
                continue

            if ev_type in _CATEGORY_2_PROJECTION_AUDIT_EVENTS:
                # Sole narrow allowlist: memory.projection.registered
                parsed_gen, err_code = _parse_audit_generation_id(raw_gen, allow_zero=True)
                if err_code is not None:
                    unestablished_blockers.append(
                        {
                            "projection_name": pname,
                            "generation_id": None,
                            "reason": err_code,
                            "event_type": ev_type,
                            "audit_event_id": audit_id,
                        }
                    )
                elif parsed_gen is not None and parsed_gen >= 1:
                    _record_projection(pname, parsed_gen)
                else:
                    # generation_id omitted, NULL, or '0'/0: permitted ONLY while target row
                    # currently exists in memory_projection_targets AND 0 target_deleted events exist.
                    if pname not in targets_by_name or pname in deleted_audited_projections:
                        unestablished_blockers.append(
                            {
                                "projection_name": pname,
                                "generation_id": None,
                                "reason": "registered_audit_without_live_target_anchor",
                                "event_type": ev_type,
                                "audit_event_id": audit_id,
                            }
                        )
                    else:
                        _record_projection(pname)
            elif ev_type == "memory.projection.decommissioned_entire_projection_break_glass":
                raw_through = details_map.get("destroyed_through_generation_id")
                parsed_through, err_code = _parse_audit_generation_id(raw_through, allow_zero=True)
                if err_code is not None or "destroyed_through_generation_id" not in details_map:
                    unestablished_blockers.append(
                        {
                            "projection_name": pname,
                            "generation_id": None,
                            "reason": err_code or "generation_id_missing",
                            "event_type": ev_type,
                            "audit_event_id": audit_id,
                        }
                    )
                elif parsed_through is not None and parsed_through >= 1:
                    _record_projection(pname, parsed_through)
                else:
                    _record_projection(pname)
            else:
                # Category 1 (Generation-Required) & Category 3 (Unknown memory.projection.% -> Fail-Closed Default)
                if not has_gen_key:
                    unestablished_blockers.append(
                        {
                            "projection_name": pname,
                            "generation_id": None,
                            "reason": "generation_id_missing",
                            "event_type": ev_type,
                            "audit_event_id": audit_id,
                        }
                    )
                    continue
                parsed_gen, err_code = _parse_audit_generation_id(raw_gen, allow_zero=False)
                if err_code is not None or parsed_gen is None:
                    unestablished_blockers.append(
                        {
                            "projection_name": pname,
                            "generation_id": None,
                            "reason": err_code or "generation_id_invalid_or_out_of_range",
                            "event_type": ev_type,
                            "audit_event_id": audit_id,
                        }
                    )
                else:
                    _record_projection(pname, parsed_gen)

        # Source 5: Conservative Direct-Span Limit (v9 §2.3 Source 5)
        dependencies: list[tuple[str, int]] = []
        seen_deps: set[tuple[str, int]] = set()
        for pname in sorted(max_gen_by_projection):
            mgen = max_gen_by_projection[pname]
            if mgen == 0:
                if (pname, 0) not in seen_deps:
                    seen_deps.add((pname, 0))
                    dependencies.append((pname, 0))
            elif mgen <= self._direct_generation_span_limit:
                for g in range(1, mgen + 1):
                    if (pname, g) not in seen_deps:
                        seen_deps.add((pname, g))
                        dependencies.append((pname, g))
            else:
                # Conservative fail-closed rule: DO NOT materialize range, DO NOT infer
                # completeness/gaps from record counts; emit explicit unestablished blocker!
                unestablished_blockers.append(
                    {
                        "projection_name": pname,
                        "generation_id": None,
                        "reason": "generation_span_exceeds_direct_evaluation_limit",
                        "max_generation_id": mgen,
                        "direct_evaluation_limit": self._direct_generation_span_limit,
                        "observed_generations": sorted(observed_gens_by_projection.get(pname, ())),
                    }
                )
                for obs_g in sorted(observed_gens_by_projection.get(pname, ())):
                    if (pname, obs_g) not in seen_deps:
                        seen_deps.add((pname, obs_g))
                        dependencies.append((pname, obs_g))

        for pair in sorted(req_receipt_pairs):
            if pair not in seen_deps:
                seen_deps.add(pair)
                dependencies.append(pair)

        return {
            "dependencies": dependencies,
            "unestablished_blockers": unestablished_blockers,
            "targets_by_name": targets_by_name,
            "in_progress_builds_by_projection": in_progress_builds_by_projection,
            "max_gen_by_projection": max_gen_by_projection,
        }

    def _is_deletion_generation_verified_absent(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        deletion_request_id: UUID | None,
        tenant_id: UUID,
        target_unit_ids: Sequence[UUID],
        projection_name: str,
        generation_id: int,
    ) -> bool:
        """Mechanism A: exact-generation per-unit ``VERIFIED_ABSENT`` receipt check (no decommission required)."""
        if deletion_request_id is None or generation_id < 1:
            return False
        receipt = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_deletion_target_states s
            WHERE s.deletion_request_id = %s
              AND s.tenant_id = %s
              AND s.projection_name = %s
              AND s.generation_id = %s
              AND s.status = 'VERIFIED_ABSENT'
              AND s.verified_absent_at IS NOT NULL
            LIMIT 1
            """,
            (deletion_request_id, tenant_id, projection_name, generation_id),
        ).fetchone()
        if receipt is None:
            return False

        active_build_for_gen = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_projection_builds b
            WHERE b.projection_name = %s
              AND b.generation_id = %s
              AND b.status = ANY(%s)
              AND (b.tenant_id IS NULL OR b.tenant_id = %s)
            LIMIT 1
            """,
            (projection_name, generation_id, list(_IN_PROGRESS_BUILD_STATUSES), tenant_id),
        ).fetchone()
        if active_build_for_gen is not None:
            return False

        unique_units = list(dict.fromkeys(target_unit_ids))
        if unique_units:
            blocking = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_sync_outbox o
                WHERE o.tenant_id = %s
                  AND o.memory_unit_id = ANY(%s)
                  AND o.target_consumer = 'GRAPH_PROJECTION'
                  AND o.target_projection_name = %s
                  AND (o.generation_id = %s OR o.generation_id IS NULL)
                  AND (
                      o.status IN ('PENDING', 'PROCESSING')
                      OR (o.status = 'DEAD_LETTERED' AND o.op_type = 'GRAPH_DELETE')
                  )
                LIMIT 1
                """,
                (tenant_id, unique_units, projection_name, generation_id),
            ).fetchone()
            if blocking is not None:
                return False
        return True

    def _is_generation_decommissioned_with_valid_proof(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        target_row: Mapping[str, Any] | None,
        projection_name: str,
        generation_id: int,
        deletion_request_id: UUID | None = None,
        tenant_id: UUID | None = None,
        target_unit_ids: Sequence[UUID] = (),
    ) -> bool:
        """Mechanism B: exact-generation decommission proof validator (never used as sole barrier mechanism).

        Enforces Case B1 (current generation on DISABLED target) and Case B2 (historical/superseded/
        deleted target via immutable MOD-15 audit evidence + all 5 strengthened anti-reuse checks).
        """
        # Common generation-level safety invariants
        if target_row is not None:
            serving_gen = target_row.get("serving_generation_id")
            if serving_gen is not None and int(serving_gen) == generation_id:
                return False

        active_build_for_gen = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_projection_builds b
            WHERE b.projection_name = %s
              AND b.generation_id = %s
              AND b.status = ANY(%s)
            LIMIT 1
            """,
            (projection_name, generation_id, list(_IN_PROGRESS_BUILD_STATUSES)),
        ).fetchone()
        if active_build_for_gen is not None:
            return False

        pending_gen_outbox = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_sync_outbox o
            WHERE o.target_consumer = 'GRAPH_PROJECTION'
              AND o.target_projection_name = %s
              AND (o.generation_id = %s OR o.generation_id IS NULL)
              AND o.status IN ('PENDING', 'PROCESSING')
            LIMIT 1
            """,
            (projection_name, generation_id),
        ).fetchone()
        if pending_gen_outbox is not None:
            return False

        unique_units = list(dict.fromkeys(target_unit_ids))
        if unique_units and tenant_id is not None:
            pending_unit_outbox = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_sync_outbox o
                WHERE o.tenant_id = %s
                  AND o.memory_unit_id = ANY(%s)
                  AND o.target_consumer = 'GRAPH_PROJECTION'
                  AND o.target_projection_name = %s
                  AND (o.generation_id = %s OR o.generation_id IS NULL)
                  AND o.status IN ('PENDING', 'PROCESSING')
                LIMIT 1
                """,
                (tenant_id, unique_units, projection_name, generation_id),
            ).fetchone()
            if pending_unit_outbox is not None:
                return False

        if deletion_request_id is not None and tenant_id is not None and generation_id >= 1:
            existing_receipt = conn.execute(
                """
                SELECT status
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                  AND tenant_id = %s
                  AND projection_name = %s
                  AND generation_id = %s
                """,
                (deletion_request_id, tenant_id, projection_name, generation_id),
            ).fetchone()
            if (
                existing_receipt is not None
                and str(existing_receipt["status"]) != "DECOMMISSIONED_VERIFIED"
            ):
                return False

        # Case B1: Current/latest generation on a non-REBUILDING target row
        if (
            target_row is not None
            and int(target_row["active_generation_id"] or 0) == generation_id
            and str(target_row["status"]) != "REBUILDING"
        ):
            if str(target_row["status"]) != "DISABLED":
                return False
            if target_row.get("serving_generation_id") is not None:
                return False
            if target_row.get("decommissioned_at") is None:
                return False

            any_active_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND status = ANY(%s)
                LIMIT 1
                """,
                (projection_name, list(_IN_PROGRESS_BUILD_STATUSES)),
            ).fetchone()
            if any_active_build is not None:
                return False

            proof = target_row.get("decommission_proof")
            if proof == "VERIFIED_EMPTY":
                if (
                    target_row.get("last_verified_at") is None
                    or int(target_row.get("last_drift_count") or 0) != 0
                ):
                    return False
                verified_empty_audits = conn.execute(
                    """
                    SELECT audit_event_id, event_type, actor, details, created_at
                    FROM orbi_app.audit_events a
                    WHERE a.event_type = 'memory.projection.decommissioned'
                      AND a.outcome = 'SUCCESS'
                      AND length(btrim(a.actor, E' \\t\\n\\r\\f' || chr(11))) > 0
                      AND btrim(COALESCE(a.details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
                      AND a.details ->> 'decommission_proof' = 'VERIFIED_EMPTY'
                      AND a.details ->> 'generation_id' = %s
                    ORDER BY a.created_at DESC, a.audit_event_id DESC
                    """,
                    (projection_name, str(generation_id)),
                ).fetchall()
                for arow in verified_empty_audits:
                    if self._audit_proof_passes_anti_reuse_guards(
                        conn,
                        target_row=target_row,
                        projection_name=projection_name,
                        generation_id=generation_id,
                        audit_row=arow,
                    ):
                        return True
                return False
            if proof == "OPERATOR_ATTESTED_DESTROYED":
                reason = target_row.get("decommission_reason")
                if not _is_non_blank(reason):
                    return False
                break_glass_audits = conn.execute(
                    """
                    SELECT audit_event_id, event_type, actor, details, created_at
                    FROM orbi_app.audit_events a
                    WHERE a.event_type IN (
                          'memory.projection.decommissioned_break_glass',
                          'memory.projection.decommissioned_entire_projection_break_glass'
                      )
                      AND a.outcome = 'SUCCESS'
                      AND length(btrim(a.actor, E' \\t\\n\\r\\f' || chr(11))) > 0
                      AND btrim(COALESCE(a.details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
                      AND a.details ->> 'decommission_proof' = 'OPERATOR_ATTESTED_DESTROYED'
                      AND a.details ->> 'reason' = %s
                      AND length(btrim(COALESCE(a.details ->> 'reason', ''), E' \\t\\n\\r\\f' || chr(11))) > 0
                    ORDER BY a.created_at DESC, a.audit_event_id DESC
                    """,
                    (projection_name, str(reason)),
                ).fetchall()
                for arow in break_glass_audits:
                    ev_t = str(arow["event_type"])
                    dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
                    if ev_t == "memory.projection.decommissioned_break_glass":
                        if str(dmap.get("generation_id") or "") != str(generation_id):
                            continue
                        if self._audit_proof_passes_anti_reuse_guards(
                            conn,
                            target_row=target_row,
                            projection_name=projection_name,
                            generation_id=generation_id,
                            audit_row=arow,
                        ):
                            return True
                    elif (
                        ev_t == "memory.projection.decommissioned_entire_projection_break_glass"
                        and str(dmap.get("scope") or "") == "ENTIRE_PROJECTION_DESTROYED"
                    ):
                        parsed_through, err_c = _parse_audit_generation_id(
                            dmap.get("destroyed_through_generation_id"),
                            allow_zero=True,
                        )
                        if err_c is None and parsed_through is not None and parsed_through >= generation_id:
                            if self._audit_proof_passes_entire_projection_anti_reuse_guards(
                                conn,
                                target_row=target_row,
                                projection_name=projection_name,
                                audit_row=arow,
                            ):
                                return True
                return False
            return False

        # Case B2: Historical / superseded (G < active_generation_id), cancelled/failed build (G > active_gen),
        # non-serving active_gen during REBUILDING of a newer gen, OR target-deleted (target_row IS NULL).
        if target_row is not None:
            serving_gen = target_row.get("serving_generation_id")
            if serving_gen is not None and int(serving_gen) == generation_id:
                return False
            gen_active_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND generation_id = %s
                  AND status = ANY(%s)
                LIMIT 1
                """,
                (projection_name, generation_id, list(_IN_PROGRESS_BUILD_STATUSES)),
            ).fetchone()
            if gen_active_build is not None:
                return False
            if generation_id > int(target_row["active_generation_id"] or 0):
                has_terminal_build = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_projection_builds
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status IN ('CANCELLED', 'FAILED')
                    LIMIT 1
                    """,
                    (projection_name, generation_id),
                ).fetchone()
                if has_terminal_build is None:
                    return False

        proof_audits = conn.execute(
            """
            SELECT audit_event_id, event_type, actor, details, created_at
            FROM orbi_app.audit_events a
            WHERE a.outcome = 'SUCCESS'
              AND length(btrim(a.actor, E' \\t\\n\\r\\f' || chr(11))) > 0
              AND btrim(COALESCE(a.details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
              AND (
                  (
                      a.event_type = 'memory.projection.decommissioned'
                      AND a.details ->> 'decommission_proof' = 'VERIFIED_EMPTY'
                      AND a.details ->> 'generation_id' = %s
                  )
                  OR (
                      a.event_type = 'memory.projection.decommissioned_break_glass'
                      AND a.details ->> 'decommission_proof' = 'OPERATOR_ATTESTED_DESTROYED'
                      AND a.details ->> 'generation_id' = %s
                      AND length(btrim(COALESCE(a.details ->> 'reason', ''), E' \\t\\n\\r\\f' || chr(11))) > 0
                  )
                  OR (
                      a.event_type = 'memory.projection.decommissioned_entire_projection_break_glass'
                      AND a.details ->> 'decommission_proof' = 'OPERATOR_ATTESTED_DESTROYED'
                      AND a.details ->> 'scope' = 'ENTIRE_PROJECTION_DESTROYED'
                      AND length(btrim(COALESCE(a.details ->> 'reason', ''), E' \\t\\n\\r\\f' || chr(11))) > 0
                  )
              )
            ORDER BY a.created_at DESC, a.audit_event_id DESC
            """,
            (projection_name, str(generation_id), str(generation_id)),
        ).fetchall()
        if not proof_audits:
            return False

        for arow in proof_audits:
            ev_t = str(arow["event_type"])
            dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
            if ev_t == "memory.projection.decommissioned_entire_projection_break_glass":
                parsed_through, err_c = _parse_audit_generation_id(
                    dmap.get("destroyed_through_generation_id"),
                    allow_zero=True,
                )
                if err_c is None and parsed_through is not None and parsed_through >= generation_id:
                    if self._audit_proof_passes_entire_projection_anti_reuse_guards(
                        conn,
                        target_row=target_row,
                        projection_name=projection_name,
                        audit_row=arow,
                    ):
                        return True
                continue
            if self._audit_proof_passes_anti_reuse_guards(
                conn,
                target_row=target_row,
                projection_name=projection_name,
                generation_id=generation_id,
                audit_row=arow,
            ):
                return True

        return False

    def _audit_proof_passes_entire_projection_anti_reuse_guards(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        target_row: Mapping[str, Any] | None,
        projection_name: str,
        audit_row: Mapping[str, Any],
    ) -> bool:
        """Verify strengthened projection-wide anti-reuse invariants for ENTIRE_PROJECTION_DESTROYED."""
        audit_id = audit_row["audit_event_id"]
        audit_ts = audit_row["created_at"]
        details_map = audit_row["details"] if isinstance(audit_row["details"], Mapping) else {}

        if target_row is not None:
            if str(target_row.get("status")) != "DISABLED" or target_row.get("serving_generation_id") is not None:
                return False
            target_created_at = target_row.get("created_at")
            if target_created_at is None or target_created_at >= audit_ts:
                return False
            if "target_created_at" in details_map:
                raw_tca = str(details_map.get("target_created_at") or "").strip()
                try:
                    parsed_tca = datetime.fromisoformat(raw_tca)
                except ValueError:
                    return False
                if parsed_tca != target_created_at:
                    return False

        later_build = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_projection_builds b
            WHERE b.projection_name = %s
              AND (
                  b.status = ANY(%s)
                  OR b.started_at >= %s
                  OR (b.updated_at IS NOT NULL AND b.updated_at > %s)
                  OR (b.completed_at IS NOT NULL AND b.completed_at > %s)
              )
            LIMIT 1
            """,
            (projection_name, list(_IN_PROGRESS_BUILD_STATUSES), audit_ts, audit_ts, audit_ts),
        ).fetchone()
        if later_build is not None:
            return False

        later_outbox = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_sync_outbox o
            WHERE o.target_consumer = 'GRAPH_PROJECTION'
              AND o.target_projection_name = %s
              AND (
                  o.status IN ('PENDING', 'PROCESSING')
                  OR o.created_at >= %s
                  OR o.updated_at > %s
                  OR (o.processed_at IS NOT NULL AND o.processed_at > %s)
              )
            LIMIT 1
            """,
            (projection_name, audit_ts, audit_ts, audit_ts),
        ).fetchone()
        if later_outbox is not None:
            return False

        later_audit = conn.execute(
            """
            SELECT 1
            FROM orbi_app.audit_events later
            WHERE later.audit_event_id <> %s
              AND later.created_at >= %s
              AND btrim(COALESCE(later.details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
              AND later.event_type = ANY(%s)
            LIMIT 1
            """,
            (audit_id, audit_ts, projection_name, list(_POST_DECOMM_LIFECYCLE_AUDIT_EVENTS)),
        ).fetchone()
        if later_audit is not None:
            return False

        return True

    def _audit_proof_passes_anti_reuse_guards(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        target_row: Mapping[str, Any] | None,
        projection_name: str,
        generation_id: int,
        audit_row: Mapping[str, Any],
    ) -> bool:
        """Verify strengthened incarnation & anti-reuse invariants for a decommission audit row."""
        audit_id = audit_row["audit_event_id"]
        audit_ts = audit_row["created_at"]
        details_map = audit_row["details"] if isinstance(audit_row["details"], Mapping) else {}

        # Anti-Reuse Check #1: Target incarnation guard
        if target_row is not None:
            target_created_at = target_row.get("created_at")
            if target_created_at is None or target_created_at >= audit_ts:
                return False
            if "target_created_at" in details_map:
                raw_tca = str(details_map.get("target_created_at") or "").strip()
                try:
                    parsed_tca = datetime.fromisoformat(raw_tca)
                except ValueError:
                    return False
                if parsed_tca != target_created_at:
                    return False

        # Anti-Reuse Check #2: Build lifecycle & incarnation guard
        build_rows = conn.execute(
            """
            SELECT build_id, started_at, updated_at, completed_at
            FROM orbi_memory.memory_projection_builds
            WHERE projection_name = %s AND generation_id = %s
            """,
            (projection_name, generation_id),
        ).fetchall()
        if len({b["build_id"] for b in build_rows}) > 1:
            return False
        expected_build_id = (
            str(details_map.get("build_id")) if "build_id" in details_map else None
        )
        for b in build_rows:
            if (
                b["started_at"] >= audit_ts
                or (b["updated_at"] is not None and b["updated_at"] > audit_ts)
                or (b["completed_at"] is not None and b["completed_at"] > audit_ts)
            ):
                return False
            if expected_build_id is not None and str(b["build_id"]) != expected_build_id:
                return False

        # Anti-Reuse Check #3: Outbox activity guard
        later_outbox = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_sync_outbox o
            WHERE o.target_consumer = 'GRAPH_PROJECTION'
              AND o.target_projection_name = %s
              AND o.generation_id = %s
              AND (
                  o.created_at >= %s
                  OR o.updated_at > %s
                  OR (o.processed_at IS NOT NULL AND o.processed_at > %s)
              )
            LIMIT 1
            """,
            (projection_name, generation_id, audit_ts, audit_ts, audit_ts),
        ).fetchone()
        if later_outbox is not None:
            return False

        # Anti-Reuse Check #4: Post-decommission lifecycle audit guard (whitespace-normalized)
        later_audit = conn.execute(
            """
            SELECT 1
            FROM orbi_app.audit_events later
            WHERE later.audit_event_id <> %s
              AND later.created_at >= %s
              AND btrim(COALESCE(later.details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
              AND later.event_type = ANY(%s)
              AND (
                  later.event_type = 'memory.projection.registered'
                  OR btrim(COALESCE(later.details ->> 'generation_id', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
              )
            LIMIT 1
            """,
            (
                audit_id,
                audit_ts,
                projection_name,
                list(_POST_DECOMM_LIFECYCLE_AUDIT_EVENTS),
                str(generation_id),
            ),
        ).fetchone()
        if later_audit is not None:
            return False

        return True

    def _is_deletion_generation_dependency_satisfied(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        deletion_request_id: UUID | None,
        tenant_id: UUID,
        target_unit_ids: Sequence[UUID],
        target_row: Mapping[str, Any] | None,
        projection_name: str,
        generation_id: int,
    ) -> bool:
        """Return True iff ``(projection_name, generation_id)`` satisfies Mechanism A OR Mechanism B."""
        if self._is_deletion_generation_verified_absent(
            conn,
            deletion_request_id=deletion_request_id,
            tenant_id=tenant_id,
            target_unit_ids=target_unit_ids,
            projection_name=projection_name,
            generation_id=generation_id,
        ):
            return True
        return self._is_generation_decommissioned_with_valid_proof(
            conn,
            target_row=target_row,
            projection_name=projection_name,
            generation_id=generation_id,
            deletion_request_id=deletion_request_id,
            tenant_id=tenant_id,
            target_unit_ids=target_unit_ids,
        )

    def _assert_deletion_projection_barrier_satisfied(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        deletion_request_id: UUID | None,
        target_unit_ids: Sequence[UUID],
        locked_target_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, tuple[tuple[str, int], ...]]:
        """Fail closed with ``MemoryDeletionDerivedTargetPendingError`` if any dependency or blocker remains.

        Returns classified ``mechanism_a_pairs`` (satisfied via ``VERIFIED_ABSENT`` receipt and
        requiring live adapter cross-check) and ``mechanism_b_pairs`` (satisfied via verified
        generation-level decommission proof).
        """
        inventory = self._collect_deletion_generation_dependencies(
            conn,
            tenant_id=tenant_id,
            deletion_request_id=deletion_request_id,
            target_unit_ids=target_unit_ids,
            locked_target_rows=locked_target_rows,
        )
        blockers = inventory["unestablished_blockers"]
        if blockers:
            reasons = sorted({str(b.get("reason") or "unestablished") for b in blockers})
            raise MemoryDeletionDerivedTargetPendingError(
                "Deletion blocked fail-closed by unestablished projection/generation blocker(s): "
                f"{reasons} ({blockers[:3]})"
            )

        targets_by_name = inventory["targets_by_name"]
        unsatisfied: list[tuple[str, int]] = []
        mechanism_a_pairs: list[tuple[str, int]] = []
        mechanism_b_pairs: list[tuple[str, int]] = []
        for pname, gen_id in inventory["dependencies"]:
            # Check Mechanism B first so a decommissioned generation does not require live adapter
            # reachability even if an old VERIFIED_ABSENT receipt exists; otherwise require Mechanism A.
            if self._is_generation_decommissioned_with_valid_proof(
                conn,
                target_row=targets_by_name.get(pname),
                projection_name=pname,
                generation_id=gen_id,
                deletion_request_id=deletion_request_id,
                tenant_id=tenant_id,
                target_unit_ids=target_unit_ids,
            ):
                mechanism_b_pairs.append((pname, gen_id))
            elif self._is_deletion_generation_verified_absent(
                conn,
                deletion_request_id=deletion_request_id,
                tenant_id=tenant_id,
                target_unit_ids=target_unit_ids,
                projection_name=pname,
                generation_id=gen_id,
            ):
                mechanism_a_pairs.append((pname, gen_id))
            else:
                unsatisfied.append((pname, gen_id))

        if unsatisfied:
            raise MemoryDeletionDerivedTargetPendingError(
                "Deletion blocked fail-closed by unverified derived graph projection generation(s): "
                f"{unsatisfied}"
            )
        return {
            "mechanism_a_pairs": tuple(mechanism_a_pairs),
            "mechanism_b_pairs": tuple(mechanism_b_pairs),
        }

    def advance_deletion_to_pending_propagation(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str = "system:memory_deletion_worker",
        exclude_candidate_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[DeletionRequestRecord, UUID | None]:
        """Phase 2 of durable deletion: scrub plaintext, freeze ``v_del``, capture targets under Level 3.5+4 locks, enqueue ``DELETE`` & ``GRAPH_DELETE``."""
        corr_id = correlation_id or uuid4()
        with self._pools.memory_connection() as conn:
            # Canonical Level 1: memory_deletion_requests FOR UPDATE
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
            req = _row_to_deletion_request(req_row)
            if req.status == DeletionState.COMPLETED:
                return req, None

            target_ids = sorted(dict.fromkeys(req.target_memory_unit_ids))
            v_del_by_unit: dict[UUID, int] = {}
            if target_ids:
                # Canonical Level 2: memory_units ORDER BY memory_unit_id ASC FOR UPDATE
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    ORDER BY memory_unit_id ASC
                    FOR UPDATE
                    """,
                    (tenant_id, target_ids),
                ).fetchall()

                # Assign v_del ONCE (only when transitioning REQUESTED -> PENDING_PROPAGATION
                # with deleted_at IS NULL). Retries from FAILED_REQUIRES_RECONCILIATION and
                # overlapping lineage deletion requests preserve original deletion_request_id,
                # deleted_at, and frozen source_version == v_del identically!
                updated_units = conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = CASE
                            WHEN deletion_state = 'REQUESTED'
                                 OR deletion_request_id IS NULL
                                 OR deletion_request_id = %s
                            THEN 'PENDING_PROPAGATION'
                            ELSE deletion_state
                        END,
                        deleted_at = COALESCE(deleted_at, now()),
                        deletion_request_id = COALESCE(deletion_request_id, %s),
                        source_version = CASE
                            WHEN deletion_state = 'REQUESTED' AND deleted_at IS NULL
                            THEN source_version + 1
                            ELSE source_version
                        END,
                        content = NULL,
                        summary = NULL,
                        source_provenance = NULL,
                        corroborating_provenance = '[]'::jsonb,
                        subject_entity_ids = '{}'::text[],
                        sync_state = 'PENDING_OUTBOX',
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND deletion_state != 'COMPLETED'
                    RETURNING memory_unit_id, source_version
                    """,
                    (deletion_request_id, deletion_request_id, tenant_id, target_ids),
                ).fetchall()
                for urow in updated_units:
                    v_del_by_unit[urow["memory_unit_id"]] = int(urow["source_version"])

            # Canonical Level 3.5: shared registry membership advisory lock
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            # Canonical Level 4: lock ALL projection target rows ORDER BY projection_name ASC FOR SHARE
            locked_targets = conn.execute(
                """
                SELECT projection_name,
                       projection_kind,
                       backend_type,
                       status,
                       active_generation_id,
                       serving_generation_id,
                       decommissioned_at,
                       decommission_proof,
                       decommission_reason,
                       last_verified_at,
                       last_drift_count,
                       created_at,
                       updated_at
                FROM orbi_memory.memory_projection_targets
                ORDER BY projection_name ASC
                FOR SHARE
                """
            ).fetchall()

            # Canonical Levels 5–7: cancel PENDING and expired PROCESSING non-DELETE/non-GRAPH_DELETE
            # rows, mark unexpired PROCESSING non-DELETE/non-GRAPH_DELETE rows with cancel_requested = TRUE
            # (preserving locked_until intact so coordinator waits on active ACL leases!),
            # capture generation-scoped deletion target states, and enqueue deduplicated GRAPH_DELETE(v_del).
            if target_ids:
                conn.execute(
                    """
                    WITH locked AS (
                        SELECT event_id
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND op_type NOT IN ('DELETE', 'GRAPH_DELETE')
                          AND (
                              status = 'PENDING'
                              OR (status = 'PROCESSING' AND (locked_until IS NULL OR locked_until <= now()))
                          )
                        ORDER BY event_id ASC
                        FOR UPDATE
                    )
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET status = 'CANCELLED',
                        cancel_requested = TRUE,
                        cancel_requested_at = COALESCE(o.cancel_requested_at, now()),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(o.processed_at, now()),
                        updated_at = now()
                    FROM locked
                    WHERE o.event_id = locked.event_id
                    """,
                    (tenant_id, target_ids),
                )
                conn.execute(
                    """
                    WITH locked AS (
                        SELECT event_id
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND op_type NOT IN ('DELETE', 'GRAPH_DELETE')
                          AND status = 'PROCESSING'
                          AND locked_until IS NOT NULL
                          AND locked_until > now()
                        ORDER BY event_id ASC
                        FOR UPDATE
                    )
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET cancel_requested = TRUE,
                        cancel_requested_at = COALESCE(o.cancel_requested_at, now()),
                        updated_at = now()
                    FROM locked
                    WHERE o.event_id = locked.event_id
                    """,
                    (tenant_id, target_ids),
                )

                inventory = self._collect_deletion_generation_dependencies(
                    conn,
                    tenant_id=tenant_id,
                    deletion_request_id=deletion_request_id,
                    target_unit_ids=target_ids,
                    locked_target_rows=locked_targets,
                )
                targets_by_name = inventory["targets_by_name"]
                in_progress_by_proj = inventory["in_progress_builds_by_projection"]
                for pname, gen_id in inventory["dependencies"]:
                    trow = targets_by_name.get(pname)
                    if self._is_deletion_generation_dependency_satisfied(
                        conn,
                        deletion_request_id=deletion_request_id,
                        tenant_id=tenant_id,
                        target_unit_ids=target_ids,
                        target_row=trow,
                        projection_name=pname,
                        generation_id=gen_id,
                    ):
                        continue
                    if gen_id < 1:
                        # generation_id == 0 cannot be inserted into memory_deletion_target_states
                        # (CHECK generation_id >= 1), and still blocks _verify_zero_retrievability.
                        continue

                    target_status = str(trow["status"]) if trow is not None else "DISABLED"
                    conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_deletion_target_states (
                            deletion_request_id,
                            tenant_id,
                            projection_name,
                            generation_id,
                            target_status_at_capture,
                            status
                        )
                        VALUES (%s, %s, %s, %s, %s, 'PENDING')
                        ON CONFLICT (deletion_request_id, projection_name, generation_id) DO NOTHING
                        """,
                        (deletion_request_id, tenant_id, pname, gen_id, target_status),
                    )

                    is_live_gen = (
                        trow is not None
                        and target_status in _LIVE_TARGET_STATUSES
                        and (
                            (
                                target_status != "REBUILDING"
                                and int(trow["active_generation_id"] or 0) == gen_id
                            )
                            or (
                                trow.get("serving_generation_id") is not None
                                and int(trow["serving_generation_id"]) == gen_id
                            )
                        )
                    ) or (gen_id in in_progress_by_proj.get(pname, ()))
                    if is_live_gen:
                        for uid in target_ids:
                            if uid not in v_del_by_unit:
                                # Already COMPLETED unit: never emit duplicate GRAPH_DELETE.
                                continue
                            v_del = v_del_by_unit[uid]
                            existing_gd = conn.execute(
                                """
                                SELECT 1
                                FROM orbi_memory.memory_sync_outbox
                                WHERE tenant_id = %s
                                  AND memory_unit_id = %s
                                  AND target_consumer = 'GRAPH_PROJECTION'
                                  AND target_projection_name = %s
                                  AND generation_id = %s
                                  AND op_type = 'GRAPH_DELETE'
                                  AND source_version = %s
                                  AND status IN ('PENDING', 'PROCESSING', 'PROCESSED')
                                LIMIT 1
                                """,
                                (tenant_id, uid, pname, gen_id, v_del),
                            ).fetchone()
                            if existing_gd is None:
                                conn.execute(
                                    """
                                    INSERT INTO orbi_memory.memory_sync_outbox (
                                        event_id,
                                        tenant_id,
                                        memory_unit_id,
                                        op_type,
                                        target_consumer,
                                        target_projection_name,
                                        generation_id,
                                        source_version,
                                        payload,
                                        status
                                    )
                                    VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, %s, %s, %s, 'PENDING')
                                    """,
                                    (
                                        uuid4(),
                                        tenant_id,
                                        uid,
                                        pname,
                                        gen_id,
                                        v_del,
                                        Jsonb(
                                            {
                                                "deletion_request_id": str(deletion_request_id),
                                                "memory_unit_id": str(uid),
                                                "projection_name": pname,
                                                "generation_id": gen_id,
                                                "source_version": v_del,
                                            }
                                        ),
                                    ),
                                )

            del_consumer_pred = _consumer_sql_predicate("o", "DELETION_COORDINATOR", "DELETE")
            existing_outbox = conn.execute(
                f"""
                SELECT o.event_id
                FROM orbi_memory.memory_sync_outbox o
                WHERE o.tenant_id = %s
                  AND {del_consumer_pred}
                  AND o.payload ->> 'deletion_request_id' = %s
                  AND o.status IN ('PENDING', 'PROCESSING')
                ORDER BY o.event_seq ASC
                LIMIT 1
                """,
                (tenant_id, str(deletion_request_id)),
            ).fetchone()

            outbox_event_id: UUID | None = None
            if existing_outbox is not None:
                outbox_event_id = existing_outbox["event_id"]
            elif target_ids:
                outbox_event_id = uuid4()
                delete_payload: dict[str, Any] = {
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "deletion_dependency_manifest": req.deletion_dependency_manifest,
                }
                if exclude_candidate_id is not None:
                    delete_payload["exclude_candidate_id"] = str(exclude_candidate_id)
                primary_v_del = v_del_by_unit.get(target_ids[0], 1)
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id,
                        tenant_id,
                        memory_unit_id,
                        op_type,
                        target_consumer,
                        source_version,
                        payload,
                        status
                    )
                    VALUES (%s, %s, %s, 'DELETE', 'DELETION_COORDINATOR', %s, %s, 'PENDING')
                    """,
                    (
                        outbox_event_id,
                        tenant_id,
                        target_ids[0],
                        primary_v_del,
                        Jsonb(delete_payload),
                    ),
                )

            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_deletion_requests
                SET status = 'PENDING_PROPAGATION',
                    pg_lexical_done = TRUE,
                    propagation_sla_deadline_at = COALESCE(
                        propagation_sla_deadline_at,
                        clock_timestamp() + (%s::double precision * interval '1 second')
                    ),
                    last_error = NULL,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (self._deletion_propagation_sla_seconds, tenant_id, deletion_request_id),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_deletion_request(updated_row)

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                event_type="memory.deletion.pending_propagation",
                actor=actor,
                outcome=AuditOutcome.INFO,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "outbox_event_id": str(outbox_event_id) if outbox_event_id else None,
                    "content_hashes": req.deletion_dependency_manifest.get("content_hashes"),
                },
                conn=conn,
            )
            return updated, outbox_event_id

    def initiate_durable_deletion(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_memory_unit_ids: Sequence[UUID],
        idempotency_key: str | None = None,
        execute_inline: bool = True,
        max_attempts: int = 5,
        exclude_candidate_id: UUID | None = None,
    ) -> DeletionRequestRecord:
        """Run durable deletion Phases 1->2 (and optionally attempt inline Phase 3 propagation)."""
        corr_id = auth_ctx.correlation_id or uuid4()
        req = self.create_deletion_request(
            auth_ctx=auth_ctx,
            target_memory_unit_ids=target_memory_unit_ids,
            idempotency_key=idempotency_key,
        )
        if req.status == DeletionState.COMPLETED:
            return req

        req, outbox_event_id = self.advance_deletion_to_pending_propagation(
            tenant_id=auth_ctx.tenant_id,
            deletion_request_id=req.deletion_request_id,
            actor=auth_ctx.actor_principal,
            exclude_candidate_id=exclude_candidate_id,
            correlation_id=corr_id,
        )
        if execute_inline and outbox_event_id is not None:
            self.execute_deletion_outbox_event(
                tenant_id=auth_ctx.tenant_id,
                event_id=outbox_event_id,
                worker_id="inline:initiate_durable_deletion",
                actor=auth_ctx.actor_principal,
                max_attempts=max_attempts,
                correlation_id=corr_id,
            )
            refreshed = self.get_deletion_request(
                tenant_id=auth_ctx.tenant_id,
                deletion_request_id=req.deletion_request_id,
            )
            if refreshed is not None:
                return refreshed
        return req

    def execute_deletion_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        worker_id: str = "mod10-deletion-worker",
        actor: str = "system:memory_deletion_worker",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
    ) -> bool:
        """Claim and execute one ``DELETE`` outbox event with zero-retrievability verification."""
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()
        claimed = self._claim_single_outbox_event_tx(
            tenant_id=tenant_id,
            event_id=event_id,
            target_consumer="DELETION_COORDINATOR",
            legacy_op_type="DELETE",
            worker_id=worker_id,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
        )
        if claimed is None:
            return False

        outcome = self._execute_claimed_deletion_event(
            claimed=claimed,
            worker_id=worker_id,
            actor=actor,
            max_attempts=max_attempts,
            correlation_id=corr_id,
        )
        return outcome == "completed"

    def reconcile_pending_deletions(
        self,
        *,
        worker_id: str = "mod10-deletion-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        include_failed_reconciliation: bool = False,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> DeletionReconcileSummary:
        """Recover crashed ``REQUESTED`` deletions, run P1->P2 sweeps, claim P3/P4 ``DELETE`` rows, and optionally retry failed reconciliations."""
        corr_id = correlation_id or uuid4()
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        advanced_from_requested = 0
        tenant_filter = "AND tenant_id = %s" if tenant_id is not None else ""

        # 1. Recover any deletions stuck in REQUESTED (crash between Phase 1 and Phase 2).
        with self._pools.memory_connection() as conn:
            req_params: list[Any] = []
            if tenant_id is not None:
                req_params.append(tenant_id)
            req_params.append(int(batch_size))
            requested_rows = conn.execute(
                f"""
                SELECT tenant_id, deletion_request_id
                FROM orbi_memory.memory_deletion_requests
                WHERE status = 'REQUESTED'
                  {tenant_filter}
                ORDER BY created_at ASC
                LIMIT %s
                """,
                tuple(req_params),
            ).fetchall()
        for rrow in requested_rows:
            self.advance_deletion_to_pending_propagation(
                tenant_id=rrow["tenant_id"],
                deletion_request_id=rrow["deletion_request_id"],
                actor=f"system:{worker_id}",
                correlation_id=corr_id,
            )
            advanced_from_requested += 1

        # 2. Optionally requeue FAILED_REQUIRES_RECONCILIATION rows from their persisted manifest
        # (preserving frozen v_del and deduplicating live GRAPH_DELETE rows).
        if include_failed_reconciliation:
            with self._pools.memory_connection() as conn:
                fail_params: list[Any] = []
                if tenant_id is not None:
                    fail_params.append(tenant_id)
                fail_params.append(int(batch_size))
                failed_rows = conn.execute(
                    f"""
                    SELECT tenant_id, deletion_request_id
                    FROM orbi_memory.memory_deletion_requests
                    WHERE status = 'FAILED_REQUIRES_RECONCILIATION'
                      {tenant_filter}
                    ORDER BY updated_at ASC
                    LIMIT %s
                    """,
                    tuple(fail_params),
                ).fetchall()
            for frow in failed_rows:
                self.advance_deletion_to_pending_propagation(
                    tenant_id=frow["tenant_id"],
                    deletion_request_id=frow["deletion_request_id"],
                    actor=f"system:{worker_id}",
                    correlation_id=corr_id,
                )

        # 3. Deterministic Two-TX P1 -> P2 sweep BEFORE claiming P3/P4 DELETE rows.
        swept_cancelled, swept_dead_lettered = self._sweep_cancelled_and_exhausted_outbox_rows(
            target_consumer="DELETION_COORDINATOR",
            legacy_op_type="DELETE",
            max_attempts=max_attempts,
            batch_size=batch_size,
            actor=f"system:{worker_id}",
            correlation_id=corr_id,
            tenant_id=tenant_id,
        )

        # 4. Claim P3 (expired reclaimable PROCESSING) ahead of P4 (due PENDING) via
        # PostgreSQL-safe advisory-fenced batch claim (at most 1 active lease per unit).
        claimed_rows = self._claim_outbox_batch_tx(
            target_consumer="DELETION_COORDINATOR",
            legacy_op_type="DELETE",
            worker_id=worker_id,
            batch_size=batch_size,
            lease_ttl_seconds=float(lease_ttl_seconds),
            max_attempts=max_attempts,
            ignore_backoff=ignore_backoff,
            tenant_id=tenant_id,
        )

        completed = 0
        retried = 0
        failed_reconciliation = swept_dead_lettered
        deferred_for_active_acl = 0
        deferred_for_projection_lag = 0
        for claimed in claimed_rows:
            outcome = self._execute_claimed_deletion_event(
                claimed=claimed,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                max_attempts=max_attempts,
                correlation_id=corr_id,
            )
            if outcome == "completed":
                completed += 1
            elif outcome == "deferred_active_acl":
                deferred_for_active_acl += 1
            elif outcome == "deferred_projection_lag":
                deferred_for_projection_lag += 1
            elif outcome == "failed_reconciliation":
                failed_reconciliation += 1
            elif outcome == "retried":
                retried += 1

        return DeletionReconcileSummary(
            advanced_from_requested=advanced_from_requested,
            claimed=len(claimed_rows),
            completed=completed,
            retried=retried,
            failed_reconciliation=failed_reconciliation,
            deferred_for_active_acl=deferred_for_active_acl,
            deferred_for_projection_lag=deferred_for_projection_lag,
            swept_cancelled=swept_cancelled,
            swept_dead_lettered=swept_dead_lettered,
        )

    def _verify_zero_retrievability(
        self,
        *,
        tenant_id: UUID,
        target_ids: Sequence[UUID],
        requested_by_user_id: UUID,
        requested_by_principal: str,
        correlation_id: UUID,
        deletion_request_id: UUID | None = None,
    ) -> tuple[frozenset[tuple[str, int]], dict[UUID, int]]:
        """DOC-HLD-001 §6 Step 7 + M6.7 Stage 4: 3-phase PG + live adapter + OpenFGA zero-retrievability gate.

        - Phase A (short PG TX): asserts scrubbed tombstones, zero PG graph facts/embeddings/non-DELETE
          outbox rows, bitemporal zero-retrievability, and complete 5-source projection barrier.
        - Phase B (zero DB locks): independently calls ``adapter.verify_unit_sources_absent`` with
          frozen ``v_del`` tombstone requirements for every Mechanism-A generation, failing closed on
          missing adapters, outages, or contradictory/unfenced reports, then verifies zero OpenFGA tuples.
        Returns ``(live_verified_mechanism_a_pairs, v_del_by_unit)`` for Phase C locked revalidation.
        """
        if not target_ids:
            return frozenset(), {}
        unique_targets = list(dict.fromkeys(target_ids))
        mechanism_a_pairs: tuple[tuple[str, int], ...] = ()
        v_del_by_unit: dict[UUID, int] = {}

        # Phase A: Short PostgreSQL verification TX (commits BEFORE any external adapter/OpenFGA I/O!).
        with self._pools.memory_connection() as conn:
            unit_rows = conn.execute(
                """
                SELECT memory_unit_id,
                       deletion_state,
                       deletion_request_id,
                       source_version,
                       content,
                       summary,
                       source_provenance,
                       cardinality(subject_entity_ids) AS subject_count,
                       search_tsv::text AS search_tsv_text,
                       recorded_from
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchall()
            if len(unit_rows) != len(unique_targets):
                found = {r["memory_unit_id"] for r in unit_rows}
                missing = [str(m) for m in unique_targets if m not in found]
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: missing tombstone rows {missing}"
                )

            resolved_deletion_request_id = deletion_request_id
            if resolved_deletion_request_id is None:
                req_ids = {
                    r["deletion_request_id"]
                    for r in unit_rows
                    if r.get("deletion_request_id") is not None
                }
                if len(req_ids) == 1:
                    resolved_deletion_request_id = next(iter(req_ids))

            bad_units: list[str] = []
            recorded_timestamps: list[datetime] = []
            for row in unit_rows:
                v_del_by_unit[row["memory_unit_id"]] = int(row["source_version"])
                tsv_text = str(row["search_tsv_text"] or "").strip()
                if (
                    row["deletion_state"] == DeletionState.ACTIVE.value
                    or row["content"] is not None
                    or row["summary"] is not None
                    or row["source_provenance"] is not None
                    or int(row["subject_count"] or 0) > 0
                    or bool(tsv_text)
                ):
                    bad_units.append(str(row["memory_unit_id"]))
                rec_ts = row.get("recorded_from")
                if isinstance(rec_ts, datetime) and rec_ts not in recorded_timestamps:
                    recorded_timestamps.append(rec_ts)
            if bad_units:
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: unscrubbed units {bad_units}"
                )

            rem_assertions_cnt, rem_edge_sources_cnt = (
                self._graph_fact_store.verify_unit_facts_absent(
                    conn,
                    tenant_id=tenant_id,
                    memory_unit_ids=unique_targets,
                )
            )
            rem_embeddings = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            rem_non_delete_outbox = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND op_type NOT IN ('DELETE', 'GRAPH_DELETE')
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            if rem_assertions_cnt > 0 or rem_edge_sources_cnt > 0:
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: residual graph assertions or edge sources remain"
                )
            if rem_embeddings and int(rem_embeddings["cnt"]) > 0:
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: residual memory_embeddings rows remain"
                )
            if rem_non_delete_outbox and int(rem_non_delete_outbox["cnt"]) > 0:
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: pending non-DELETE outbox events remain"
                )

            # Verify zero retrievability across CURRENT, HISTORICAL, RANGE, and system-time as_of_recorded_ts.
            now_utc = datetime.now(timezone.utc)
            temporal_checks: list[tuple[str, TemporalConstraint]] = [
                ("CURRENT", TemporalConstraint(mode=TemporalQueryMode.CURRENT)),
                ("HISTORICAL", TemporalConstraint(mode=TemporalQueryMode.HISTORICAL)),
                ("RANGE", TemporalConstraint(mode=TemporalQueryMode.RANGE)),
            ]
            for rec_ts in recorded_timestamps:
                temporal_checks.append(
                    (
                        f"HISTORICAL(as_of_recorded_ts={rec_ts.isoformat()})",
                        TemporalConstraint(
                            mode=TemporalQueryMode.HISTORICAL,
                            as_of_recorded_ts=rec_ts,
                        ),
                    )
                )
            for label, constraint in temporal_checks:
                bt_clauses, bt_params, _ = build_bitemporal_sql_predicate(
                    constraint,
                    now_utc=now_utc,
                    table_alias="u",
                )
                surviving = conn.execute(
                    f"""
                    SELECT u.memory_unit_id
                    FROM orbi_memory.memory_units u
                    WHERE u.tenant_id = %s
                      AND u.memory_unit_id = ANY(%s)
                      AND {" AND ".join(bt_clauses)}
                    """,
                    (tenant_id, unique_targets, *bt_params),
                ).fetchall()
                if surviving:
                    raise MemoryDeletionError(
                        f"Zero-retrievability verification failed under {label}: "
                        f"{[str(r['memory_unit_id']) for r in surviving]}"
                    )

            # Complete 5-source derived graph projection deletion barrier (v9 §2.3 + Stage 4).
            barrier = self._assert_deletion_projection_barrier_satisfied(
                conn,
                tenant_id=tenant_id,
                deletion_request_id=resolved_deletion_request_id,
                target_unit_ids=unique_targets,
            )
            mechanism_a_pairs = barrier["mechanism_a_pairs"]

        # Phase B: Independent live derived-projection cross-check — ZERO DB locks held!
        # Strict fail-closed (G.4): every Mechanism-A generation MUST have a registered live adapter
        # and pass full identity + count + resurrection-fence (tombstone >= v_del or seal) validation.
        live_verified: set[tuple[str, int]] = set()
        for pname, gen_id in mechanism_a_pairs:
            adapter = self._derived_projection_adapters.get(pname)
            if adapter is None:
                raise MemoryDeletionDerivedTargetPendingError(
                    f"No live derived graph adapter registered to independently cross-check ({pname!r}, gen={gen_id})"
                )
            try:
                report = adapter.verify_unit_sources_absent(
                    projection_name=pname,
                    generation_id=gen_id,
                    tenant_id=tenant_id,
                    memory_unit_ids=unique_targets,
                    required_tombstone_versions=v_del_by_unit,
                    timeout_seconds=self._projection_verify_timeout_seconds,
                )
            except Exception as exc:
                raise MemoryDeletionDerivedTargetPendingError(
                    f"Live derived graph absence verification unavailable for ({pname!r}, gen={gen_id}): "
                    f"{type(exc).__name__}"
                ) from exc

            ok, err_reason = validate_projection_absence_report(
                report,
                expected_projection_name=pname,
                expected_generation_id=gen_id,
                expected_tenant_id=tenant_id,
                expected_unit_ids=unique_targets,
                required_tombstone_versions=v_del_by_unit,
            )
            if not ok:
                sanitized_reason = sanitize_projection_diagnostic_text(
                    err_reason or "ADAPTER_CONFLICT: live verification mismatch"
                )
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    event_type="memory.deletion.live_verification_mismatch",
                    actor=requested_by_principal,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "deletion_request_id": (
                            str(resolved_deletion_request_id)
                            if resolved_deletion_request_id is not None
                            else None
                        ),
                        "projection_name": pname,
                        "generation_id": gen_id,
                        "target_unit_count": len(unique_targets),
                        "reason": sanitized_reason,
                    },
                )
                raise MemoryProjectionLiveVerificationMismatchError(
                    f"Independent live verification contradicted VERIFIED_ABSENT for "
                    f"({pname!r}, gen={gen_id}): {sanitized_reason}"
                )
            live_verified.add((pname, gen_id))

        for mid in unique_targets:
            surviving_tuples = self._authz_service.read_object_tuples(
                obj=format_ref("memory_unit", mid),
                timeout_seconds=self._openfga_acl_write_timeout_seconds,
            )
            if surviving_tuples:
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: OpenFGA tuples remain on memory_unit:{mid}"
                )

        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=MemoryAuthContext(
                tenant_id=tenant_id,
                actor_user_id=requested_by_user_id,
                actor_principal=requested_by_principal,
                correlation_id=correlation_id,
            ),
            candidate_ids=unique_targets,
            active_belief_only=False,
        )
        if gate.failed_closed:
            raise MemoryDeletionError(
                f"Zero-retrievability verification failed closed: {gate.reason}"
            )
        if gate.authorized_ids:
            raise MemoryDeletionError(
                f"Zero-retrievability verification failed: BranchAuthzFilter still authorized {gate.authorized_ids}"
            )
        return frozenset(live_verified), dict(v_del_by_unit)

    def _execute_claimed_deletion_event(
        self,
        *,
        claimed: Mapping[str, Any],
        worker_id: str,
        actor: str,
        max_attempts: int,
        correlation_id: UUID,
    ) -> str:
        """Execute a claimed ``DELETE`` outbox event with active ACL lease quiescing, fencing, and R1 guard.

        Returns one of ``'completed'``, ``'deferred_active_acl'``, ``'stale_lease'``,
        ``'cancelled'``, ``'retried'``, or ``'failed_reconciliation'``.
        """
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        lease_token: UUID = claimed["lease_token"]
        payload = dict(claimed["payload"] or {})
        raw_req_id = payload.get("deletion_request_id")
        deletion_request_id: UUID | None = None
        malformed_error: str | None = None
        if not raw_req_id:
            malformed_error = (
                "MemoryDeletionError: Missing deletion_request_id in DELETE outbox payload"
            )
        else:
            try:
                deletion_request_id = UUID(str(raw_req_id))
            except (ValueError, TypeError):
                malformed_error = (
                    "MemoryDeletionError: Malformed deletion_request_id in DELETE outbox payload"
                )

        if malformed_error is not None or deletion_request_id is None:
            with self._pools.memory_connection() as conn:
                # Canonical order: Level 2 memory_units -> Level 7 memory_sync_outbox
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, memory_unit_id),
                ).fetchone()
                locked_outbox = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    locked_outbox is None
                    or locked_outbox["status"] != "PROCESSING"
                    or locked_outbox["lease_token"] != lease_token
                    or locked_outbox["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"
                if bool(locked_outbox["cancel_requested"]):
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = COALESCE(processed_at, now()),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "cancelled"
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'DEAD_LETTERED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (malformed_error or "MemoryDeletionError: Invalid deletion_request_id", tenant_id, event_id),
                )
            return "failed_reconciliation"

        try:
            req = self.get_deletion_request(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
            )
            if req is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")

            target_ids = sorted(dict.fromkeys(req.target_memory_unit_ids))

            # Active ACL lease quiescence gate (v9 §2.2 & §4.3):
            # If any target unit currently has an unexpired PROCESSING ACL outbox lease,
            # lock in canonical order (Level 2 memory_units ASC -> Level 7 memory_sync_outbox ASC),
            # reverify both the active ACL lease and our DELETE lease, ensure cancel_requested=TRUE
            # is set, and defer this DELETE event WITHOUT burning a deletion retry attempt.
            if target_ids:
                acl_consumer_pred = _consumer_sql_predicate("o", "ACL", "ACL_UPDATE")
                with self._pools.memory_connection() as conn:
                    active_acl_probe = conn.execute(
                        f"""
                        SELECT o.event_id
                        FROM orbi_memory.memory_sync_outbox o
                        WHERE o.tenant_id = %s
                          AND o.memory_unit_id = ANY(%s)
                          AND {acl_consumer_pred}
                          AND o.status = 'PROCESSING'
                          AND o.locked_until IS NOT NULL
                          AND o.locked_until > now()
                        ORDER BY o.event_id ASC
                        """,
                        (tenant_id, target_ids),
                    ).fetchall()
                if active_acl_probe:
                    with self._pools.memory_connection() as conn:
                        # Canonical Level 2: lock target memory_units ASC
                        conn.execute(
                            """
                            SELECT memory_unit_id
                            FROM orbi_memory.memory_units
                            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                            ORDER BY memory_unit_id ASC
                            FOR UPDATE
                            """,
                            (tenant_id, target_ids),
                        ).fetchall()
                        # Re-discover candidate active ACL rows + our DELETE row, then lock
                        # ALL of them together in canonical Level 7 ORDER BY event_id ASC.
                        current_acl_rows = conn.execute(
                            f"""
                            SELECT o.event_id
                            FROM orbi_memory.memory_sync_outbox o
                            WHERE o.tenant_id = %s
                              AND o.memory_unit_id = ANY(%s)
                              AND {acl_consumer_pred}
                              AND o.status = 'PROCESSING'
                              AND o.locked_until IS NOT NULL
                              AND o.locked_until > now()
                            ORDER BY o.event_id ASC
                            """,
                            (tenant_id, target_ids),
                        ).fetchall()
                        lock_event_ids = sorted(
                            {event_id, *(r["event_id"] for r in current_acl_rows)}
                        )
                        locked_rows = conn.execute(
                            """
                            SELECT event_id,
                                   status,
                                   lease_token,
                                   claimed_by_worker_id,
                                   locked_until,
                                   (locked_until IS NOT NULL AND locked_until > now()) AS is_unexpired
                            FROM orbi_memory.memory_sync_outbox
                            WHERE tenant_id = %s
                              AND event_id = ANY(%s)
                            ORDER BY event_id ASC
                            FOR UPDATE
                            """,
                            (tenant_id, lock_event_ids),
                        ).fetchall()
                        locked_by_id = {r["event_id"]: r for r in locked_rows}
                        del_locked = locked_by_id.get(event_id)
                        if (
                            del_locked is None
                            or del_locked["status"] != "PROCESSING"
                            or del_locked["lease_token"] != lease_token
                            or del_locked["claimed_by_worker_id"] != worker_id
                        ):
                            return "stale_lease"
                        still_active_acl_ids = [
                            eid
                            for eid in lock_event_ids
                            if eid != event_id
                            and eid in locked_by_id
                            and locked_by_id[eid]["status"] == "PROCESSING"
                            and bool(locked_by_id[eid]["is_unexpired"])
                        ]
                        if still_active_acl_ids:
                            conn.execute(
                                """
                                UPDATE orbi_memory.memory_sync_outbox
                                SET cancel_requested = TRUE,
                                    cancel_requested_at = COALESCE(cancel_requested_at, now()),
                                    updated_at = now()
                                WHERE tenant_id = %s
                                  AND event_id = ANY(%s)
                                """,
                                (tenant_id, still_active_acl_ids),
                            )
                            conn.execute(
                                """
                                UPDATE orbi_memory.memory_sync_outbox
                                SET status = 'PENDING',
                                    deferral_count = deferral_count + 1,
                                    lease_token = NULL,
                                    claimed_by_worker_id = NULL,
                                    locked_until = NULL,
                                    next_attempt_at = now() + interval '1 second',
                                    updated_at = now()
                                WHERE tenant_id = %s
                                  AND event_id = %s
                                """,
                                (tenant_id, event_id),
                            )
                            return "deferred_active_acl"

            # Prune PG authoritative graph facts + embeddings, revoke OpenFGA tuples, and verify barrier.
            self._prune_graph_and_openfga_for_request(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                actor=actor,
                correlation_id=correlation_id,
            )
            live_verified_mech_a, verified_v_del = self._verify_zero_retrievability(
                tenant_id=tenant_id,
                target_ids=req.target_memory_unit_ids,
                requested_by_user_id=req.requested_by_user_id,
                requested_by_principal=req.requested_by_principal,
                correlation_id=correlation_id,
                deletion_request_id=deletion_request_id,
            )
            if self._on_after_live_verification_before_finalize is not None:
                self._on_after_live_verification_before_finalize()
            # Mark outbox row PROCESSED and finalize COMPLETED state + redacted audit under canonical locks.
            raw_exclude = payload.get("exclude_candidate_id")
            exclude_cand_id = UUID(str(raw_exclude)) if raw_exclude else None
            completed_req = self._finalize_completed_deletion(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                event_id=event_id,
                exclude_candidate_id=exclude_cand_id,
                correlation_id=correlation_id,
                lease_token=lease_token,
                worker_id=worker_id,
                live_verified_mechanism_a=live_verified_mech_a,
                verified_v_del_by_unit=verified_v_del,
            )
            if completed_req is None:
                return "stale_lease"
            return "completed"
        except MemoryDeletionDerivedTargetPendingError as lag_exc:
            # G.3: Expected derived-projection lag uses bounded deferral (incrementing deferral_count
            # without decrementing attempt_count or consuming hard-failure retry budget) + durable SLA.
            lag_err_text = sanitize_projection_diagnostic_text(
                f"{type(lag_exc).__name__}: {str(lag_exc)[:220]}"
            )
            with self._pools.memory_connection() as conn:
                req_row = conn.execute(
                    f"""
                    SELECT {_DELETION_REQUEST_COLUMNS}
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, deletion_request_id),
                ).fetchone()
                t_ids = (
                    sorted(dict.fromkeys(req_row["target_memory_unit_ids"] or ()))
                    if req_row is not None
                    else []
                )
                if t_ids:
                    conn.execute(
                        """
                        SELECT memory_unit_id
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                        ORDER BY memory_unit_id ASC
                        FOR UPDATE
                        """,
                        (tenant_id, t_ids),
                    ).fetchall()
                locked_outbox = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id, attempt_count, deferral_count, cancel_requested
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    locked_outbox is None
                    or locked_outbox["status"] != "PROCESSING"
                    or locked_outbox["lease_token"] != lease_token
                    or locked_outbox["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"
                if (
                    req_row is not None
                    and str(req_row["status"]) == DeletionState.COMPLETED.value
                ):
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = COALESCE(processed_at, now()),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "completed"
                if bool(locked_outbox["cancel_requested"]):
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = COALESCE(processed_at, now()),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "cancelled"

                new_deferral_count = int(locked_outbox.get("deferral_count") or 0) + 1
                backoff_seconds = min(
                    self._deletion_projection_deferral_max_backoff_seconds,
                    float(2 * (2 ** min(new_deferral_count - 1, 4))),
                )
                now_row = conn.execute("SELECT clock_timestamp() AS db_now").fetchone()
                assert now_row is not None
                db_now: datetime = now_row["db_now"]
                sla_deadline = req_row.get("propagation_sla_deadline_at") if req_row is not None else None
                sla_exceeded = sla_deadline is not None and db_now > sla_deadline

                # Always keep DELETE outbox row PENDING (recoverable/retryable, never DEAD_LETTERED for lag).
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PENDING',
                        deferral_count = deferral_count + 1,
                        next_attempt_at = clock_timestamp() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = clock_timestamp()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (backoff_seconds, lag_err_text, tenant_id, event_id),
                )
                if req_row is not None:
                    prev_req_status = str(req_row["status"])
                    if sla_exceeded:
                        sla_err = sanitize_projection_diagnostic_text(
                            f"[PROJECTION_SLA_EXCEEDED] {lag_err_text}"
                        )
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_deletion_requests
                            SET status = 'FAILED_REQUIRES_RECONCILIATION',
                                last_error = %s,
                                updated_at = clock_timestamp()
                            WHERE tenant_id = %s
                              AND deletion_request_id = %s
                              AND status != 'COMPLETED'
                            """,
                            (sla_err, tenant_id, deletion_request_id),
                        )
                        if prev_req_status != DeletionState.FAILED_REQUIRES_RECONCILIATION.value:
                            self._audit_service.record_event(
                                correlation_id=correlation_id,
                                tenant_id=tenant_id,
                                event_type="memory.deletion.projection_sla_exceeded",
                                actor=actor,
                                outcome=AuditOutcome.FAILURE,
                                details={
                                    "deletion_request_id": str(deletion_request_id),
                                    "event_id": str(event_id),
                                    "deferral_count": new_deferral_count,
                                    "sla_deadline_at": sla_deadline.isoformat(),
                                    "reason": sla_err,
                                },
                                conn=conn,
                                created_at=db_now,
                            )
                    else:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_deletion_requests
                            SET last_error = %s,
                                updated_at = clock_timestamp()
                            WHERE tenant_id = %s
                              AND deletion_request_id = %s
                              AND status != 'COMPLETED'
                            """,
                            (lag_err_text, tenant_id, deletion_request_id),
                        )
            return "deferred_projection_lag"
        except Exception as exc:
            # Strictly error class/summary only — never embed memory plaintext.
            err_text = f"{type(exc).__name__}: {str(exc)[:240]}"

            # Canonical lock order for Failure TX:
            # Level 1 memory_deletion_requests FOR UPDATE
            # -> Level 2 memory_units ORDER BY memory_unit_id ASC FOR UPDATE
            # -> Level 7 memory_sync_outbox FOR UPDATE (fenced by lease_token + worker_id + R1 COMPLETED guard).
            with self._pools.memory_connection() as conn:
                req_row = conn.execute(
                    f"""
                    SELECT {_DELETION_REQUEST_COLUMNS}
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, deletion_request_id),
                ).fetchone()
                t_ids = (
                    sorted(dict.fromkeys(req_row["target_memory_unit_ids"] or ()))
                    if req_row is not None
                    else []
                )
                if t_ids:
                    conn.execute(
                        """
                        SELECT memory_unit_id
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                        ORDER BY memory_unit_id ASC
                        FOR UPDATE
                        """,
                        (tenant_id, t_ids),
                    ).fetchall()

                locked_outbox = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id, attempt_count, deferral_count, cancel_requested
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    locked_outbox is None
                    or locked_outbox["status"] != "PROCESSING"
                    or locked_outbox["lease_token"] != lease_token
                    or locked_outbox["claimed_by_worker_id"] != worker_id
                ):
                    return "stale_lease"

                # R1 guard: NEVER regress a COMPLETED deletion request!
                if (
                    req_row is not None
                    and str(req_row["status"]) == DeletionState.COMPLETED.value
                ):
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = COALESCE(processed_at, now()),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "completed"

                if bool(locked_outbox["cancel_requested"]):
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'CANCELLED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            processed_at = COALESCE(processed_at, now()),
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (tenant_id, event_id),
                    )
                    return "cancelled"

                current_attempt = int(locked_outbox["attempt_count"])
                current_deferrals = int(locked_outbox.get("deferral_count") or 0)
                effective_hard_attempts = max(0, current_attempt - current_deferrals)
                exhausted = effective_hard_attempts >= max_attempts
                new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
                backoff_seconds = min(60.0, float(2 ** min(effective_hard_attempts, 6)))

                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = %s,
                        next_attempt_at = now() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (new_outbox_status, backoff_seconds, err_text, tenant_id, event_id),
                )
                already_failed_reconcile = (
                    req_row is not None
                    and str(req_row["status"]) == DeletionState.FAILED_REQUIRES_RECONCILIATION.value
                )
                updated_req = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_deletion_requests
                    SET status = %s,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND deletion_request_id = %s
                      AND status != 'COMPLETED'
                    RETURNING {_DELETION_REQUEST_COLUMNS}
                    """,
                    (
                        (
                            DeletionState.FAILED_REQUIRES_RECONCILIATION.value
                            if (exhausted or already_failed_reconcile)
                            else DeletionState.PENDING_PROPAGATION.value
                        ),
                        err_text,
                        tenant_id,
                        deletion_request_id,
                    ),
                ).fetchone()
                if exhausted and updated_req is not None:
                    if t_ids:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_units
                            SET deletion_state = 'FAILED_REQUIRES_RECONCILIATION',
                                sync_state = 'FAILED_DLQ',
                                updated_at = now()
                            WHERE tenant_id = %s
                              AND memory_unit_id = ANY(%s)
                              AND deletion_state != 'COMPLETED'
                            """,
                            (tenant_id, t_ids),
                        )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.deletion.failed_reconciliation",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "deletion_request_id": str(deletion_request_id),
                            "event_id": str(event_id),
                            "target_memory_unit_ids": [str(m) for m in t_ids],
                            "attempt_count": current_attempt,
                            "error_type": type(exc).__name__,
                        },
                        conn=conn,
                    )

            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.deletion.propagation_failed",
                f"Deletion propagation failed ({new_outbox_status})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "deletion_request_id": str(deletion_request_id),
                    "event_id": str(event_id),
                    "worker_id": worker_id,
                    "attempt_count": current_attempt,
                    "status": new_outbox_status,
                    "error_type": type(exc).__name__,
                },
            )
            return "failed_reconciliation" if exhausted else "retried"

    def _prune_graph_and_openfga_for_request(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str,
        correlation_id: UUID,
    ) -> dict[str, int]:
        """Idempotently prune PG authoritative graph facts & embeddings and remove OpenFGA tuples.

        Sets ``pg_graph_done = TRUE`` after PG pruning while keeping ``graph_recomputed_done = FALSE``
        until the full derived projection barrier passes in ``_finalize_completed_deletion``.
        """
        with self._pools.memory_connection() as conn:
            # Canonical Level 1: memory_deletion_requests FOR UPDATE
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
            req = _row_to_deletion_request(req_row)

            target_ids = sorted(dict.fromkeys(req.target_memory_unit_ids))
            pruned_edge_sources = 0
            pruned_assertions = 0
            pruned_orphan_edges = 0
            pruned_orphan_entities = 0

            if target_ids:
                # Canonical Level 2: memory_units ORDER BY memory_unit_id ASC FOR UPDATE
                conn.execute(
                    """
                    SELECT memory_unit_id
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    ORDER BY memory_unit_id ASC
                    FOR UPDATE
                    """,
                    (tenant_id, target_ids),
                ).fetchall()

                manifest_entity_ids = [
                    str(raw_eid)
                    for raw_eid in (req.deletion_dependency_manifest.get("graph_entity_ids") or ())
                ]
                manifest_edge_ids: list[UUID] = []
                for raw_edge in req.deletion_dependency_manifest.get("graph_edge_ids") or ():
                    try:
                        manifest_edge_ids.append(UUID(str(raw_edge)))
                    except ValueError:
                        pass

                # Canonical Level 3: authoritative PG graph tables + embeddings
                prune_res = self._graph_fact_store.prune_unit_facts(
                    conn,
                    tenant_id=tenant_id,
                    memory_unit_ids=target_ids,
                    manifest_entity_ids=manifest_entity_ids,
                    manifest_edge_ids=manifest_edge_ids,
                )
                pruned_edge_sources = prune_res.deleted_edge_sources
                pruned_assertions = prune_res.deleted_assertions
                pruned_orphan_edges = prune_res.deleted_orphan_edges
                pruned_orphan_entities = prune_res.deleted_orphan_entities

                conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                )

                # Canonical Level 7: cancel PENDING and expired PROCESSING non-DELETE/non-GRAPH_DELETE
                # outbox rows (so expired leases from crashed workers cannot block deletion verification
                # or burn deletion attempts), and mark unexpired PROCESSING rows cancel_requested=TRUE.
                conn.execute(
                    """
                    WITH locked AS (
                        SELECT event_id
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND op_type NOT IN ('DELETE', 'GRAPH_DELETE')
                          AND (
                              status = 'PENDING'
                              OR (status = 'PROCESSING' AND (locked_until IS NULL OR locked_until <= now()))
                          )
                        ORDER BY event_id ASC
                        FOR UPDATE
                    )
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET status = 'CANCELLED',
                        cancel_requested = TRUE,
                        cancel_requested_at = COALESCE(o.cancel_requested_at, now()),
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        processed_at = COALESCE(o.processed_at, now()),
                        updated_at = now()
                    FROM locked
                    WHERE o.event_id = locked.event_id
                    """,
                    (tenant_id, target_ids),
                )
                conn.execute(
                    """
                    WITH locked AS (
                        SELECT event_id
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND op_type NOT IN ('DELETE', 'GRAPH_DELETE')
                          AND status = 'PROCESSING'
                          AND locked_until IS NOT NULL
                          AND locked_until > now()
                        ORDER BY event_id ASC
                        FOR UPDATE
                    )
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET cancel_requested = TRUE,
                        cancel_requested_at = COALESCE(o.cancel_requested_at, now()),
                        updated_at = now()
                    FROM locked
                    WHERE o.event_id = locked.event_id
                    """,
                    (tenant_id, target_ids),
                )

            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_requests
                SET pg_lexical_done = TRUE,
                    vector_done = TRUE,
                    pg_graph_done = TRUE,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            )

        # OpenFGA tuple removal outside DB transaction (idempotent & bounded timeout).
        tuples_to_delete: list[TupleKey] = []
        for raw_tk in req.deletion_dependency_manifest.get("openfga_tuple_keys") or ():
            if isinstance(raw_tk, Mapping):
                tuples_to_delete.append(
                    TupleKey(
                        user=str(raw_tk["user"]),
                        relation=str(raw_tk["relation"]),
                        object=str(raw_tk["object"]),
                    )
                )
        for mid in req.target_memory_unit_ids:
            tuples_to_delete.extend(
                self._authz_service.read_object_tuples(
                    obj=format_ref("memory_unit", mid),
                    timeout_seconds=self._openfga_acl_write_timeout_seconds,
                )
            )
        if tuples_to_delete:
            self._authz_service.delete_entity_tuples(
                deletes=tuples_to_delete,
                actor=actor,
                correlation_id=correlation_id,
                timeout_seconds=self._openfga_acl_write_timeout_seconds,
            )

        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_requests
                SET openfga_done = TRUE,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            )

        return {
            "pruned_edge_sources": pruned_edge_sources,
            "pruned_assertions": pruned_assertions,
            "pruned_orphan_edges": pruned_orphan_edges,
            "pruned_orphan_entities": pruned_orphan_entities,
        }

    def has_tombstoned_content_hash(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        content_hash: str,
        canonical_content_hash: str | None = None,
    ) -> UUID | None:
        """Return a tombstoned ``memory_unit_id`` matching exact or canonical hash for ``(tenant_id, user_id)``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND created_by_user_id = %s
                  AND content_hash = %s
                  AND deletion_state != 'ACTIVE'
                ORDER BY deleted_at DESC NULLS LAST, updated_at DESC
                LIMIT 1
                """,
                (tenant_id, user_id, content_hash),
            ).fetchone()
            if row is not None:
                return row["memory_unit_id"]
            if canonical_content_hash:
                req_row = conn.execute(
                    """
                    SELECT kv.key AS matched_unit_id
                    FROM orbi_memory.memory_deletion_requests r
                    CROSS JOIN LATERAL jsonb_each_text(
                        COALESCE(r.deletion_dependency_manifest -> 'canonical_content_hashes', '{}'::jsonb)
                    ) AS kv
                    WHERE r.tenant_id = %s
                      AND r.requested_by_user_id = %s
                      AND r.status != 'FAILED_REQUIRES_RECONCILIATION'
                      AND kv.value = %s
                    ORDER BY r.updated_at DESC
                    LIMIT 1
                    """,
                    (tenant_id, user_id, canonical_content_hash),
                ).fetchone()
                if req_row is not None and req_row.get("matched_unit_id"):
                    try:
                        return UUID(str(req_row["matched_unit_id"]))
                    except ValueError:
                        return None
            return None

    def _finalize_completed_deletion(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        event_id: UUID | None,
        exclude_candidate_id: UUID | None = None,
        correlation_id: UUID,
        lease_token: UUID | None = None,
        worker_id: str | None = None,
        live_verified_mechanism_a: frozenset[tuple[str, int]] | None = None,
        verified_v_del_by_unit: Mapping[UUID, int] | None = None,
    ) -> DeletionRequestRecord | None:
        """Atomically re-verify the 5-source projection barrier under canonical locks (1 -> 2 -> 3.5 -> 4 -> 5-7) and finalize ``COMPLETED``."""
        with self._pools.memory_connection() as conn:
            # Canonical Level 1: memory_deletion_requests FOR UPDATE
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert req_row is not None
            req = _row_to_deletion_request(req_row)
            if req.status == DeletionState.COMPLETED:
                return req

            target_ids = sorted(dict.fromkeys(req.target_memory_unit_ids))
            raw_manifest_hashes = req.deletion_dependency_manifest.get("content_hashes")
            deleted_hashes: set[str] = set()
            if isinstance(raw_manifest_hashes, Mapping):
                deleted_hashes.update(
                    str(v) for v in raw_manifest_hashes.values() if isinstance(v, str) and v.strip()
                )
            elif isinstance(raw_manifest_hashes, list):
                deleted_hashes.update(
                    str(h) for h in raw_manifest_hashes if isinstance(h, str) and h.strip()
                )
            raw_canon_hashes = req.deletion_dependency_manifest.get("canonical_content_hashes")
            deleted_canonical_hashes: set[str] = set()
            if isinstance(raw_canon_hashes, Mapping):
                deleted_canonical_hashes.update(
                    str(v) for v in raw_canon_hashes.values() if isinstance(v, str) and v.strip()
                )

            locked_v_del_by_unit: dict[UUID, int] = {}
            if target_ids:
                # Canonical Level 2: memory_units ORDER BY memory_unit_id ASC FOR UPDATE
                hash_rows = conn.execute(
                    """
                    SELECT memory_unit_id, content_hash, source_version
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    ORDER BY memory_unit_id ASC
                    FOR UPDATE
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                for hrow in hash_rows:
                    locked_v_del_by_unit[hrow["memory_unit_id"]] = int(hrow["source_version"])
                    if hrow.get("content_hash"):
                        deleted_hashes.add(str(hrow["content_hash"]))

            # Canonical Level 3.5: shared registry membership advisory lock
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            if self._on_before_finalization_target_lock is not None:
                self._on_before_finalization_target_lock()

            # Canonical Level 4: lock ALL projection targets ORDER BY projection_name ASC FOR SHARE
            locked_targets = conn.execute(
                """
                SELECT projection_name,
                       projection_kind,
                       backend_type,
                       status,
                       active_generation_id,
                       serving_generation_id,
                       decommissioned_at,
                       decommission_proof,
                       decommission_reason,
                       last_verified_at,
                       last_drift_count,
                       created_at,
                       updated_at
                FROM orbi_memory.memory_projection_targets
                ORDER BY projection_name ASC
                FOR SHARE
                """
            ).fetchall()
            if self._on_after_finalization_target_lock is not None:
                self._on_after_finalization_target_lock()

            # Canonical Level 7: fence DELETE outbox row when called by a claimed worker.
            if event_id is not None and lease_token is not None and worker_id is not None:
                locked_outbox = conn.execute(
                    """
                    SELECT status, lease_token, claimed_by_worker_id, cancel_requested
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s AND event_id = %s
                    FOR UPDATE
                    """,
                    (tenant_id, event_id),
                ).fetchone()
                if (
                    locked_outbox is None
                    or locked_outbox["status"] != "PROCESSING"
                    or locked_outbox["lease_token"] != lease_token
                    or locked_outbox["claimed_by_worker_id"] != worker_id
                    or bool(locked_outbox["cancel_requested"])
                ):
                    return None

            # Re-verify complete 5-source projection barrier under Levels 1 + 2 + 3.5 + 4 locks!
            locked_barrier = self._assert_deletion_projection_barrier_satisfied(
                conn,
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                target_unit_ids=target_ids,
                locked_target_rows=locked_targets,
            )
            locked_mech_a = set(locked_barrier["mechanism_a_pairs"])
            if locked_mech_a:
                if (
                    live_verified_mechanism_a is None
                    or not locked_mech_a.issubset(live_verified_mechanism_a)
                ):
                    missing_live = sorted(
                        locked_mech_a - (set(live_verified_mechanism_a) if live_verified_mechanism_a else set())
                    )
                    raise MemoryDeletionDerivedTargetPendingError(
                        "Deletion blocked fail-closed: Mechanism-A dependency set changed between "
                        f"live verification and finalization ({missing_live})"
                    )
                if (
                    verified_v_del_by_unit is None
                    or dict(verified_v_del_by_unit) != locked_v_del_by_unit
                ):
                    raise MemoryDeletionDerivedTargetPendingError(
                        "Deletion blocked fail-closed: target lineage v_del changed between live verification and finalization"
                    )

            if target_ids:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = 'COMPLETED',
                        deletion_completed_at = COALESCE(deletion_completed_at, now()),
                        sync_state = 'SYNCED',
                        updated_at = now()
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                )
                del_consumer_pred = _consumer_sql_predicate("o", "DELETION_COORDINATOR", "DELETE")
                conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_sync_outbox o
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE o.tenant_id = %s
                      AND {del_consumer_pred}
                      AND (
                          (o.event_id = %s)
                          OR (o.payload ->> 'deletion_request_id' = %s)
                      )
                      AND o.status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, event_id, str(deletion_request_id)),
                )

            # Discard stale PENDING_CLARIFICATION candidates linked to deleted memory units or matching content hashes.
            discarded_candidate_ids: list[str] = []
            if target_ids or deleted_hashes:
                pending_cands = conn.execute(
                    """
                    SELECT candidate_id, created_by_user_id, conflicting_memory_unit_ids, proposed_content, interaction_id
                    FROM orbi_memory.memory_resolution_candidates
                    WHERE tenant_id = %s
                      AND status = 'PENDING_CLARIFICATION'
                    FOR UPDATE
                    """,
                    (tenant_id,),
                ).fetchall()
                target_id_set = set(target_ids)
                for crow in pending_cands:
                    cid = crow["candidate_id"]
                    if exclude_candidate_id is not None and cid == exclude_candidate_id:
                        continue
                    c_conflicts = set(crow["conflicting_memory_unit_ids"] or ())
                    refs_deleted = bool(c_conflicts & target_id_set)
                    proposed_txt = str(crow["proposed_content"] or "")
                    matches_deleted_hash = crow["created_by_user_id"] == req.requested_by_user_id and (
                        (bool(deleted_hashes) and compute_memory_content_hash(proposed_txt) in deleted_hashes)
                        or (
                            bool(deleted_canonical_hashes)
                            and compute_canonical_memory_content_hash(proposed_txt)
                            in deleted_canonical_hashes
                        )
                    )
                    if refs_deleted or matches_deleted_hash:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_resolution_candidates
                            SET status = 'REJECTED_DISCARDED',
                                resolution_reason = 'TARGET_MEMORY_DELETED',
                                updated_at = now()
                            WHERE tenant_id = %s
                              AND candidate_id = %s
                              AND status = 'PENDING_CLARIFICATION'
                            """,
                            (tenant_id, cid),
                        )
                        discarded_candidate_ids.append(str(cid))
                if discarded_candidate_ids:
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.clarification.discarded_after_deletion",
                        actor=req.requested_by_principal,
                        outcome=AuditOutcome.INFO,
                        details={
                            "deletion_request_id": str(deletion_request_id),
                            "discarded_candidate_ids": discarded_candidate_ids,
                            "target_memory_unit_ids": [str(m) for m in target_ids],
                        },
                        conn=conn,
                    )

            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_deletion_requests
                SET status = 'COMPLETED',
                    pg_lexical_done = TRUE,
                    vector_done = TRUE,
                    pg_graph_done = TRUE,
                    graph_recomputed_done = TRUE,
                    openfga_done = TRUE,
                    last_error = NULL,
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert updated_row is not None
            completed_req = _row_to_deletion_request(updated_row)

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=tenant_id,
                event_type="memory.forgotten",
                actor=req.requested_by_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "content_hashes": req.deletion_dependency_manifest.get("content_hashes"),
                },
                conn=conn,
            )

        predecessor_ids = req.deletion_dependency_manifest.get("lineage_predecessor_memory_unit_ids") or ()
        log_event(
            _LOGGER,
            logging.INFO,
            "memory.deletion.completed",
            f"Completed verified memory deletion ({len(target_ids)} unit(s))",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "deletion_request_id": str(deletion_request_id),
                "outcome": DeletionState.COMPLETED.value,
                "target_count": len(target_ids),
                "lineage_predecessor_count": len(predecessor_ids),
                "target_memory_unit_ids": [str(m) for m in target_ids],
            },
        )
        return completed_req

    def count_openfga_hygiene_repair_pending(
        self,
        *,
        tenant_id: UUID | None = None,
    ) -> int:
        """Count ``COMPLETED`` tombstones currently in ``REPAIR_PENDING`` OpenFGA hygiene state."""
        with self._pools.memory_connection() as conn:
            if tenant_id is not None:
                row = conn.execute(
                    """
                    SELECT count(*) AS cnt
                    FROM orbi_memory.memory_units
                    WHERE deletion_state = 'COMPLETED'
                      AND openfga_hygiene_state = 'REPAIR_PENDING'
                      AND tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT count(*) AS cnt
                    FROM orbi_memory.memory_units
                    WHERE deletion_state = 'COMPLETED'
                      AND openfga_hygiene_state = 'REPAIR_PENDING'
                    """
                ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def reconcile_openfga_tombstone_hygiene(
        self,
        *,
        batch_size: int | None = None,
        repair_quota: int | None = None,
        fast_tier_hours: int | None = None,
        fast_interval_minutes: int | None = None,
        steady_interval_hours: int | None = None,
        actor: str = "system:memory_openfga_hygiene",
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> OpenFGAHygieneSummary:
        """Fair, durable, recurring OpenFGA tombstone hygiene sweeper (v9 §2.5).

        Reserves at least ``batch_size - repair_quota`` slots for ordinary ``CLEAN`` tombstones
        while rotating failing ``REPAIR_PENDING`` rows by ``openfga_hygiene_checked_at ASC``
        and spilling unused repair quota into ordinary ``CLEAN`` checks.
        """
        eff_batch = int(batch_size if batch_size is not None else self._hygiene_batch_size)
        eff_quota = int(
            repair_quota if repair_quota is not None else self._hygiene_repair_quota
        )
        eff_fast_hours = int(
            fast_tier_hours
            if fast_tier_hours is not None
            else self._hygiene_fast_tier_hours
        )
        eff_fast_mins = int(
            fast_interval_minutes
            if fast_interval_minutes is not None
            else self._hygiene_fast_interval_minutes
        )
        eff_steady_hours = int(
            steady_interval_hours
            if steady_interval_hours is not None
            else self._hygiene_steady_interval_hours
        )
        if eff_batch < 1:
            raise ValueError("batch_size must be >= 1")
        if eff_quota < 0 or eff_quota > eff_batch:
            raise ValueError("repair_quota must be between 0 and batch_size")
        corr_id = correlation_id or uuid4()

        tenant_filter = "AND tenant_id = %s" if tenant_id is not None else ""

        with self._pools.memory_connection() as conn:
            repair_rows: list[dict[str, Any]] = []
            if eff_quota > 0:
                r_params: list[Any] = []
                if tenant_id is not None:
                    r_params.append(tenant_id)
                r_params.append(eff_quota)
                repair_rows = conn.execute(
                    f"""
                    SELECT memory_unit_id, tenant_id, deletion_request_id, openfga_hygiene_state
                    FROM orbi_memory.memory_units
                    WHERE deletion_state = 'COMPLETED'
                      AND openfga_hygiene_state = 'REPAIR_PENDING'
                      {tenant_filter}
                    ORDER BY openfga_hygiene_checked_at ASC NULLS FIRST, memory_unit_id ASC
                    LIMIT %s
                    """,
                    tuple(r_params),
                ).fetchall()

            ordinary_limit = eff_batch - len(repair_rows)
            ordinary_rows: list[dict[str, Any]] = []
            if ordinary_limit > 0:
                c_params: list[Any] = []
                if tenant_id is not None:
                    c_params.append(tenant_id)
                c_params.extend(
                    [eff_fast_hours, eff_fast_mins, eff_fast_hours, eff_steady_hours, ordinary_limit]
                )
                ordinary_rows = conn.execute(
                    f"""
                    SELECT memory_unit_id, tenant_id, deletion_request_id, openfga_hygiene_state
                    FROM orbi_memory.memory_units
                    WHERE deletion_state = 'COMPLETED'
                      AND openfga_hygiene_state = 'CLEAN'
                      {tenant_filter}
                      AND (
                          openfga_hygiene_checked_at IS NULL
                          OR (
                              COALESCE(deletion_completed_at, deleted_at, created_at)
                                  > now() - make_interval(hours => %s)
                              AND openfga_hygiene_checked_at
                                  <= now() - make_interval(mins => %s)
                          )
                          OR (
                              COALESCE(deletion_completed_at, deleted_at, created_at)
                                  <= now() - make_interval(hours => %s)
                              AND openfga_hygiene_checked_at
                                  <= now() - make_interval(hours => %s)
                          )
                      )
                    ORDER BY openfga_hygiene_checked_at ASC NULLS FIRST,
                             COALESCE(deletion_completed_at, deleted_at, created_at) DESC,
                             memory_unit_id ASC
                    LIMIT %s
                    """,
                    tuple(c_params),
                ).fetchall()

        repair_checked = 0
        ordinary_checked = 0
        late_tuples_repaired = 0
        repair_failures = 0

        work_items: list[tuple[bool, Mapping[str, Any]]] = [
            *[(True, r) for r in repair_rows],
            *[(False, r) for r in ordinary_rows],
        ]
        for is_repair_bucket, urow in work_items:
            if is_repair_bucket:
                repair_checked += 1
            else:
                ordinary_checked += 1
            uid: UUID = urow["memory_unit_id"]
            utid: UUID = urow["tenant_id"]
            del_req_id = urow.get("deletion_request_id")
            prev_state = str(urow["openfga_hygiene_state"])
            mem_ref = format_ref("memory_unit", uid)

            try:
                tuples = self._authz_service.read_object_tuples(
                    obj=mem_ref,
                    timeout_seconds=self._openfga_acl_write_timeout_seconds,
                )
                repaired_count = 0
                if tuples:
                    self._authz_service.delete_entity_tuples(
                        deletes=tuples,
                        actor=actor,
                        correlation_id=corr_id,
                        timeout_seconds=self._openfga_acl_write_timeout_seconds,
                    )
                    repaired_count = len(tuples)
                    remaining = self._authz_service.read_object_tuples(
                        obj=mem_ref,
                        timeout_seconds=self._openfga_acl_write_timeout_seconds,
                    )
                    if remaining:
                        raise MemoryDeletionError(
                            f"OpenFGA hygiene repair left {len(remaining)} residual tuple(s)"
                        )

                with self._pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET openfga_hygiene_state = 'CLEAN',
                            openfga_hygiene_checked_at = now(),
                            openfga_hygiene_last_error = NULL,
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'COMPLETED'
                        """,
                        (utid, uid),
                    )
                    if repaired_count > 0:
                        self._audit_service.record_event(
                            correlation_id=corr_id,
                            tenant_id=utid,
                            event_type="memory.openfga.late_tuple_repaired",
                            actor=actor,
                            outcome=AuditOutcome.SUCCESS,
                            details={
                                "memory_unit_id": str(uid),
                                "deletion_request_id": str(del_req_id) if del_req_id else None,
                                "repaired_tuple_count": repaired_count,
                                "previous_hygiene_state": prev_state,
                            },
                            conn=conn,
                        )
                if repaired_count > 0:
                    late_tuples_repaired += 1
            except Exception as exc:
                repair_failures += 1
                err_text = f"{type(exc).__name__}: {str(exc)[:240]}"
                with self._pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET openfga_hygiene_state = 'REPAIR_PENDING',
                            openfga_hygiene_checked_at = now(),
                            openfga_hygiene_last_error = %s,
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'COMPLETED'
                        """,
                        (err_text, utid, uid),
                    )
                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=utid,
                        event_type="memory.openfga.hygiene_repair_failed",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "memory_unit_id": str(uid),
                            "deletion_request_id": str(del_req_id) if del_req_id else None,
                            "error_type": type(exc).__name__,
                            "error": err_text,
                        },
                        conn=conn,
                    )

        remaining_pending = self.count_openfga_hygiene_repair_pending(tenant_id=tenant_id)
        return OpenFGAHygieneSummary(
            checked=repair_checked + ordinary_checked,
            repair_checked=repair_checked,
            ordinary_checked=ordinary_checked,
            late_tuples_repaired=late_tuples_repaired,
            repair_failures=repair_failures,
            repair_pending_remaining=remaining_pending,
        )

    def prune_terminal_outbox_events(
        self,
        *,
        retention_days: int | None = None,
        batch_size: int = 500,
        tenant_id: UUID | None = None,
    ) -> OutboxPruneSummary:
        """Delete bounded batches of aged ``PROCESSED``/``CANCELLED`` outbox rows with generation-specific deletion safety guards (v9 §2.5)."""
        eff_days = int(
            retention_days
            if retention_days is not None
            else self._outbox_terminal_retention_days
        )
        if eff_days < 0:
            raise ValueError("retention_days must be >= 0")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        tenant_filter = "AND o.tenant_id = %s" if tenant_id is not None else ""

        # Phase 1: Short unlocked candidate discovery TX (keeps batch bounded & avoids long locks).
        with self._pools.memory_connection() as conn:
            cand_params: list[Any] = [eff_days]
            if tenant_id is not None:
                cand_params.append(tenant_id)
            cand_params.append(int(batch_size))
            candidates = conn.execute(
                f"""
                SELECT o.event_id,
                       o.tenant_id,
                       o.memory_unit_id,
                       o.target_consumer,
                       o.target_projection_name,
                       o.generation_id,
                       o.payload
                FROM orbi_memory.memory_sync_outbox o
                WHERE o.status IN ('PROCESSED', 'CANCELLED')
                  AND o.processed_at IS NOT NULL
                  AND o.processed_at < now() - make_interval(days => %s)
                  {tenant_filter}
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_units u
                      WHERE u.tenant_id = o.tenant_id
                        AND u.memory_unit_id = o.memory_unit_id
                        AND u.deletion_state IN (
                            'REQUESTED',
                            'PENDING_PROPAGATION',
                            'FAILED_REQUIRES_RECONCILIATION'
                        )
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_deletion_requests r
                      WHERE r.tenant_id = o.tenant_id
                        AND r.status != 'COMPLETED'
                        AND (
                            o.memory_unit_id = ANY(r.target_memory_unit_ids)
                            OR (o.payload ->> 'deletion_request_id') = r.deletion_request_id::text
                        )
                  )
                ORDER BY o.processed_at ASC, o.event_seq ASC
                LIMIT %s
                """,
                tuple(cand_params),
            ).fetchall()
        if not candidates:
            return OutboxPruneSummary(pruned=0, retention_days=eff_days)

        if self._on_before_prune_lock is not None:
            self._on_before_prune_lock()

        # Phase 2: Canonical lock-ordered validation & DELETE TX:
        # Level 2 (memory_units ASC FOR SHARE)
        # -> Level 3.5 (pg_advisory_xact_lock_shared(1067, 1) when graph candidates present)
        # -> Level 4 (memory_projection_targets ASC FOR SHARE when graph candidates present)
        # -> Level 7 (memory_sync_outbox ASC FOR UPDATE + revalidated NOT EXISTS DELETE).
        has_graph_candidates = any(
            str(c["target_consumer"]) == "GRAPH_PROJECTION" for c in candidates
        )
        candidate_unit_ids = sorted({c["memory_unit_id"] for c in candidates})

        with self._pools.memory_connection() as conn:
            # Canonical Level 2: lock candidate memory_units ASC FOR SHARE to serialize
            # against concurrent create_deletion_request / Phase 2 transitions.
            locked_unit_rows = conn.execute(
                """
                SELECT tenant_id, memory_unit_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = ANY(%s)
                ORDER BY memory_unit_id ASC
                FOR SHARE
                """,
                (candidate_unit_ids,),
            ).fetchall()
            unresolved_unit_keys = {
                (r["tenant_id"], r["memory_unit_id"])
                for r in locked_unit_rows
                if str(r["deletion_state"])
                in ("REQUESTED", "PENDING_PROPAGATION", "FAILED_REQUIRES_RECONCILIATION")
            }

            # Generation-specific GRAPH_PROJECTION retention guard (v9 §2.5):
            # Inspect ALL non-COMPLETED deletion requests globally across ALL tenants
            # (never filtered by tenant_id) so orphaned Source-3 rows required by another
            # tenant's unresolved deletion can never be pruned.
            protected_pairs_by_tenant: dict[UUID, set[tuple[str, int]]] = {}
            protected_projs_by_tenant: dict[UUID, set[str]] = {}
            protected_pairs_global: set[tuple[str, int]] = set()
            protected_projs_global: set[str] = set()
            tenants_with_non_completed_deletions: set[UUID] = set()
            any_non_completed_deletions = False
            live_target_names: set[str] = set()

            if has_graph_candidates:
                # Canonical Level 3.5: shared registry membership advisory lock
                conn.execute(
                    "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                    (
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                        _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                    ),
                )
                # Canonical Level 4: lock ALL projection targets ORDER BY projection_name ASC FOR SHARE
                target_rows = conn.execute(
                    """
                    SELECT projection_name,
                           projection_kind,
                           backend_type,
                           status,
                           active_generation_id,
                           serving_generation_id,
                           decommissioned_at,
                           decommission_proof,
                           decommission_reason,
                           last_verified_at,
                           last_drift_count,
                           created_at,
                           updated_at
                    FROM orbi_memory.memory_projection_targets
                    ORDER BY projection_name ASC
                    FOR SHARE
                    """
                ).fetchall()
                live_target_names = {str(t["projection_name"]) for t in target_rows}

                non_completed_reqs = conn.execute(
                    """
                    SELECT deletion_request_id, tenant_id, target_memory_unit_ids
                    FROM orbi_memory.memory_deletion_requests
                    WHERE status != 'COMPLETED'
                    ORDER BY created_at ASC
                    """
                ).fetchall()
                any_non_completed_deletions = bool(non_completed_reqs)
                for nreq in non_completed_reqs:
                    nreq_id: UUID = nreq["deletion_request_id"]
                    ntid: UUID = nreq["tenant_id"]
                    tenants_with_non_completed_deletions.add(ntid)
                    n_units = list(nreq["target_memory_unit_ids"] or ())
                    inv = self._collect_deletion_generation_dependencies(
                        conn,
                        tenant_id=ntid,
                        deletion_request_id=nreq_id,
                        target_unit_ids=n_units,
                        locked_target_rows=target_rows,
                    )
                    t_projs = protected_projs_by_tenant.setdefault(ntid, set())
                    t_pairs = protected_pairs_by_tenant.setdefault(ntid, set())
                    for blk in inv["unestablished_blockers"]:
                        bp = blk.get("projection_name")
                        if isinstance(bp, str) and bp:
                            t_projs.add(bp)
                            protected_projs_global.add(bp)
                    targets_by_name = inv["targets_by_name"]
                    for pname, gen_id in inv["dependencies"]:
                        if not self._is_deletion_generation_dependency_satisfied(
                            conn,
                            deletion_request_id=nreq_id,
                            tenant_id=ntid,
                            target_unit_ids=n_units,
                            target_row=targets_by_name.get(pname),
                            projection_name=pname,
                            generation_id=gen_id,
                        ):
                            t_pairs.add((pname, gen_id))
                            protected_pairs_global.add((pname, gen_id))

            safe_event_ids: list[UUID] = []
            for cand in candidates:
                cand_tid: UUID = cand["tenant_id"]
                if (cand_tid, cand["memory_unit_id"]) in unresolved_unit_keys:
                    continue
                if str(cand["target_consumer"]) == "GRAPH_PROJECTION" and any_non_completed_deletions:
                    raw_pname = cand.get("target_projection_name")
                    raw_gen = cand.get("generation_id")
                    pname = str(raw_pname or "")
                    is_orphaned = raw_pname is None or pname not in live_target_names
                    if raw_gen is None:
                        if is_orphaned or cand_tid in tenants_with_non_completed_deletions:
                            continue
                    else:
                        gen_id = int(raw_gen)
                        t_projs = protected_projs_by_tenant.get(cand_tid, set())
                        t_pairs = protected_pairs_by_tenant.get(cand_tid, set())
                        if pname in t_projs or (pname, gen_id) in t_pairs:
                            continue
                        if is_orphaned and (
                            pname in protected_projs_global
                            or (pname, gen_id) in protected_pairs_global
                        ):
                            continue
                safe_event_ids.append(cand["event_id"])

            if not safe_event_ids:
                return OutboxPruneSummary(pruned=0, retention_days=eff_days)

            # Canonical Level 7: lock eligible outbox rows ORDER BY event_id ASC and revalidate
            # unresolved unit & deletion-request guards atomically inside the final DELETE.
            deleted_count = conn.execute(
                """
                WITH locked AS (
                    SELECT o.event_id
                    FROM orbi_memory.memory_sync_outbox o
                    WHERE o.event_id = ANY(%s)
                      AND o.status IN ('PROCESSED', 'CANCELLED')
                      AND o.processed_at IS NOT NULL
                      AND o.processed_at < now() - make_interval(days => %s)
                      AND NOT EXISTS (
                          SELECT 1
                          FROM orbi_memory.memory_units u
                          WHERE u.tenant_id = o.tenant_id
                            AND u.memory_unit_id = o.memory_unit_id
                            AND u.deletion_state IN (
                                'REQUESTED',
                                'PENDING_PROPAGATION',
                                'FAILED_REQUIRES_RECONCILIATION'
                            )
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM orbi_memory.memory_deletion_requests r
                          WHERE r.tenant_id = o.tenant_id
                            AND r.status != 'COMPLETED'
                            AND (
                                o.memory_unit_id = ANY(r.target_memory_unit_ids)
                                OR (o.payload ->> 'deletion_request_id') = r.deletion_request_id::text
                            )
                      )
                    ORDER BY o.event_id ASC
                    FOR UPDATE OF o
                )
                DELETE FROM orbi_memory.memory_sync_outbox o
                USING locked
                WHERE o.event_id = locked.event_id
                """,
                (safe_event_ids, eff_days),
            ).rowcount
            return OutboxPruneSummary(pruned=int(deleted_count), retention_days=eff_days)

    def attach_graph_facts(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput] = (),
        graph_edges: Sequence[GraphEdgeInput] = (),
    ) -> None:
        """Attach additional source-attributed graph facts to an existing active ``MemoryUnit``."""
        authz = self._authz_service.authorize_memory_mutation(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_id=memory_unit_id,
            relation="curator",
            correlation_id=auth_ctx.correlation_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify curator permission fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Actor {auth_ctx.actor_principal} lacks curator permission on memory_unit:{memory_unit_id}"
            )

        with self._pools.memory_connection() as conn:
            existing = conn.execute(
                """
                SELECT tenant_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = %s
                FOR UPDATE
                """,
                (memory_unit_id,),
            ).fetchone()
            if existing is None:
                raise MemoryNotFoundError(f"Unknown memory_unit_id: {memory_unit_id}")
            if existing["tenant_id"] != auth_ctx.tenant_id:
                raise MemoryTenantMismatchError("MemoryUnit belongs to a different tenant")
            if existing["deletion_state"] != DeletionState.ACTIVE.value:
                raise ValueError(
                    f"Cannot attach graph facts to non-ACTIVE memory_unit ({existing['deletion_state']})"
                )

            updated_ver = conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET source_version = source_version + 1,
                    updated_at = now()
                WHERE tenant_id = %s AND memory_unit_id = %s
                RETURNING source_version
                """,
                (auth_ctx.tenant_id, memory_unit_id),
            ).fetchone()
            assert updated_ver is not None
            new_source_version = int(updated_ver["source_version"])

            self._graph_fact_store.write_unit_facts(
                conn,
                tenant_id=auth_ctx.tenant_id,
                memory_unit_id=memory_unit_id,
                graph_entities=graph_entities,
                graph_edges=graph_edges,
            )

            self._fanout_graph_projection_events_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                events=(
                    (
                        memory_unit_id,
                        "GRAPH_UPSERT",
                        new_source_version,
                        {
                            "memory_unit_id": str(memory_unit_id),
                            "source_version": new_source_version,
                            "operation": "ATTACH_GRAPH_FACTS",
                        },
                    ),
                ),
            )

    def _fanout_graph_projection_events_in_conn(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        events: Sequence[tuple[UUID, str, int, Mapping[str, Any]]],
    ) -> int:
        """Producer Level 3.5 shared advisory lock -> Level 4 FOR SHARE -> Level 7 GRAPH_* fan-out.

        Must be called strictly AFTER locking/mutating ``memory_units`` (Level 2) and optional
        authoritative graph tables (Level 3). Holds ``pg_advisory_xact_lock_shared(1067, 1)``
        through transactional ``GRAPH_UPSERT`` / ``GRAPH_RETIRE`` outbox writes until commit.
        """
        if not events:
            return 0

        # Canonical Level 3.5: shared registry membership lock serializes against exclusive
        # target registration, generation allocation, cutover, and decommission writers.
        conn.execute(
            "SELECT pg_advisory_xact_lock_shared(%s, %s)",
            (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
        )
        if self._on_after_producer_advisory_lock is not None:
            self._on_after_producer_advisory_lock()

        # Canonical Level 4: lock ALL projection target rows in ascending name order FOR SHARE.
        target_rows = conn.execute(
            """
            SELECT projection_name, status, active_generation_id, serving_generation_id
            FROM orbi_memory.memory_projection_targets
            ORDER BY projection_name ASC
            FOR SHARE
            """
        ).fetchall()
        if not target_rows:
            return 0

        # Canonical Level 5: inspect any in-progress builds relevant to this tenant.
        build_rows = conn.execute(
            """
            SELECT projection_name, generation_id
            FROM orbi_memory.memory_projection_builds
            WHERE status = ANY(%s)
              AND (tenant_id IS NULL OR tenant_id = %s)
            ORDER BY projection_name ASC, generation_id ASC
            """,
            (list(_IN_PROGRESS_BUILD_STATUSES), tenant_id),
        ).fetchall()
        builds_by_projection: dict[str, set[int]] = {}
        for brow in build_rows:
            builds_by_projection.setdefault(str(brow["projection_name"]), set()).add(
                int(brow["generation_id"])
            )

        live_pairs: list[tuple[str, int]] = []
        seen_pairs: set[tuple[str, int]] = set()
        for trow in target_rows:
            pname = str(trow["projection_name"])
            status = str(trow["status"])
            active_gen = int(trow["active_generation_id"] or 0)
            serving_gen = (
                int(trow["serving_generation_id"])
                if trow["serving_generation_id"] is not None
                else None
            )
            gen_candidates: set[int] = set()
            if status == "REBUILDING":
                if serving_gen is not None and serving_gen >= 1:
                    gen_candidates.add(serving_gen)
                gen_candidates.update(builds_by_projection.get(pname, ()))
            elif status in _PRODUCER_WRITE_TARGET_STATUSES:
                if active_gen >= 1:
                    gen_candidates.add(active_gen)
                if serving_gen is not None and serving_gen >= 1:
                    gen_candidates.add(serving_gen)
                gen_candidates.update(builds_by_projection.get(pname, ()))
            for gen_id in sorted(gen_candidates):
                pair = (pname, gen_id)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    live_pairs.append(pair)

        if not live_pairs:
            return 0

        inserted = 0
        for memory_unit_id, op_type, source_version, payload in events:
            if op_type not in ("GRAPH_UPSERT", "GRAPH_RETIRE"):
                raise ValueError(f"Unsupported producer graph projection op_type: {op_type!r}")
            if int(source_version) < 1:
                raise ValueError("source_version must be >= 1")
            for pname, gen_id in live_pairs:
                event_payload = dict(payload)
                event_payload.setdefault("memory_unit_id", str(memory_unit_id))
                event_payload["source_version"] = int(source_version)
                event_payload["projection_name"] = pname
                event_payload["generation_id"] = int(gen_id)
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id,
                        tenant_id,
                        memory_unit_id,
                        op_type,
                        target_consumer,
                        target_projection_name,
                        generation_id,
                        source_version,
                        payload,
                        status
                    )
                    VALUES (%s, %s, %s, %s, 'GRAPH_PROJECTION', %s, %s, %s, %s, 'PENDING')
                    """,
                    (
                        uuid4(),
                        tenant_id,
                        memory_unit_id,
                        op_type,
                        pname,
                        gen_id,
                        int(source_version),
                        Jsonb(event_payload),
                    ),
                )
                inserted += 1
        return inserted

    def _retire_belief_in_conn(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        valid_to: datetime | None,
        recorded_to: datetime,
        superseded_by: UUID | None = None,
        close_valid_time: bool = False,
    ) -> int:
        """Atomically retire an active belief row with exact single ``source_version + 1``.

        Shared by ``_commit_versioned_transition`` (REFINE / SUPERSEDE_SUCCESSION /
        SUPERSEDE_CORRECTION) and standalone ``retire_memory_unit_belief``.
        Rejects already-retired or non-ACTIVE units without incrementing ``source_version``.
        """
        locked = conn.execute(
            """
            SELECT tenant_id, deletion_state, recorded_to, valid_from, source_version
            FROM orbi_memory.memory_units
            WHERE tenant_id = %s AND memory_unit_id = %s
            FOR UPDATE
            """,
            (tenant_id, memory_unit_id),
        ).fetchone()
        if locked is None:
            raise MemoryNotFoundError(f"Unknown memory_unit_id: {memory_unit_id}")
        if locked["deletion_state"] != DeletionState.ACTIVE.value:
            raise MemoryResolutionError(
                f"Cannot retire non-ACTIVE MemoryUnit ({locked['deletion_state']})"
            )
        if locked["recorded_to"] is not None:
            raise MemoryResolutionError("MemoryUnit belief is already retired")

        valid_from = locked["valid_from"]
        if valid_to is None:
            effective_valid_to = max(recorded_to, valid_from) if close_valid_time else None
        else:
            if valid_to.tzinfo is None or valid_to.utcoffset() is None:
                raise ValueError("valid_to must be timezone-aware")
            if valid_to < valid_from:
                raise ValueError("valid_to must be >= valid_from")
            effective_valid_to = valid_to

        updated = conn.execute(
            """
            UPDATE orbi_memory.memory_units
            SET valid_to = %s,
                recorded_to = %s,
                superseded_by = COALESCE(%s, superseded_by),
                source_version = source_version + 1,
                updated_at = now()
            WHERE tenant_id = %s AND memory_unit_id = %s
            RETURNING source_version
            """,
            (effective_valid_to, recorded_to, superseded_by, tenant_id, memory_unit_id),
        ).fetchone()
        assert updated is not None
        return int(updated["source_version"])

    def retire_memory_unit_belief(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
        valid_to: datetime | None = None,
    ) -> MemoryUnit:
        """Curator-authorized standalone belief retirement (shares ``_retire_belief_in_conn``)."""
        corr_id = auth_ctx.correlation_id or uuid4()
        authz = self._authz_service.authorize_memory_mutation(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_id=memory_unit_id,
            relation="curator",
            correlation_id=corr_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify curator permission fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Actor {auth_ctx.actor_principal} lacks curator permission on memory_unit:{memory_unit_id}"
            )

        now_utc = datetime.now(timezone.utc)
        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            owner_check = conn.execute(
                """
                SELECT tenant_id
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = %s
                FOR UPDATE
                """,
                (memory_unit_id,),
            ).fetchone()
            if owner_check is None:
                raise MemoryNotFoundError(f"Unknown memory_unit_id: {memory_unit_id}")
            if owner_check["tenant_id"] != auth_ctx.tenant_id:
                raise MemoryTenantMismatchError("MemoryUnit belongs to a different tenant")

            new_source_version = self._retire_belief_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                memory_unit_id=memory_unit_id,
                valid_to=valid_to,
                recorded_to=now_utc,
                superseded_by=None,
                close_valid_time=True,
            )
            self._fanout_graph_projection_events_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                events=(
                    (
                        memory_unit_id,
                        "GRAPH_RETIRE",
                        new_source_version,
                        {
                            "memory_unit_id": str(memory_unit_id),
                            "source_version": new_source_version,
                            "operation": "STANDALONE_RETIRE",
                        },
                    ),
                ),
            )
            refreshed_row = conn.execute(
                f"""
                SELECT {_MEMORY_UNIT_COLUMNS}
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (auth_ctx.tenant_id, memory_unit_id),
            ).fetchone()
            assert refreshed_row is not None
            retired_unit = _row_to_memory_unit(refreshed_row)

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="memory.unit.retired",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "memory_unit_id": str(memory_unit_id),
                    "source_version": new_source_version,
                    "recorded_to": now_utc.isoformat(),
                    "valid_to": (
                        retired_unit.valid_to.isoformat()
                        if retired_unit.valid_to is not None
                        else None
                    ),
                },
                conn=conn,
            )
            return retired_unit

    def traverse_authorized_graph(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        seed_entity_ids: Sequence[str],
        max_hops: int = 2,
        active_belief_only: bool = True,
        max_degree_per_node: int = 64,
        max_edges: int = 256,
        max_paths: int = 64,
    ) -> GraphTraversalResult:
        """Traverse bounded ``1..max_hops`` (``1..5``) graph edges enforcing Phase B source-level authz."""
        if max_hops < 1 or max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")
        seeds = tuple(dict.fromkeys(s.strip() for s in seed_entity_ids if s and s.strip()))
        if not seeds:
            return GraphTraversalResult(entities=(), edges=(), paths=(), reason="EMPTY_SEEDS")

        subgraph = self._graph_query_port.traverse_subgraph(
            tenant_id=auth_ctx.tenant_id,
            query=GraphTraversalQuery(
                seed_entity_ids=seeds,
                max_hops=max_hops,
                max_degree_per_node=max_degree_per_node,
                max_edges=max_edges,
                max_paths=max_paths,
            ),
        )
        return authorize_and_reconstruct_graph(
            auth_ctx=auth_ctx,
            subgraph=subgraph,
            authz_gate=self._authz_gate,
            max_hops=max_hops,
            max_paths=max_paths,
            active_belief_only=active_belief_only,
        )

    def mark_memory_pending_deletion(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
    ) -> DeletionRequestRecord:
        """Compatibility wrapper over the durable deletion coordinator (Phases 1 -> 2).

        Routes strictly through ``create_deletion_request`` and
        ``advance_deletion_to_pending_propagation`` so lineage resolution, fail-closed
        authorization, frozen ``v_del``, canonical locks, outbox cancellation, target capture,
        and ``GRAPH_DELETE`` emission can never be bypassed.
        """
        corr_id = auth_ctx.correlation_id or uuid4()
        req = self.create_deletion_request(
            auth_ctx=auth_ctx,
            target_memory_unit_ids=[memory_unit_id],
        )
        if req.status == DeletionState.COMPLETED:
            return req
        advanced, _ = self.advance_deletion_to_pending_propagation(
            tenant_id=auth_ctx.tenant_id,
            deletion_request_id=req.deletion_request_id,
            actor=auth_ctx.actor_principal,
            correlation_id=corr_id,
        )
        return advanced

    def prune_graph_projections_and_complete_deletion(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str = "system:memory_deletion_worker",
        correlation_id: UUID | None = None,
    ) -> DeletionRequestRecord:
        """Compatibility wrapper completing deletion strictly via the durable deletion coordinator.

        Never bypasses active ACL lease quiescence, manifest-based graph pruning, OpenFGA
        revocation, independent live derived-projection cross-checks, or canonical finalization.
        Fails closed with ``MemoryDeletionDerivedTargetPendingError`` or ``MemoryDeletionError``
        if the coordinator cannot verify completion.
        """
        corr_id = correlation_id or uuid4()
        req = self.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=deletion_request_id,
        )
        if req is None:
            raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
        if req.status == DeletionState.COMPLETED:
            return req

        outbox_event_id: UUID | None = None
        if req.status == DeletionState.REQUESTED:
            req, outbox_event_id = self.advance_deletion_to_pending_propagation(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                actor=actor,
                correlation_id=corr_id,
            )
        else:
            del_consumer_pred = _consumer_sql_predicate("o", "DELETION_COORDINATOR", "DELETE")
            with self._pools.memory_connection() as conn:
                existing = conn.execute(
                    f"""
                    SELECT o.event_id
                    FROM orbi_memory.memory_sync_outbox o
                    WHERE o.tenant_id = %s
                      AND {del_consumer_pred}
                      AND o.payload ->> 'deletion_request_id' = %s
                      AND o.status IN ('PENDING', 'PROCESSING')
                    ORDER BY o.event_seq ASC
                    LIMIT 1
                    """,
                    (tenant_id, str(deletion_request_id)),
                ).fetchone()
                if existing is not None:
                    outbox_event_id = existing["event_id"]

        if outbox_event_id is None:
            req, outbox_event_id = self.advance_deletion_to_pending_propagation(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                actor=actor,
                correlation_id=corr_id,
            )

        if outbox_event_id is not None:
            self.execute_deletion_outbox_event(
                tenant_id=tenant_id,
                event_id=outbox_event_id,
                worker_id="compat:prune_graph_projections_and_complete_deletion",
                actor=actor,
                correlation_id=corr_id,
            )

        refreshed = self.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=deletion_request_id,
        )
        if refreshed is None:
            raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
        if refreshed.status != DeletionState.COMPLETED:
            # Fail closed with the concrete blocking condition rather than forcing COMPLETED!
            last_err = refreshed.last_error or "Deletion has not reached COMPLETED state"
            if "MemoryProjectionLiveVerificationMismatchError" in last_err:
                raise MemoryProjectionLiveVerificationMismatchError(last_err)
            if (
                "MemoryDeletionDerivedTargetPendingError" in last_err
                or "PROJECTION_SLA_EXCEEDED" in last_err
                or "derived graph" in last_err.lower()
                or "projection" in last_err.lower()
            ):
                raise MemoryDeletionDerivedTargetPendingError(last_err)
            raise MemoryDeletionError(last_err)
        return refreshed

    def _require_tenant_member(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        user_id: UUID,
    ) -> None:
        row = conn.execute(
            """
            SELECT 1
            FROM orbi_app.tenant_memberships
            WHERE tenant_id = %s AND user_id = %s
            """,
            (tenant_id, user_id),
        ).fetchone()
        if row is None:
            raise MemoryTenantMismatchError(
                f"User {user_id} does not belong to tenant {tenant_id}"
            )

    def _write_graph_projections(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput],
        graph_edges: Sequence[GraphEdgeInput],
    ) -> None:
        self._graph_fact_store.write_unit_facts(
            conn,
            tenant_id=tenant_id,
            memory_unit_id=memory_unit_id,
            graph_entities=graph_entities,
            graph_edges=graph_edges,
        )
