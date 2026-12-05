"""MOD-07 / MOD-08 explicit memory tools: ``memory.remember``, ``memory.search``, ``memory.forget``.

All three tools are registered via MOD-07 and executed exclusively through MOD-08.
``memory.forget`` is classified as ``LOW_RISK_WRITE`` and ONLY initiates a bound MOD-03
confirmation / disambiguation request — it never immediately performs irreversible deletion.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from orbi.modules.mod03_tasks import TaskManager
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
)
from orbi.modules.mod08_gateway import (
    SafeRetryableToolError,
    TerminalToolError,
    ToolExecutionContext,
    ToolExecutionGateway,
)
from orbi.modules.mod09_authz import format_ref
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryResolutionError,
    MemoryTenantMismatchError,
)
from orbi.modules.mod10_memory.models import (
    ClarificationOperation,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    ResolutionOutcome,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.ports import ORBI_ASSERTION_META_KEY, MemoryRetrievalPort
from orbi.modules.mod10_memory.resolution import MemoryResolutionEngine
from orbi.modules.mod10_memory.sensitivity import assess_memory_sensitivity
from orbi.modules.mod15_audit import AuditOutcome, AuditService

MEMORY_REMEMBER_ID = "memory.remember"
MEMORY_REMEMBER_V11_VERSION = "1.1.0"
MEMORY_SEARCH_ID = "memory.search"
MEMORY_FORGET_ID = "memory.forget"

_FORBIDDEN_REMEMBER_V11_KEYS: frozenset[str] = frozenset(
    {
        "trust_tier",
        "explicit_user_confirmation",
        "source_provenance",
        "custom_reader_user_ids",
        "confidence",
    }
)


def default_memory_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user memory resource ID for MOD-08 Stage-2 checks."""
    return f"memory_user_{user_id.hex}"


def build_memory_remember_definition() -> ToolDefinition:
    """Build MOD-07 ``ToolDefinition`` for ``memory.remember`` (``LOW_RISK_WRITE``)."""
    return ToolDefinition(
        tool_id=MEMORY_REMEMBER_ID,
        tool_version="1.0.0",
        display_name="Remember Memory",
        description=(
            "Propose a structured memory fact to MOD-10 Memory Resolution Engine. "
            "MOD-10 enforces visibility policy, trust-tier dominance, bitemporal resolution, "
            "and quarantine for ambiguous/conflicting facts."
        ),
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        idempotency_window_seconds=3600,
        input_schema={
            "type": "object",
            "properties": {
                "content": {"type": "string", "minLength": 1, "maxLength": 4000},
                "summary": {"type": "string", "maxLength": 400},
                "subject_entity_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 200},
                    "maxItems": 20,
                },
                "proposed_visibility": {
                    "type": "string",
                    "enum": ["private_user", "shared_tenant", "custom_acl"],
                },
                "explicit_user_confirmation": {"type": "boolean"},
                "category": {"type": "string", "maxLength": 100},
                "is_sensitive": {"type": "boolean"},
                "custom_reader_user_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1},
                    "maxItems": 20,
                },
                "source_provenance": {"type": "string", "maxLength": 200},
                "trust_tier": {
                    "type": "string",
                    "enum": ["user_explicit", "system_verified", "untrusted_external"],
                },
                "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
                "valid_from": {"type": "string"},
                "valid_to": {"type": "string"},
                "proposed_outcome": {
                    "type": "string",
                    "enum": [
                        "CREATE",
                        "REINFORCE",
                        "REFINE",
                        "SUPERSEDE_SUCCESSION",
                        "SUPERSEDE_CORRECTION",
                        "NEEDS_CLARIFICATION",
                    ],
                },
                "target_memory_unit_id": {"type": "string"},
                "graph_entities": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "entity_id": {"type": "string", "minLength": 1},
                            "entity_type": {"type": "string", "minLength": 1},
                            "canonical_key": {"type": "string", "minLength": 1},
                            "label": {"type": "string"},
                            "attributes": {"type": "object"},
                        },
                        "required": ["entity_id", "entity_type", "canonical_key"],
                        "additionalProperties": False,
                    },
                },
                "graph_edges": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "from_entity_id": {"type": "string", "minLength": 1},
                            "predicate": {"type": "string", "minLength": 1},
                            "to_entity_id": {"type": "string", "minLength": 1},
                            "attributes": {"type": "object"},
                            "valid_from": {"type": "string"},
                            "valid_to": {"type": "string"},
                        },
                        "required": ["from_entity_id", "predicate", "to_entity_id"],
                        "additionalProperties": False,
                    },
                },
            },
            "required": ["content"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "outcome": {"type": "string"},
                "memory_unit_id": {"type": ["string", "null"]},
                "superseded_memory_unit_id": {"type": ["string", "null"]},
                "candidate_id": {"type": ["string", "null"]},
                "interaction_id": {"type": ["string", "null"]},
                "visibility_scope": {"type": ["string", "null"]},
                "sync_state": {"type": ["string", "null"]},
                "confirmation_count": {"type": ["integer", "null"]},
                "reason": {"type": "string"},
                "idempotent_replay": {"type": "boolean"},
            },
            "required": ["outcome", "reason", "idempotent_replay"],
            "additionalProperties": False,
        },
        semantic_argument_fields=(
            "content",
            "summary",
            "subject_entity_ids",
            "proposed_visibility",
            "explicit_user_confirmation",
            "category",
            "is_sensitive",
            "custom_reader_user_ids",
            "source_provenance",
            "trust_tier",
            "confidence",
            "valid_from",
            "valid_to",
            "proposed_outcome",
            "target_memory_unit_id",
            "graph_entities",
            "graph_edges",
        ),
    )


def build_memory_remember_v11_definition() -> ToolDefinition:
    """Build hardened immutable MOD-07 ``ToolDefinition`` for ``memory.remember@1.1.0`` (Stage 2B).

    Removes LLM-controllable privilege fields (``trust_tier``, ``explicit_user_confirmation``,
    ``source_provenance``, ``custom_reader_user_ids``, ``confidence``). MOD-10 exclusively owns
    trust elevation, sharing confirmation, sensitivity enforcement, and bitemporal resolution.
    """
    return ToolDefinition(
        tool_id=MEMORY_REMEMBER_ID,
        tool_version=MEMORY_REMEMBER_V11_VERSION,
        display_name="Remember Memory",
        description=(
            "Save or propose an explicitly requested user memory fact via MOD-10. "
            "Novel non-sensitive private facts save immediately; conflicts, corrections, "
            "refinements, sensitive personal info, sharing, and previously deleted facts "
            "require standalone user button confirmation before persisting."
        ),
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        idempotency_window_seconds=3600,
        input_schema={
            "type": "object",
            "properties": {
                "content": {"type": "string", "minLength": 1, "maxLength": 4000},
                "summary": {"type": "string", "maxLength": 400},
                "subject_entity_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 200},
                    "maxItems": 20,
                },
                "proposed_visibility": {
                    "type": "string",
                    "enum": ["private_user", "shared_tenant"],
                },
                "category": {"type": "string", "maxLength": 100},
                "is_sensitive": {"type": "boolean"},
                "valid_from": {"type": "string"},
                "valid_to": {"type": "string"},
                "proposed_outcome": {
                    "type": "string",
                    "enum": [
                        "CREATE",
                        "REINFORCE",
                        "REFINE",
                        "SUPERSEDE_SUCCESSION",
                        "SUPERSEDE_CORRECTION",
                        "NEEDS_CLARIFICATION",
                    ],
                },
                "target_memory_unit_id": {"type": "string"},
                "graph_entities": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "entity_id": {"type": "string", "minLength": 1},
                            "entity_type": {"type": "string", "minLength": 1},
                            "canonical_key": {"type": "string", "minLength": 1},
                            "label": {"type": "string"},
                            "attributes": {"type": "object"},
                        },
                        "required": ["entity_id", "entity_type", "canonical_key"],
                        "additionalProperties": False,
                    },
                },
                "graph_edges": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "from_entity_id": {"type": "string", "minLength": 1},
                            "predicate": {"type": "string", "minLength": 1},
                            "to_entity_id": {"type": "string", "minLength": 1},
                            "attributes": {"type": "object"},
                            "valid_from": {"type": "string"},
                            "valid_to": {"type": "string"},
                        },
                        "required": ["from_entity_id", "predicate", "to_entity_id"],
                        "additionalProperties": False,
                    },
                },
            },
            "required": ["content"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "outcome": {"type": "string"},
                "saved": {"type": "boolean"},
                "confirmation_required": {"type": "boolean"},
                "memory_unit_id": {"type": ["string", "null"]},
                "superseded_memory_unit_id": {"type": ["string", "null"]},
                "candidate_id": {"type": ["string", "null"]},
                "interaction_id": {"type": ["string", "null"]},
                "visibility_scope": {"type": ["string", "null"]},
                "sync_state": {"type": ["string", "null"]},
                "confirmation_count": {"type": ["integer", "null"]},
                "reason": {"type": "string"},
                "idempotent_replay": {"type": "boolean"},
            },
            "required": ["outcome", "saved", "confirmation_required", "reason", "idempotent_replay"],
            "additionalProperties": False,
        },
        semantic_argument_fields=(
            "content",
            "summary",
            "subject_entity_ids",
            "proposed_visibility",
            "category",
            "is_sensitive",
            "valid_from",
            "valid_to",
            "proposed_outcome",
            "target_memory_unit_id",
            "graph_entities",
            "graph_edges",
        ),
    )


def build_memory_search_definition() -> ToolDefinition:
    """Build MOD-07 ``ToolDefinition`` for ``memory.search`` (``READ_ONLY``, hybrid M6.3 v1.1.0)."""
    return ToolDefinition(
        tool_id=MEMORY_SEARCH_ID,
        tool_version="1.1.0",
        display_name="Search Memories",
        description=(
            "Search authorized active, historical, or range memories using MOD-10 hybrid "
            "retrieval (PostgreSQL FTS, pgvector, relational graph, and bitemporal branches "
            "fused via RRF) gated through PostgreSQL tombstones and fail-closed MOD-09 OpenFGA checks."
        ),
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "query": {"type": "string", "maxLength": 500},
                "subject_entity_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 200},
                    "maxItems": 20,
                },
                "visibility_scope": {
                    "type": "string",
                    "enum": ["private_user", "shared_tenant", "custom_acl"],
                },
                "temporal_mode": {
                    "type": "string",
                    "enum": ["CURRENT", "HISTORICAL", "RANGE"],
                },
                "as_of": {"type": "string"},
                "valid_from": {"type": "string"},
                "valid_to": {"type": "string"},
                "as_of_recorded_ts": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 25},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "temporal_mode": {"type": "string"},
                "count": {"type": "integer", "minimum": 0},
                "failed_closed": {"type": "boolean"},
                "degraded": {"type": "boolean"},
                "degraded_branches": {
                    "type": "array",
                    "items": {"type": "string"},
                },
                "activated_branches": {
                    "type": "array",
                    "items": {"type": "string"},
                },
                "reranker": {"type": "string"},
                "reason": {"type": "string"},
                "graph_context": {
                    "type": ["object", "null"],
                    "properties": {
                        "entities": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "entity_id": {"type": "string"},
                                    "entity_type": {"type": "string"},
                                    "labels": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                    "source_memory_unit_ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                },
                                "required": [
                                    "entity_id",
                                    "entity_type",
                                    "labels",
                                    "source_memory_unit_ids",
                                ],
                                "additionalProperties": False,
                            },
                        },
                        "paths": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "entity_ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                    "predicates": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                    "source_memory_unit_ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                },
                                "required": [
                                    "entity_ids",
                                    "predicates",
                                    "source_memory_unit_ids",
                                ],
                                "additionalProperties": False,
                            },
                        },
                    },
                    "required": ["entities", "paths"],
                    "additionalProperties": False,
                },
                "memories": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "memory_unit_id": {"type": "string"},
                            "content": {"type": ["string", "null"]},
                            "summary": {"type": ["string", "null"]},
                            "visibility_scope": {"type": "string"},
                            "subject_entity_ids": {
                                "type": "array",
                                "items": {"type": "string"},
                            },
                            "trust_tier": {"type": "string"},
                            "confidence": {"type": "number"},
                            "confirmation_count": {"type": "integer"},
                            "resolution_origin": {"type": "string"},
                            "valid_from": {"type": "string"},
                            "valid_to": {"type": ["string", "null"]},
                            "recorded_from": {"type": "string"},
                            "recorded_to": {"type": ["string", "null"]},
                            "score": {"type": "number"},
                            "rank": {"type": "integer", "minimum": 1},
                            "contributing_branches": {
                                "type": "array",
                                "items": {"type": "string"},
                            },
                            "branch_ranks": {
                                "type": "object",
                                "additionalProperties": {"type": "integer"},
                            },
                            "source_provenance": {"type": ["string", "null"]},
                            "corroborating_provenance": {
                                "type": "array",
                                "items": {"type": "string"},
                            },
                        },
                        "required": [
                            "memory_unit_id",
                            "visibility_scope",
                            "trust_tier",
                            "resolution_origin",
                        ],
                        "additionalProperties": False,
                    },
                },
            },
            "required": ["temporal_mode", "count", "failed_closed", "reason", "memories"],
            "additionalProperties": False,
        },
        semantic_argument_fields=(
            "query",
            "subject_entity_ids",
            "visibility_scope",
            "temporal_mode",
            "as_of",
            "valid_from",
            "valid_to",
            "as_of_recorded_ts",
            "limit",
        ),
    )


def build_memory_forget_definition() -> ToolDefinition:
    """Build MOD-07 ``ToolDefinition`` for ``memory.forget`` (``LOW_RISK_WRITE`` confirmation init)."""
    return ToolDefinition(
        tool_id=MEMORY_FORGET_ID,
        tool_version="1.0.0",
        display_name="Request Memory Deletion",
        description=(
            "Initiate a user-confirmed deletion request for one or more authorized memories. "
            "Never deletes immediately; creates a bound confirmation or disambiguation request."
        ),
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        idempotency_window_seconds=3600,
        input_schema={
            "type": "object",
            "properties": {
                "memory_unit_id": {"type": "string"},
                "query": {"type": "string", "minLength": 1, "maxLength": 500},
                "subject_entity_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 200},
                    "maxItems": 20,
                },
                "reason": {"type": "string", "maxLength": 240},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "status": {
                    "type": "string",
                    "enum": ["NOT_FOUND", "CONFIRMATION_REQUIRED", "DISAMBIGUATION_REQUIRED"],
                },
                "candidate_id": {"type": ["string", "null"]},
                "interaction_id": {"type": ["string", "null"]},
                "target_memory_unit_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                },
                "candidates": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "memory_unit_id": {"type": "string"},
                            "summary": {"type": "string"},
                            "visibility_scope": {"type": "string"},
                            "content_hash": {"type": "string"},
                        },
                        "required": ["memory_unit_id", "summary", "visibility_scope", "content_hash"],
                        "additionalProperties": False,
                    },
                },
                "reason": {"type": "string"},
                "idempotent_replay": {"type": "boolean"},
            },
            "required": [
                "status",
                "target_memory_unit_ids",
                "candidates",
                "reason",
                "idempotent_replay",
            ],
            "additionalProperties": False,
        },
        semantic_argument_fields=("memory_unit_id", "query", "subject_entity_ids", "reason"),
    )


def _parse_optional_dt(value: Any, field_name: str) -> datetime | None:
    if value is None:
        return None
    try:
        dt = datetime.fromisoformat(str(value))
    except ValueError as exc:
        raise TerminalToolError(
            f"Invalid ISO-8601 timestamp for {field_name}",
            error_code="INVALID_TIMESTAMP",
        ) from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise TerminalToolError(
            f"{field_name} must include a timezone offset",
            error_code="INVALID_TIMESTAMP",
        )
    return dt


def _parse_optional_uuid(value: Any, field_name: str) -> UUID | None:
    if value is None:
        return None
    try:
        return UUID(str(value))
    except ValueError as exc:
        raise TerminalToolError(
            f"Invalid UUID for {field_name}",
            error_code="INVALID_UUID",
        ) from exc


def _build_memory_search_adapter(
    effective_retriever: MemoryRetrievalPort,
):
    """Build the MOD-08 tool adapter callable for ``memory.search``."""

    def _memory_search_adapter(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        auth_ctx = MemoryAuthContext(
            tenant_id=ctx.tenant_id,
            actor_user_id=ctx.actor_user_id,
            actor_principal=format_ref("user", ctx.actor_user_id),
            correlation_id=ctx.correlation_id,
        )
        raw_query = str(arguments.get("query") or "").strip()
        subjects = tuple(str(s) for s in (arguments.get("subject_entity_ids") or ()))
        vis_scope = (
            VisibilityScope(str(arguments["visibility_scope"]))
            if arguments.get("visibility_scope") is not None
            else None
        )
        raw_mode = arguments.get("temporal_mode")
        as_of_dt = _parse_optional_dt(arguments.get("as_of"), "as_of")
        valid_from_dt = _parse_optional_dt(arguments.get("valid_from"), "valid_from")
        valid_to_dt = _parse_optional_dt(arguments.get("valid_to"), "valid_to")
        as_of_recorded_dt = _parse_optional_dt(
            arguments.get("as_of_recorded_ts"), "as_of_recorded_ts"
        )
        limit = int(arguments.get("limit", 10))

        explicit_temporal: TemporalConstraint | None = None
        has_explicit_temporal = any(
            v is not None
            for v in (raw_mode, as_of_dt, valid_from_dt, valid_to_dt, as_of_recorded_dt)
        )
        if has_explicit_temporal:
            mode = TemporalQueryMode(str(raw_mode or TemporalQueryMode.CURRENT.value))
            if mode == TemporalQueryMode.RANGE:
                if valid_from_dt is None or valid_to_dt is None:
                    raise TerminalToolError(
                        "RANGE memory.search requires both valid_from and valid_to timestamps",
                        error_code="INVALID_TEMPORAL_RANGE",
                    )
                try:
                    explicit_temporal = TemporalConstraint(
                        mode=TemporalQueryMode.RANGE,
                        range_start=valid_from_dt,
                        range_end=valid_to_dt,
                        as_of_recorded_ts=as_of_recorded_dt,
                    )
                except ValueError as exc:
                    raise TerminalToolError(
                        str(exc), error_code="INVALID_TEMPORAL_RANGE"
                    ) from exc
            elif mode == TemporalQueryMode.HISTORICAL:
                explicit_temporal = TemporalConstraint(
                    mode=TemporalQueryMode.HISTORICAL,
                    target_ts=as_of_dt,
                    as_of_recorded_ts=as_of_recorded_dt,
                )
            else:
                explicit_temporal = TemporalConstraint(
                    mode=TemporalQueryMode.CURRENT,
                    target_ts=as_of_dt,
                    as_of_recorded_ts=as_of_recorded_dt,
                )
        elif not raw_query:
            # Filter-only search (no free-text query): run CURRENT temporal listing cleanly.
            explicit_temporal = TemporalConstraint(mode=TemporalQueryMode.CURRENT)

        try:
            res = effective_retriever.retrieve(
                query=raw_query,
                auth_ctx=auth_ctx,
                limit=limit,
                subject_entity_ids=subjects,
                temporal_constraint=explicit_temporal,
                visibility_scope=vis_scope,
            )
        except MemoryAuthorizationUnavailableError as exc:
            raise SafeRetryableToolError(
                str(exc), error_code="MEMORY_AUTHZ_UNAVAILABLE"
            ) from exc
        except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_AUTHZ_DENIED") from exc
        except ValueError as exc:
            raise TerminalToolError(str(exc), error_code="INVALID_SEARCH_ARGUMENTS") from exc

        # CRITICAL: Failed-closed authorization MUST NOT become an ordinary empty search result
        # that could mislead the agent into believing no memories exist.
        if res.failed_closed:
            if "MemoryAuthorizationError" in res.reason or "AUTHZ_DENIED" in res.reason:
                raise TerminalToolError(
                    f"Memory search authorization denied ({res.reason})",
                    error_code="MEMORY_AUTHZ_DENIED",
                )
            raise SafeRetryableToolError(
                f"Memory search failed closed because authorization could not be verified ({res.reason})",
                error_code="MEMORY_AUTHZ_UNAVAILABLE",
            )

        resolved_mode = (
            res.query_plan.temporal_constraint.mode.value
            if res.query_plan.temporal_constraint is not None
            else TemporalQueryMode.CURRENT.value
        )

        graph_context: dict[str, Any] | None = None
        if res.graph_traversal is not None and (
            res.graph_traversal.entities or res.graph_traversal.paths
        ):
            graph_context = {
                "entities": [
                    {
                        "entity_id": ent.entity_id,
                        "entity_type": ent.entity_type,
                        "labels": list(ent.labels),
                        "source_memory_unit_ids": [str(m) for m in ent.source_memory_unit_ids],
                    }
                    for ent in res.graph_traversal.entities
                ],
                "paths": [
                    {
                        "entity_ids": list(path.entity_ids),
                        "predicates": [e.predicate for e in path.edges],
                        "source_memory_unit_ids": [str(m) for m in path.source_memory_unit_ids],
                    }
                    for path in res.graph_traversal.paths
                ],
            }

        return {
            "temporal_mode": resolved_mode,
            "count": len(res.items),
            "failed_closed": False,
            "degraded": res.degraded,
            "degraded_branches": list(res.degraded_branches),
            "activated_branches": list(res.activated_branches),
            "reranker": res.reranker_name,
            "reason": res.reason,
            "graph_context": graph_context,
            "memories": [
                {
                    "memory_unit_id": str(cand.memory_unit_id),
                    "content": cand.unit.content,
                    "summary": cand.unit.summary,
                    "visibility_scope": cand.visibility_scope.value,
                    "subject_entity_ids": list(cand.unit.subject_entity_ids),
                    "trust_tier": cand.trust_tier.value,
                    "confidence": float(cand.unit.confidence),
                    "confirmation_count": int(cand.unit.confirmation_count),
                    "resolution_origin": cand.unit.resolution_origin.value,
                    "valid_from": cand.valid_from.isoformat(),
                    "valid_to": cand.valid_to.isoformat() if cand.valid_to is not None else None,
                    "recorded_from": cand.recorded_from.isoformat(),
                    "recorded_to": (
                        cand.recorded_to.isoformat() if cand.recorded_to is not None else None
                    ),
                    "score": float(cand.fused_score),
                    "rank": int(cand.fused_rank),
                    "contributing_branches": list(cand.contributing_branches),
                    "branch_ranks": dict(cand.branch_ranks),
                    "source_provenance": cand.source_provenance,
                    "corroborating_provenance": list(cand.corroborating_provenance),
                }
                for cand in res.items
            ],
        }

    return _memory_search_adapter


def register_memory_search_tool(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    *,
    retriever: MemoryRetrievalPort,
    actor: str = "system:memory_tools",
) -> None:
    """Register ONLY ``memory.search`` in MOD-07 & MOD-08 for active M6.4 Agent Runtime use.

    Deliberately keeps ``memory.remember`` and ``memory.forget`` unregistered/deferred from the
    live Telegram agent until their bound LangGraph clarification/confirmation lifecycle is wired.
    """
    tool_registry.register_tool(build_memory_search_definition(), actor=actor)
    gateway.register_adapter(MEMORY_SEARCH_ID, _build_memory_search_adapter(retriever))


def register_memory_tools(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    resolution_engine: MemoryResolutionEngine,
    *,
    retriever: MemoryRetrievalPort | None = None,
    task_manager: TaskManager | None = None,
    actor: str = "system:memory_tools",
) -> None:
    """Register ``memory.remember``, ``memory.search``, and ``memory.forget`` in MOD-07 & MOD-08.

    Deliberately decoupled from live Telegram owner bootstrap in M6.2/M6.3.
    """
    tool_registry.register_tool(build_memory_remember_definition(), actor=actor)
    tool_registry.register_tool(build_memory_search_definition(), actor=actor)
    tool_registry.register_tool(build_memory_forget_definition(), actor=actor)

    effective_retriever: MemoryRetrievalPort = (
        retriever
        if retriever is not None
        else resolution_engine.store.build_default_retriever()
    )

    def _auth_ctx_from_tool_ctx(ctx: ToolExecutionContext) -> MemoryAuthContext:
        return MemoryAuthContext(
            tenant_id=ctx.tenant_id,
            actor_user_id=ctx.actor_user_id,
            actor_principal=format_ref("user", ctx.actor_user_id),
            correlation_id=ctx.correlation_id,
        )

    def _maybe_prepare_interaction(
        *,
        ctx: ToolExecutionContext,
        candidate_id: UUID,
    ) -> UUID | None:
        if task_manager is None:
            return None
        task = task_manager.get_task(ctx.task_id)
        if task is None or task.claimed_by_worker_id is None:
            return None
        _, interaction_id = resolution_engine.open_clarification_interaction(
            task_manager=task_manager,
            tenant_id=ctx.tenant_id,
            candidate_id=candidate_id,
            task_id=ctx.task_id,
            worker_id=task.claimed_by_worker_id,
            claim_epoch=task.claim_epoch,
            logical_interaction_key=f"memory-clarification:{candidate_id}",
            correlation_id=ctx.correlation_id,
        )
        return interaction_id

    def _memory_remember_adapter(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        auth_ctx = _auth_ctx_from_tool_ctx(ctx)
        raw_entities = arguments.get("graph_entities") or ()
        raw_edges = arguments.get("graph_edges") or ()
        graph_entities = tuple(
            GraphEntityAssertionInput(
                entity_id=str(e["entity_id"]),
                entity_type=str(e["entity_type"]),
                canonical_key=str(e["canonical_key"]),
                label=str(e.get("label") or ""),
                attributes=(
                    {
                        k: v
                        for k, v in dict(e["attributes"]).items()
                        if k != ORBI_ASSERTION_META_KEY
                    }
                    if isinstance(e.get("attributes"), Mapping)
                    else {}
                ),
            )
            for e in raw_entities
        )
        graph_edges = tuple(
            GraphEdgeInput(
                from_entity_id=str(e["from_entity_id"]),
                predicate=str(e["predicate"]),
                to_entity_id=str(e["to_entity_id"]),
                attributes=dict(e.get("attributes") or {}),
                valid_from=_parse_optional_dt(e.get("valid_from"), "graph_edges.valid_from"),
                valid_to=_parse_optional_dt(e.get("valid_to"), "graph_edges.valid_to"),
            )
            for e in raw_edges
        )
        custom_readers = tuple(
            _parse_optional_uuid(uid, "custom_reader_user_ids")
            for uid in (arguments.get("custom_reader_user_ids") or ())
        )
        candidate = MemoryCandidateInput(
            content=str(arguments["content"]),
            summary=str(arguments.get("summary") or ""),
            subject_entity_ids=tuple(str(s) for s in (arguments.get("subject_entity_ids") or ())),
            proposed_visibility=(
                VisibilityScope(str(arguments["proposed_visibility"]))
                if arguments.get("proposed_visibility") is not None
                else None
            ),
            explicit_user_confirmation=bool(arguments.get("explicit_user_confirmation", False)),
            category=(str(arguments["category"]) if arguments.get("category") is not None else None),
            is_sensitive=bool(arguments.get("is_sensitive", False)),
            custom_reader_user_ids=tuple(u for u in custom_readers if u is not None),
            source_provenance=str(arguments.get("source_provenance") or "tool:memory.remember"),
            trust_tier=TrustTier(str(arguments.get("trust_tier") or TrustTier.USER_EXPLICIT.value)),
            confidence=float(arguments.get("confidence", 1.0)),
            source_task_id=ctx.task_id,
            valid_from=_parse_optional_dt(arguments.get("valid_from"), "valid_from"),
            valid_to=_parse_optional_dt(arguments.get("valid_to"), "valid_to"),
            proposed_outcome=(
                ResolutionOutcome(str(arguments["proposed_outcome"]))
                if arguments.get("proposed_outcome") is not None
                else None
            ),
            target_memory_unit_id=_parse_optional_uuid(
                arguments.get("target_memory_unit_id"),
                "target_memory_unit_id",
            ),
            graph_entities=graph_entities,
            graph_edges=graph_edges,
        )

        try:
            res = resolution_engine.resolve_candidate(
                auth_ctx=auth_ctx,
                candidate=candidate,
                idempotency_key=ctx.action_idempotency_key,
            )
        except MemoryAuthorizationUnavailableError as exc:
            raise SafeRetryableToolError(
                str(exc), error_code="MEMORY_AUTHZ_UNAVAILABLE"
            ) from exc
        except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_AUTHZ_DENIED") from exc
        except (MemoryResolutionError, ValueError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_RESOLUTION_ERROR") from exc

        interaction_id = res.interaction_id
        if (
            res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
            and res.candidate is not None
            and interaction_id is None
        ):
            interaction_id = _maybe_prepare_interaction(
                ctx=ctx,
                candidate_id=res.candidate.candidate_id,
            )

        return {
            "outcome": res.outcome.value,
            "memory_unit_id": (
                str(res.memory_unit.memory_unit_id) if res.memory_unit is not None else None
            ),
            "superseded_memory_unit_id": (
                str(res.superseded_memory_unit_id)
                if res.superseded_memory_unit_id is not None
                else None
            ),
            "candidate_id": (
                str(res.candidate.candidate_id) if res.candidate is not None else None
            ),
            "interaction_id": str(interaction_id) if interaction_id is not None else None,
            "visibility_scope": (
                res.memory_unit.visibility_scope.value
                if res.memory_unit is not None
                else (res.candidate.visibility_scope.value if res.candidate is not None else None)
            ),
            "sync_state": (
                res.memory_unit.sync_state.value if res.memory_unit is not None else None
            ),
            "confirmation_count": (
                res.memory_unit.confirmation_count if res.memory_unit is not None else None
            ),
            "reason": res.reason,
            "idempotent_replay": res.idempotent_replay,
        }

    _memory_search_adapter = _build_memory_search_adapter(effective_retriever)

    def _memory_forget_adapter(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        auth_ctx = _auth_ctx_from_tool_ctx(ctx)
        target_id = _parse_optional_uuid(arguments.get("memory_unit_id"), "memory_unit_id")
        query = str(arguments["query"]) if arguments.get("query") is not None else None
        subjects = tuple(str(s) for s in (arguments.get("subject_entity_ids") or ()))
        reason = str(arguments.get("reason") or "")

        if target_id is None and not (query and query.strip()) and not subjects:
            raise TerminalToolError(
                "memory.forget requires memory_unit_id, query, or subject_entity_ids",
                error_code="INVALID_FORGET_ARGUMENTS",
            )

        try:
            init_res = resolution_engine.initiate_forget_confirmation(
                auth_ctx=auth_ctx,
                memory_unit_id=target_id,
                query=query,
                subject_entity_ids=subjects,
                reason=reason,
                source_task_id=ctx.task_id,
                idempotency_key=ctx.action_idempotency_key,
            )
        except MemoryAuthorizationUnavailableError as exc:
            raise SafeRetryableToolError(
                str(exc), error_code="MEMORY_AUTHZ_UNAVAILABLE"
            ) from exc
        except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_DELETER_DENIED") from exc
        except ValueError as exc:
            raise TerminalToolError(str(exc), error_code="INVALID_FORGET_ARGUMENTS") from exc

        interaction_id = init_res.interaction_id
        if init_res.candidate is not None and interaction_id is None:
            interaction_id = _maybe_prepare_interaction(
                ctx=ctx,
                candidate_id=init_res.candidate.candidate_id,
            )

        return {
            "status": init_res.status,
            "candidate_id": (
                str(init_res.candidate.candidate_id) if init_res.candidate is not None else None
            ),
            "interaction_id": str(interaction_id) if interaction_id is not None else None,
            "target_memory_unit_ids": [str(m) for m in init_res.target_memory_unit_ids],
            "candidates": list(init_res.candidate_summaries),
            "reason": init_res.reason,
            "idempotent_replay": init_res.idempotent_replay,
        }

    gateway.register_adapter(MEMORY_REMEMBER_ID, _memory_remember_adapter)
    gateway.register_adapter(MEMORY_SEARCH_ID, _memory_search_adapter)
    gateway.register_adapter(MEMORY_FORGET_ID, _memory_forget_adapter)


def register_memory_curation_tools(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    resolution_engine: MemoryResolutionEngine,
    *,
    retriever: MemoryRetrievalPort | None = None,
    task_manager: TaskManager | None = None,
    audit_service: AuditService | None = None,
    clarification_ttl_seconds: int = 86400,
    actor: str = "system:memory_curation",
) -> None:
    """Register hardened Stage 2B memory curation tools (``memory.search@1.1.0``, ``memory.remember@1.1.0``, ``memory.forget@1.0.0``).

    Enforces Option 2B-1 trust/provenance hardening, Tier-A rejection, Tier-B standalone confirmation,
    tombstone re-remember standalone confirmation, hybrid retrieval forget fallback, and non-suspending
    Stage 2A standalone clarification interactions.
    """
    tool_registry.register_tool(build_memory_search_definition(), actor=actor)
    tool_registry.register_tool(build_memory_remember_v11_definition(), actor=actor)
    tool_registry.register_tool(build_memory_forget_definition(), actor=actor)

    effective_retriever: MemoryRetrievalPort = (
        retriever
        if retriever is not None
        else resolution_engine.store.build_default_retriever()
    )
    effective_audit = audit_service or getattr(resolution_engine, "_audit_service", None)

    def _auth_ctx_from_tool_ctx(ctx: ToolExecutionContext) -> MemoryAuthContext:
        return MemoryAuthContext(
            tenant_id=ctx.tenant_id,
            actor_user_id=ctx.actor_user_id,
            actor_principal=format_ref("user", ctx.actor_user_id),
            correlation_id=ctx.correlation_id,
        )

    def _open_standalone_interaction(
        *,
        ctx: ToolExecutionContext,
        candidate_id: UUID,
    ) -> UUID | None:
        if task_manager is None:
            return None
        _, interaction_id = resolution_engine.open_standalone_clarification_interaction(
            task_manager=task_manager,
            tenant_id=ctx.tenant_id,
            candidate_id=candidate_id,
            task_id=ctx.task_id,
            logical_interaction_key=f"memory-clarification:{candidate_id}",
            ttl_seconds=clarification_ttl_seconds,
            correlation_id=ctx.correlation_id,
        )
        return interaction_id

    def _memory_remember_v11_adapter(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        forbidden_present = sorted(_FORBIDDEN_REMEMBER_V11_KEYS.intersection(arguments.keys()))
        if forbidden_present:
            raise TerminalToolError(
                f"Forbidden privileged memory argument(s): {', '.join(forbidden_present)}",
                error_code="FORBIDDEN_MEMORY_PRIVILEGE_ARGUMENT",
            )

        auth_ctx = _auth_ctx_from_tool_ctx(ctx)
        content = str(arguments["content"]).strip()
        summary = str(arguments.get("summary") or "").strip()
        if not content:
            raise TerminalToolError(
                "Memory content must not be empty",
                error_code="INVALID_MEMORY_CONTENT",
            )

        # Deterministic MOD-10 sensitivity classification (Tier-A hard reject; Tier-B one-way latch).
        sensitivity = assess_memory_sensitivity(
            f"{content}\n{summary}" if summary else content,
            llm_flagged_sensitive=bool(arguments.get("is_sensitive", False)),
            sensitive_policy="skip",
        )
        if sensitivity.has_tier_a_secret:
            if effective_audit is not None:
                effective_audit.record_event(
                    correlation_id=ctx.correlation_id,
                    tenant_id=ctx.tenant_id,
                    task_id=ctx.task_id,
                    event_type="memory.remember.tier_a_secret_blocked",
                    actor=auth_ctx.actor_principal,
                    outcome=AuditOutcome.DENIED,
                    details={
                        "tool_id": MEMORY_REMEMBER_ID,
                        "tool_version": MEMORY_REMEMBER_V11_VERSION,
                        "reasons": list(sensitivity.reasons),
                    },
                )
            raise TerminalToolError(
                "Memory content contains a secret, password, or credential and cannot be stored.",
                error_code="MEMORY_SECRET_BLOCKED",
            )

        raw_entities = arguments.get("graph_entities") or ()
        raw_edges = arguments.get("graph_edges") or ()
        graph_entities = tuple(
            GraphEntityAssertionInput(
                entity_id=str(e["entity_id"]),
                entity_type=str(e["entity_type"]),
                canonical_key=str(e["canonical_key"]),
                label=str(e.get("label") or ""),
                attributes=(
                    {
                        k: v
                        for k, v in dict(e["attributes"]).items()
                        if k != ORBI_ASSERTION_META_KEY
                    }
                    if isinstance(e.get("attributes"), Mapping)
                    else {}
                ),
            )
            for e in raw_entities
        )
        graph_edges = tuple(
            GraphEdgeInput(
                from_entity_id=str(e["from_entity_id"]),
                predicate=str(e["predicate"]),
                to_entity_id=str(e["to_entity_id"]),
                attributes=dict(e.get("attributes") or {}),
                valid_from=_parse_optional_dt(e.get("valid_from"), "graph_edges.valid_from"),
                valid_to=_parse_optional_dt(e.get("valid_to"), "graph_edges.valid_to"),
            )
            for e in raw_edges
        )

        # Option 2B-1: adapter ALWAYS stamps USER_INFERRED, explicit_user_confirmation=False,
        # allow_auto_supersede=False, and task-derived provenance. Only MOD-10 elevates to USER_EXPLICIT
        # after an authenticated user confirmation button tap.
        requested_visibility = (
            VisibilityScope(str(arguments["proposed_visibility"]))
            if arguments.get("proposed_visibility") is not None
            else VisibilityScope.PRIVATE_USER
        )
        if sensitivity.is_tier_b_sensitive:
            effective_visibility = VisibilityScope.PRIVATE_USER
        else:
            effective_visibility = requested_visibility

        candidate = MemoryCandidateInput(
            content=content,
            summary=summary or content[:200],
            subject_entity_ids=tuple(str(s) for s in (arguments.get("subject_entity_ids") or ())),
            proposed_visibility=effective_visibility,
            explicit_user_confirmation=False,
            category=(str(arguments["category"]) if arguments.get("category") is not None else None),
            is_sensitive=bool(sensitivity.is_tier_b_sensitive),
            custom_reader_user_ids=(),
            source_provenance=f"tool:memory.remember:task:{ctx.task_id}",
            trust_tier=TrustTier.USER_INFERRED,
            confidence=0.9,
            source_task_id=ctx.task_id,
            valid_from=_parse_optional_dt(arguments.get("valid_from"), "valid_from"),
            valid_to=_parse_optional_dt(arguments.get("valid_to"), "valid_to"),
            proposed_outcome=(
                ResolutionOutcome(str(arguments["proposed_outcome"]))
                if arguments.get("proposed_outcome") is not None
                else None
            ),
            target_memory_unit_id=_parse_optional_uuid(
                arguments.get("target_memory_unit_id"),
                "target_memory_unit_id",
            ),
            graph_entities=graph_entities,
            graph_edges=graph_edges,
            allow_auto_supersede=False,
        )

        try:
            # Decision 2: Tier-B sensitive personal info ALWAYS requires explicit standalone confirmation
            # before persistence, and commits strictly as sensitive + PRIVATE_USER (never auto-shared).
            if sensitivity.is_tier_b_sensitive:
                res = resolution_engine.quarantine_confirmation_candidate(
                    auth_ctx=auth_ctx,
                    candidate=candidate,
                    visibility_scope=VisibilityScope.PRIVATE_USER,
                    operation=ClarificationOperation.MEMORY_RESOLUTION,
                    reason="TIER_B_SENSITIVE_CONFIRMATION_REQUIRED",
                    idempotency_key=ctx.action_idempotency_key,
                )
            else:
                res = resolution_engine.resolve_candidate(
                    auth_ctx=auth_ctx,
                    candidate=candidate,
                    idempotency_key=ctx.action_idempotency_key,
                )
                # Explicit user request to re-remember a tombstoned fact routes to standalone confirmation
                # (never mutates/reactivates the tombstone; confirmation creates a fresh USER_EXPLICIT unit).
                if res.outcome == ResolutionOutcome.SUPPRESSED_TOMBSTONED:
                    res = resolution_engine.quarantine_confirmation_candidate(
                        auth_ctx=auth_ctx,
                        candidate=candidate,
                        visibility_scope=VisibilityScope.PRIVATE_USER,
                        operation=ClarificationOperation.MEMORY_RESOLUTION,
                        reason="TOMBSTONED_MEMORY_REREMEMBER_CONFIRMATION_REQUIRED",
                        idempotency_key=f"reremember:{ctx.action_idempotency_key}",
                    )
        except MemoryAuthorizationUnavailableError as exc:
            raise SafeRetryableToolError(
                str(exc), error_code="MEMORY_AUTHZ_UNAVAILABLE"
            ) from exc
        except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_AUTHZ_DENIED") from exc
        except (MemoryResolutionError, ValueError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_RESOLUTION_ERROR") from exc

        interaction_id = res.interaction_id
        if (
            res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
            and res.candidate is not None
            and interaction_id is None
        ):
            interaction_id = _open_standalone_interaction(
                ctx=ctx,
                candidate_id=res.candidate.candidate_id,
            )

        saved = res.outcome in (ResolutionOutcome.CREATE, ResolutionOutcome.REINFORCE) and res.memory_unit is not None
        confirmation_required = res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        return {
            "outcome": res.outcome.value,
            "saved": saved,
            "confirmation_required": confirmation_required,
            "memory_unit_id": (
                str(res.memory_unit.memory_unit_id) if res.memory_unit is not None else None
            ),
            "superseded_memory_unit_id": (
                str(res.superseded_memory_unit_id)
                if res.superseded_memory_unit_id is not None
                else None
            ),
            "candidate_id": (
                str(res.candidate.candidate_id) if res.candidate is not None else None
            ),
            "interaction_id": str(interaction_id) if interaction_id is not None else None,
            "visibility_scope": (
                res.memory_unit.visibility_scope.value
                if res.memory_unit is not None
                else (res.candidate.visibility_scope.value if res.candidate is not None else None)
            ),
            "sync_state": (
                res.memory_unit.sync_state.value if res.memory_unit is not None else None
            ),
            "confirmation_count": (
                res.memory_unit.confirmation_count if res.memory_unit is not None else None
            ),
            "reason": res.reason,
            "idempotent_replay": res.idempotent_replay,
        }

    _memory_search_adapter = _build_memory_search_adapter(effective_retriever)

    def _memory_forget_curation_adapter(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        auth_ctx = _auth_ctx_from_tool_ctx(ctx)
        target_id = _parse_optional_uuid(arguments.get("memory_unit_id"), "memory_unit_id")
        query = str(arguments["query"]) if arguments.get("query") is not None else None
        subjects = tuple(str(s) for s in (arguments.get("subject_entity_ids") or ()))
        reason = str(arguments.get("reason") or "")

        if target_id is None and not (query and query.strip()) and not subjects:
            raise TerminalToolError(
                "memory.forget requires memory_unit_id, query, or subject_entity_ids",
                error_code="INVALID_FORGET_ARGUMENTS",
            )

        try:
            init_res = resolution_engine.initiate_forget_confirmation(
                auth_ctx=auth_ctx,
                memory_unit_id=target_id,
                query=query,
                subject_entity_ids=subjects,
                reason=reason,
                source_task_id=ctx.task_id,
                idempotency_key=ctx.action_idempotency_key,
                retriever=effective_retriever,
            )
        except MemoryAuthorizationUnavailableError as exc:
            raise SafeRetryableToolError(
                str(exc), error_code="MEMORY_AUTHZ_UNAVAILABLE"
            ) from exc
        except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
            raise TerminalToolError(str(exc), error_code="MEMORY_DELETER_DENIED") from exc
        except ValueError as exc:
            raise TerminalToolError(str(exc), error_code="INVALID_FORGET_ARGUMENTS") from exc

        interaction_id = init_res.interaction_id
        if init_res.candidate is not None and interaction_id is None:
            interaction_id = _open_standalone_interaction(
                ctx=ctx,
                candidate_id=init_res.candidate.candidate_id,
            )

        return {
            "status": init_res.status,
            "candidate_id": (
                str(init_res.candidate.candidate_id) if init_res.candidate is not None else None
            ),
            "interaction_id": str(interaction_id) if interaction_id is not None else None,
            "target_memory_unit_ids": [str(m) for m in init_res.target_memory_unit_ids],
            "candidates": list(init_res.candidate_summaries),
            "reason": init_res.reason,
            "idempotent_replay": init_res.idempotent_replay,
        }

    gateway.register_adapter(MEMORY_SEARCH_ID, _memory_search_adapter)
    gateway.register_adapter(MEMORY_REMEMBER_ID, _memory_remember_v11_adapter)
    gateway.register_adapter(MEMORY_FORGET_ID, _memory_forget_curation_adapter)
