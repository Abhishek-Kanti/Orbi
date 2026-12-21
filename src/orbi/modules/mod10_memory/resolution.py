"""MOD-10: M6.2 Memory Resolution Engine, Quarantine, Clarification, and Confirmation Workflows."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod03_tasks import (
    InteractionStatus,
    InteractionType,
    OutboxEventType,
    PresentationKind,
    TaskManager,
    WaitingReason,
)
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryClarificationBindingError,
    MemoryDeletionError,
    MemoryNotFoundError,
    MemoryResolutionError,
    MemoryTenantMismatchError,
)
from orbi.modules.mod10_memory.models import (
    ClarificationCandidateStatus,
    ClarificationDecisionAction,
    ClarificationDecisionResult,
    ClarificationOperation,
    DeletionRequestRecord,
    DeletionState,
    ForgetConfirmationInitResult,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryResolutionCandidateRecord,
    MemoryResolutionResult,
    MemoryUnit,
    ProvisionalEdgeMention,
    ProvisionalEntityMention,
    ResolutionOrigin,
    ResolutionOutcome,
    ResolvedEntityMention,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    normalize_memory_category,
)
from orbi.modules.mod10_memory.ports import ORBI_ASSERTION_META_KEY, MemoryRetrievalPort
from orbi.modules.mod10_memory.store import (
    MemoryFoundationStore,
    _MEMORY_UNIT_COLUMNS,
    _row_to_memory_unit,
    compute_canonical_memory_content_hash,
    compute_memory_content_hash,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory")

_CANDIDATE_COLUMNS = """
    candidate_id,
    tenant_id,
    created_by_user_id,
    owner_principal,
    subject_entity_ids,
    visibility_scope,
    sharing_basis,
    is_sensitive,
    proposed_content,
    proposed_summary,
    proposed_valid_from,
    proposed_valid_to,
    original_source_provenance,
    original_trust_tier,
    confidence,
    conflicting_memory_unit_ids,
    proposed_outcome,
    interaction_id,
    status,
    source_task_id,
    proposed_metadata,
    resolved_memory_unit_id,
    resolved_deletion_request_id,
    resolution_reason,
    created_at,
    updated_at
"""

_TRUST_RANK: dict[TrustTier, int] = {
    TrustTier.UNTRUSTED_EXTERNAL: 1,
    TrustTier.USER_INFERRED: 2,
    TrustTier.USER_EXPLICIT: 3,
    TrustTier.SYSTEM_VERIFIED: 4,
}

_LOW_CONFIDENCE_CLARIFICATION_THRESHOLD = 0.65

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _normalize_text(text: str) -> str:
    return " ".join(text.strip().lower().split())


def _clamp_button_label(text: str, max_len: int = 64) -> str:
    cleaned = " ".join(str(text or "").strip().split())
    if len(cleaned) <= max_len:
        return cleaned
    if max_len <= 3:
        return cleaned[:max_len]
    return cleaned[: max_len - 3].rstrip() + "..."


def _tokenize(text: str) -> set[str]:
    return set(_TOKEN_RE.findall(text.lower()))


def _canonical_token_sequence(text: str) -> tuple[str, ...]:
    return tuple(_TOKEN_RE.findall(text.lower()))


def _are_semantically_equivalent(existing_content: str | None, candidate_content: str) -> bool:
    """Establish deterministic canonical semantic equivalence between two fact statements."""
    if not existing_content:
        return False
    existing_norm = _normalize_text(existing_content)
    cand_norm = _normalize_text(candidate_content)
    if not existing_norm or not cand_norm:
        return False
    if existing_norm == cand_norm:
        return True
    existing_seq = _canonical_token_sequence(existing_norm)
    cand_seq = _canonical_token_sequence(cand_norm)
    return bool(existing_seq) and existing_seq == cand_seq


def _are_temporal_scopes_compatible(
    existing: MemoryUnit,
    candidate_valid_from: datetime,
    candidate_valid_to: datetime | None,
) -> bool:
    """Verify whether a corroborating candidate has a temporal scope compatible with ``existing``.

    - Both open-ended (``valid_to is None``): compatible current-state corroboration.
    - Open-ended existing vs bounded candidate (or bounded existing vs open-ended candidate):
      incompatible (asserting a time-bounded end or re-opening a closed fact is a temporal change,
      not pure reinforcement).
    - Both bounded: compatible only if intervals ``[valid_from, valid_to]`` overlap.
    """
    if existing.valid_to is None and candidate_valid_to is None:
        return True
    if existing.valid_to is None or candidate_valid_to is None:
        return False
    return candidate_valid_from <= existing.valid_to and candidate_valid_to >= existing.valid_from


def _sanitize_entity_attributes(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        return {}
    return {k: v for k, v in dict(raw).items() if k != ORBI_ASSERTION_META_KEY}


def _serialize_graph_entities(entities: Sequence[GraphEntityAssertionInput]) -> list[dict[str, Any]]:
    return [
        {
            "entity_id": e.entity_id,
            "entity_type": e.entity_type,
            "canonical_key": e.canonical_key,
            "label": e.label,
            "attributes": _sanitize_entity_attributes(e.attributes),
        }
        for e in entities
    ]


def _deserialize_graph_entities(raw: Any) -> tuple[GraphEntityAssertionInput, ...]:
    if not isinstance(raw, list):
        return ()
    out: list[GraphEntityAssertionInput] = []
    for item in raw:
        if isinstance(item, Mapping):
            out.append(
                GraphEntityAssertionInput(
                    entity_id=str(item["entity_id"]),
                    entity_type=str(item["entity_type"]),
                    canonical_key=str(item["canonical_key"]),
                    label=str(item.get("label") or ""),
                    attributes=_sanitize_entity_attributes(item.get("attributes")),
                )
            )
    return tuple(out)


def _serialize_graph_edges(edges: Sequence[GraphEdgeInput]) -> list[dict[str, Any]]:
    return [
        {
            "from_entity_id": e.from_entity_id,
            "predicate": e.predicate,
            "to_entity_id": e.to_entity_id,
            "attributes": dict(e.attributes),
            "valid_from": e.valid_from.isoformat() if e.valid_from else None,
            "valid_to": e.valid_to.isoformat() if e.valid_to else None,
        }
        for e in edges
    ]


def _deserialize_graph_edges(raw: Any) -> tuple[GraphEdgeInput, ...]:
    if not isinstance(raw, list):
        return ()
    out: list[GraphEdgeInput] = []
    for item in raw:
        if isinstance(item, Mapping):
            vf = datetime.fromisoformat(item["valid_from"]) if item.get("valid_from") else None
            vt = datetime.fromisoformat(item["valid_to"]) if item.get("valid_to") else None
            out.append(
                GraphEdgeInput(
                    from_entity_id=str(item["from_entity_id"]),
                    predicate=str(item["predicate"]),
                    to_entity_id=str(item["to_entity_id"]),
                    attributes=dict(item.get("attributes") or {}),
                    valid_from=vf,
                    valid_to=vt,
                )
            )
    return tuple(out)


def _row_to_candidate(row: Mapping[str, Any]) -> MemoryResolutionCandidateRecord:
    return MemoryResolutionCandidateRecord(
        candidate_id=row["candidate_id"],
        tenant_id=row["tenant_id"],
        created_by_user_id=row["created_by_user_id"],
        owner_principal=row["owner_principal"],
        subject_entity_ids=tuple(row["subject_entity_ids"] or ()),
        visibility_scope=VisibilityScope(row["visibility_scope"]),
        sharing_basis=row["sharing_basis"],
        is_sensitive=bool(row["is_sensitive"]),
        proposed_content=row["proposed_content"],
        proposed_summary=row["proposed_summary"] or "",
        proposed_valid_from=row["proposed_valid_from"],
        proposed_valid_to=row["proposed_valid_to"],
        original_source_provenance=row["original_source_provenance"],
        original_trust_tier=TrustTier(row["original_trust_tier"]),
        confidence=float(row["confidence"]),
        conflicting_memory_unit_ids=tuple(row["conflicting_memory_unit_ids"] or ()),
        proposed_outcome=row["proposed_outcome"],
        interaction_id=row["interaction_id"],
        status=ClarificationCandidateStatus(row["status"]),
        source_task_id=row["source_task_id"],
        proposed_metadata=dict(row["proposed_metadata"] or {}),
        resolved_memory_unit_id=row["resolved_memory_unit_id"],
        resolved_deletion_request_id=row["resolved_deletion_request_id"],
        resolution_reason=row["resolution_reason"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class MemoryResolutionEngine:
    """Deterministic MOD-10 Memory Resolution, Quarantine, Clarification, and Forget Confirmation Engine.

    LLMs and callers may propose candidate facts and advisory hints, but MOD-10 is the sole
    authoritative governance boundary deciding and committing PostgreSQL state, bitemporal
    versioning, quarantine isolation, MOD-03 clarification bindings, and OpenFGA convergence.
    """

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        authz_service: AuthorizationService,
        audit_service: AuditService,
    ) -> None:
        self._pools = pools
        self._store = store
        self._authz_service = authz_service
        self._audit_service = audit_service

    @property
    def store(self) -> MemoryFoundationStore:
        """Expose underlying ``MemoryFoundationStore``."""
        return self._store

    def get_candidate(
        self,
        *,
        tenant_id: UUID,
        candidate_id: UUID,
    ) -> MemoryResolutionCandidateRecord | None:
        """Fetch a quarantined clarification candidate within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_CANDIDATE_COLUMNS}
                FROM orbi_memory.memory_resolution_candidates
                WHERE tenant_id = %s AND candidate_id = %s
                """,
                (tenant_id, candidate_id),
            ).fetchone()
            return _row_to_candidate(row) if row is not None else None

    def resolve_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidateInput,
        idempotency_key: str | None = None,
    ) -> MemoryResolutionResult:
        """Deterministically resolve a candidate into one of the 6 MOD-10 outcomes."""
        cleaned_content = candidate.content.strip()
        if not cleaned_content:
            raise ValueError("Memory candidate content must not be empty")
        if not (0.0 <= candidate.confidence <= 1.0):
            raise ValueError("confidence must be between 0.0 and 1.0")
        if candidate.valid_from is not None and (
            candidate.valid_from.tzinfo is None or candidate.valid_from.utcoffset() is None
        ):
            raise ValueError("valid_from must be timezone-aware")
        if candidate.valid_to is not None and (
            candidate.valid_to.tzinfo is None or candidate.valid_to.utcoffset() is None
        ):
            raise ValueError("valid_to must be timezone-aware")

        corr_id = auth_ctx.correlation_id or uuid4()
        now_utc = datetime.now(timezone.utc)
        resolved_valid_from = candidate.valid_from or now_utc
        if candidate.valid_to is not None and candidate.valid_to < resolved_valid_from:
            raise ValueError("valid_to must be >= valid_from")

        # 0. Idempotent replay check before any mutation.
        if idempotency_key:
            replayed = self._load_resolution_idempotency(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=idempotency_key,
            )
            if replayed is not None:
                return replayed

        # 1. Deterministic MOD-10 visibility classification (JEV optional).
        vis_decision = self._store.visibility_policy.evaluate(
            tenant_id=auth_ctx.tenant_id,
            proposed_visibility=candidate.proposed_visibility,
            explicit_user_confirmation=candidate.explicit_user_confirmation,
            approved_sharing_rule_id=candidate.approved_sharing_rule_id,
            category=candidate.category,
            is_sensitive=candidate.is_sensitive,
            custom_reader_user_ids=candidate.custom_reader_user_ids,
        )

        # If sharing confirmation is required, quarantine instead of committing shared visibility.
        if vis_decision.requires_user_confirmation:
            quarantined = self._persist_quarantine_candidate(
                auth_ctx=auth_ctx,
                candidate=candidate,
                visibility_scope=candidate.proposed_visibility or VisibilityScope.SHARED_TENANT,
                sharing_basis=None,
                resolved_valid_from=resolved_valid_from,
                conflicting_ids=(),
                operation=ClarificationOperation.CONFIRM_SHARE,
                reason=f"SHARING_CONFIRMATION_REQUIRED:{vis_decision.reason}",
                idempotency_key=idempotency_key,
                correlation_id=corr_id,
            )
            return MemoryResolutionResult(
                outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
                candidate=quarantined,
                reason=f"SHARING_CONFIRMATION_REQUIRED:{vis_decision.reason}",
            )

        resolved_visibility = vis_decision.resolved_visibility
        sharing_basis = vis_decision.sharing_basis

        # 2. If committing to shared/custom scope, verify MOD-09 sharing permission fail-closed.
        if resolved_visibility in (VisibilityScope.SHARED_TENANT, VisibilityScope.CUSTOM_ACL):
            share_authz = self._authz_service.authorize_memory_share(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                correlation_id=corr_id,
            )
            if share_authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify sharing authorization fail-closed: {share_authz.reason}"
                )
            if not share_authz.allowed:
                raise MemoryAuthorizationError(
                    f"Contributor {auth_ctx.actor_principal} is not authorized to share in tenant:{auth_ctx.tenant_id}"
                )

        content_hash = compute_memory_content_hash(cleaned_content)
        if candidate.trust_tier == TrustTier.USER_INFERRED:
            tombstoned_id = self.check_tombstoned_suppression(
                auth_ctx=auth_ctx,
                content=cleaned_content,
                source_task_id=candidate.source_task_id,
            )
            if tombstoned_id is not None:
                if idempotency_key:
                    self._record_resolution_idempotency(
                        tenant_id=auth_ctx.tenant_id,
                        idempotency_key=idempotency_key,
                        payload={
                            "outcome": ResolutionOutcome.SUPPRESSED_TOMBSTONED.value,
                            "reason": "SUPPRESSED_TOMBSTONED_MEMORY",
                        },
                    )
                return MemoryResolutionResult(
                    outcome=ResolutionOutcome.SUPPRESSED_TOMBSTONED,
                    reason="SUPPRESSED_TOMBSTONED_MEMORY",
                )

        normalized_subjects = tuple(
            dict.fromkeys(
                s.strip() for s in candidate.subject_entity_ids if isinstance(s, str) and s.strip()
            )
        )

        # 3. Fetch same-scope active beliefs ONLY (zero cross-scope merge/supersede).
        same_scope_matches = self._find_same_scope_active_matches(
            auth_ctx=auth_ctx,
            visibility_scope=resolved_visibility,
            content_hash=content_hash,
            cleaned_content=cleaned_content,
            subject_entity_ids=normalized_subjects,
            target_memory_unit_id=candidate.target_memory_unit_id,
        )

        # 4. Deterministic resolution decision (LLM proposed_outcome is advisory only).
        outcome, target_unit, conflicting_ids, reason = self._decide_resolution(
            candidate=candidate,
            cleaned_content=cleaned_content,
            content_hash=content_hash,
            resolved_valid_from=resolved_valid_from,
            same_scope_matches=same_scope_matches,
        )

        if outcome == ResolutionOutcome.NEEDS_CLARIFICATION:
            quarantined = self._persist_quarantine_candidate(
                auth_ctx=auth_ctx,
                candidate=candidate,
                visibility_scope=resolved_visibility,
                sharing_basis=sharing_basis,
                resolved_valid_from=resolved_valid_from,
                conflicting_ids=conflicting_ids,
                operation=ClarificationOperation.MEMORY_RESOLUTION,
                reason=reason,
                idempotency_key=idempotency_key,
                correlation_id=corr_id,
            )
            return MemoryResolutionResult(
                outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
                candidate=quarantined,
                reason=reason,
            )

        if outcome == ResolutionOutcome.CREATE:
            unit = self._commit_create(
                auth_ctx=auth_ctx,
                candidate=candidate,
                resolved_valid_from=resolved_valid_from,
                idempotency_key=idempotency_key,
                correlation_id=corr_id,
            )
            return MemoryResolutionResult(
                outcome=ResolutionOutcome.CREATE,
                memory_unit=unit,
                reason=reason,
            )

        assert target_unit is not None

        if outcome == ResolutionOutcome.REINFORCE:
            unit = self._commit_reinforce(
                auth_ctx=auth_ctx,
                target_unit=target_unit,
                candidate=candidate,
                idempotency_key=idempotency_key,
                correlation_id=corr_id,
            )
            return MemoryResolutionResult(
                outcome=ResolutionOutcome.REINFORCE,
                memory_unit=unit,
                reason=reason,
            )

        # REFINE | SUPERSEDE_SUCCESSION | SUPERSEDE_CORRECTION
        new_unit = self._commit_versioned_transition(
            auth_ctx=auth_ctx,
            target_unit=target_unit,
            candidate=candidate,
            outcome=outcome,
            resolved_visibility=resolved_visibility,
            sharing_basis=sharing_basis,
            resolved_valid_from=resolved_valid_from,
            idempotency_key=idempotency_key,
            correlation_id=corr_id,
        )
        return MemoryResolutionResult(
            outcome=outcome,
            memory_unit=new_unit,
            superseded_memory_unit_id=target_unit.memory_unit_id,
            reason=reason,
        )

    def quarantine_ambiguous_entity_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidateInput,
        provisional_mentions: Sequence[ProvisionalEntityMention],
        ambiguous_mentions: Sequence[ResolvedEntityMention],
        resolved_entity_map: Mapping[str, str],
        provisional_edges: Sequence[ProvisionalEdgeMention] = (),
        reason: str = "AMBIGUOUS_ENTITY_IDENTITY",
        idempotency_key: str | None = None,
    ) -> MemoryResolutionResult:
        """Quarantine a candidate whose entity mentions are ambiguous (zero commit, zero graph merge).

        Stores ONLY authorized-only ``candidate_options`` derived from ``EntityResolver`` so no
        unauthorized private entities can leak into disambiguation prompts.
        """
        cleaned_content = candidate.content.strip()
        if not cleaned_content:
            raise ValueError("Memory candidate content must not be empty")
        if not ambiguous_mentions:
            raise ValueError("quarantine_ambiguous_entity_candidate requires at least one ambiguous mention")

        corr_id = auth_ctx.correlation_id or uuid4()
        now_utc = datetime.now(timezone.utc)
        resolved_valid_from = candidate.valid_from or now_utc

        if idempotency_key:
            replayed = self._load_resolution_idempotency(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=idempotency_key,
            )
            if replayed is not None:
                return replayed

        serialized_ambiguous = [
            {
                "mention_ref": m.mention_ref,
                "entity_type": m.entity_type,
                "surface_name": m.surface_name,
                "reason": m.reason,
                "candidate_options": [
                    {
                        "entity_id": opt.entity_id,
                        "entity_type": opt.entity_type,
                        "display_label": opt.display_label,
                        "distinguishing_summary": opt.distinguishing_summary,
                    }
                    for opt in m.candidate_options
                ],
            }
            for m in ambiguous_mentions
        ]
        serialized_mentions = [
            {
                "mention_ref": pm.mention_ref,
                "entity_type": pm.entity_type,
                "surface_name": pm.surface_name,
                "aliases": list(pm.aliases),
                "attributes": dict(pm.attributes),
            }
            for pm in provisional_mentions
        ]
        serialized_edges = [
            {
                "from_mention_ref": pe.from_mention_ref,
                "predicate": pe.predicate,
                "to_mention_ref": pe.to_mention_ref,
                "attributes": dict(pe.attributes),
                "valid_from": pe.valid_from.isoformat() if pe.valid_from else None,
                "valid_to": pe.valid_to.isoformat() if pe.valid_to else None,
            }
            for pe in provisional_edges
        ]

        quarantined = self._persist_quarantine_candidate(
            auth_ctx=auth_ctx,
            candidate=candidate,
            visibility_scope=candidate.proposed_visibility or VisibilityScope.PRIVATE_USER,
            sharing_basis=None,
            resolved_valid_from=resolved_valid_from,
            conflicting_ids=(),
            operation=ClarificationOperation.DISAMBIGUATE_ENTITY,
            reason=reason,
            idempotency_key=idempotency_key,
            correlation_id=corr_id,
            extra_metadata={
                "ambiguous_mentions": serialized_ambiguous,
                "provisional_mentions": serialized_mentions,
                "provisional_edges": serialized_edges,
                "resolved_entity_map": dict(resolved_entity_map),
            },
        )
        return MemoryResolutionResult(
            outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
            candidate=quarantined,
            reason=reason,
        )

    def quarantine_confirmation_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidateInput,
        visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER,
        operation: ClarificationOperation = ClarificationOperation.MEMORY_RESOLUTION,
        reason: str = "USER_CONFIRMATION_REQUIRED",
        idempotency_key: str | None = None,
    ) -> MemoryResolutionResult:
        """Deterministically quarantine a candidate for explicit standalone confirmation before persistence."""
        cleaned_content = candidate.content.strip()
        if not cleaned_content:
            raise ValueError("Memory candidate content must not be empty")
        if not (0.0 <= candidate.confidence <= 1.0):
            raise ValueError("confidence must be between 0.0 and 1.0")
        if candidate.valid_from is not None and (
            candidate.valid_from.tzinfo is None or candidate.valid_from.utcoffset() is None
        ):
            raise ValueError("valid_from must be timezone-aware")
        if candidate.valid_to is not None and (
            candidate.valid_to.tzinfo is None or candidate.valid_to.utcoffset() is None
        ):
            raise ValueError("valid_to must be timezone-aware")

        corr_id = auth_ctx.correlation_id or uuid4()
        resolved_valid_from = candidate.valid_from or datetime.now(timezone.utc)
        if candidate.valid_to is not None and candidate.valid_to < resolved_valid_from:
            raise ValueError("valid_to must be >= valid_from")

        if idempotency_key:
            replayed = self._load_resolution_idempotency(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=idempotency_key,
            )
            if replayed is not None:
                return replayed

        quarantined = self._persist_quarantine_candidate(
            auth_ctx=auth_ctx,
            candidate=candidate,
            visibility_scope=visibility_scope,
            sharing_basis=None,
            resolved_valid_from=resolved_valid_from,
            conflicting_ids=(),
            operation=operation,
            reason=reason,
            idempotency_key=idempotency_key,
            correlation_id=corr_id,
        )
        return MemoryResolutionResult(
            outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
            candidate=quarantined,
            reason=reason,
        )

    def initiate_forget_confirmation(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID | None = None,
        query: str | None = None,
        subject_entity_ids: Sequence[str] = (),
        reason: str = "",
        source_task_id: UUID | None = None,
        idempotency_key: str | None = None,
        retriever: MemoryRetrievalPort | None = None,
    ) -> ForgetConfirmationInitResult:
        """Identify & authorize deletion targets and persist a bound confirmation/disambiguation request.

        NEVER deletes or scrubs any ``MemoryUnit`` directly. Actual deletion only begins after
        explicit user confirmation via ``submit_clarification_decision(..., CONFIRM_DELETION)``.
        """
        corr_id = auth_ctx.correlation_id or uuid4()

        if idempotency_key:
            replayed = self._load_forget_init_idempotency(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=idempotency_key,
            )
            if replayed is not None:
                return replayed

        if memory_unit_id is None and not (query and query.strip()) and not subject_entity_ids:
            raise ValueError("Provide memory_unit_id, query, or subject_entity_ids to forget")

        authorized_targets: list[MemoryUnit] = []
        if memory_unit_id is not None:
            units, failed_closed, gate_reason = self._store.get_authorized_memory_units(
                auth_ctx=auth_ctx,
                candidate_ids=[memory_unit_id],
                active_belief_only=False,
            )
            if failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify memory authorization fail-closed: {gate_reason}"
                )
            if not units:
                # Avoid leaking existence of other users' private memories; return NOT_FOUND.
                return ForgetConfirmationInitResult(
                    status="NOT_FOUND",
                    reason="NO_AUTHORIZED_TARGET_FOUND",
                )
            unit = units[0]
            authz = self._authz_service.authorize_memory_mutation(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                memory_unit_id=unit.memory_unit_id,
                relation="deleter",
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify deleter authorization fail-closed: {authz.reason}"
                )
            if not authz.allowed:
                raise MemoryAuthorizationError(
                    f"Actor {auth_ctx.actor_principal} lacks deleter permission on memory_unit:{unit.memory_unit_id}"
                )
            authorized_targets = [unit]
        else:
            candidate_units: list[MemoryUnit] = []
            if retriever is not None:
                hybrid_res = retriever.retrieve(
                    query=query or "",
                    auth_ctx=auth_ctx,
                    limit=10,
                    subject_entity_ids=subject_entity_ids,
                    temporal_constraint=TemporalConstraint(mode=TemporalQueryMode.CURRENT),
                )
                if hybrid_res.failed_closed:
                    raise MemoryAuthorizationUnavailableError(
                        f"Cannot search memories fail-closed: {hybrid_res.reason}"
                    )
                candidate_units = [item.unit for item in hybrid_res.items]
            else:
                search_res = self._store.search_authorized_memories(
                    auth_ctx=auth_ctx,
                    query=query,
                    subject_entity_ids=subject_entity_ids,
                    temporal_mode=TemporalQueryMode.CURRENT,
                    limit=10,
                )
                if search_res.failed_closed:
                    raise MemoryAuthorizationUnavailableError(
                        f"Cannot search memories fail-closed: {search_res.reason}"
                    )
                candidate_units = list(search_res.items)
            for unit in candidate_units:
                authz = self._authz_service.authorize_memory_mutation(
                    tenant_id=auth_ctx.tenant_id,
                    user_id=auth_ctx.actor_user_id,
                    memory_unit_id=unit.memory_unit_id,
                    relation="deleter",
                    correlation_id=corr_id,
                )
                if authz.failed_closed:
                    raise MemoryAuthorizationUnavailableError(
                        f"Cannot verify deleter authorization fail-closed: {authz.reason}"
                    )
                if authz.allowed:
                    authorized_targets.append(unit)

        if not authorized_targets:
            return ForgetConfirmationInitResult(
                status="NOT_FOUND",
                reason="NO_AUTHORIZED_TARGET_FOUND",
            )

        is_ambiguous = memory_unit_id is None and len(authorized_targets) > 1
        operation = (
            ClarificationOperation.DISAMBIGUATE_DELETION
            if is_ambiguous
            else ClarificationOperation.CONFIRM_DELETION
        )
        status_label = "DISAMBIGUATION_REQUIRED" if is_ambiguous else "CONFIRMATION_REQUIRED"
        target_ids = tuple(u.memory_unit_id for u in authorized_targets)
        summaries = tuple(
            {
                "memory_unit_id": str(u.memory_unit_id),
                "summary": (u.summary or (u.content or "")[:120]),
                "visibility_scope": u.visibility_scope.value,
                "content_hash": u.content_hash,
            }
            for u in authorized_targets
        )

        now_utc = datetime.now(timezone.utc)
        candidate_id = uuid4()
        proposed_metadata = {
            "operation": operation.value,
            "target_memory_unit_ids": [str(m) for m in target_ids],
            "reason": reason.strip()[:240],
            "candidate_summaries": list(summaries),
        }

        with self._pools.memory_connection() as conn:
            self._store._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_resolution_candidates (
                    candidate_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    subject_entity_ids,
                    visibility_scope,
                    sharing_basis,
                    is_sensitive,
                    proposed_content,
                    proposed_summary,
                    proposed_valid_from,
                    proposed_valid_to,
                    original_source_provenance,
                    original_trust_tier,
                    confidence,
                    conflicting_memory_unit_ids,
                    proposed_outcome,
                    status,
                    source_task_id,
                    proposed_metadata,
                    resolution_reason
                )
                VALUES (
                    %s, %s, %s, %s, %s, 'private_user', NULL, FALSE,
                    %s, %s, %s, NULL, 'tool:memory.forget', 'user_explicit', 1.0,
                    %s, %s, 'PENDING_CLARIFICATION', %s, %s, %s
                )
                RETURNING {_CANDIDATE_COLUMNS}
                """,
                (
                    candidate_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    list(subject_entity_ids),
                    f"Deletion confirmation for {len(target_ids)} memory unit(s)",
                    reason.strip()[:240] or f"Forget {len(target_ids)} memory unit(s)",
                    now_utc,
                    list(target_ids),
                    operation.value,
                    source_task_id,
                    Jsonb(proposed_metadata),
                    status_label,
                ),
            ).fetchone()
            assert row is not None
            cand_record = _row_to_candidate(row)

            if idempotency_key:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_processed_events (
                        consumer_name, idempotency_key, tenant_id, result_payload
                    )
                    VALUES ('mod10_forget_init', %s, %s, %s)
                    ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                    """,
                    (
                        idempotency_key,
                        auth_ctx.tenant_id,
                        Jsonb(
                            {
                                "status": status_label,
                                "candidate_id": str(candidate_id),
                            }
                        ),
                    ),
                )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=source_task_id,
                event_type="memory.forget.confirmation_requested",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "candidate_id": str(candidate_id),
                    "operation": operation.value,
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                },
                conn=conn,
            )

        return ForgetConfirmationInitResult(
            status=status_label,
            candidate=cand_record,
            interaction_id=cand_record.interaction_id,
            target_memory_unit_ids=target_ids,
            candidate_summaries=summaries,
            reason=status_label,
        )

    def open_clarification_interaction(
        self,
        *,
        task_manager: TaskManager,
        tenant_id: UUID,
        candidate_id: UUID,
        task_id: UUID,
        worker_id: str,
        claim_epoch: int,
        logical_interaction_key: str | None = None,
        expires_at: datetime | None = None,
        checkpoint_id: str | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[MemoryResolutionCandidateRecord, UUID]:
        """Bind a quarantined candidate to a MOD-03 ``CLARIFICATION`` interaction (and optionally suspend)."""
        corr_id = correlation_id or uuid4()
        cand = self.get_candidate(tenant_id=tenant_id, candidate_id=candidate_id)
        if cand is None:
            raise MemoryNotFoundError(f"Unknown clarification candidate_id: {candidate_id}")
        if cand.status != ClarificationCandidateStatus.PENDING_CLARIFICATION:
            raise MemoryResolutionError(
                f"Candidate {candidate_id} is {cand.status.value}, cannot open interaction"
            )
        if cand.source_task_id is not None and cand.source_task_id != task_id:
            raise MemoryClarificationBindingError(
                f"Candidate {candidate_id} is bound to task {cand.source_task_id}, not {task_id}"
            )

        operation = str(cand.proposed_metadata.get("operation") or cand.proposed_outcome)
        prompt_payload = self._build_clarification_prompt_payload(cand=cand, operation=operation)
        key = logical_interaction_key or f"memory-clarification:{candidate_id}"

        prep = task_manager.prepare_suspension(
            task_id=task_id,
            worker_id=worker_id,
            claim_epoch=claim_epoch,
            logical_interaction_key=key,
            interaction_type=InteractionType.CLARIFICATION,
            waiting_reason=WaitingReason.USER_CLARIFICATION,
            prompt_payload=prompt_payload,
            expires_at=expires_at,
            correlation_id=corr_id,
        )
        interaction_id = prep.interaction.interaction_id

        updated_cand = self.link_candidate_interaction(
            tenant_id=tenant_id,
            candidate_id=candidate_id,
            interaction_id=interaction_id,
            source_task_id=task_id,
        )

        if checkpoint_id is not None:
            task_manager.commit_suspension_waiting(
                task_id=task_id,
                interaction_id=interaction_id,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                checkpoint_id=checkpoint_id,
                correlation_id=corr_id,
            )

        return updated_cand, interaction_id

    def check_tombstoned_suppression(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        content: str,
        source_task_id: UUID | None = None,
    ) -> UUID | None:
        """Check whether ``content`` matches a previously tombstoned memory for this user and audit suppression."""
        cleaned = content.strip()
        if not cleaned:
            return None
        content_hash = compute_memory_content_hash(cleaned)
        canonical_hash = compute_canonical_memory_content_hash(cleaned)
        tombstoned_id = self._store.has_tombstoned_content_hash(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            content_hash=content_hash,
            canonical_content_hash=canonical_hash,
        )
        if tombstoned_id is not None:
            corr_id = auth_ctx.correlation_id or uuid4()
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=source_task_id,
                event_type="memory.extraction.suppressed_tombstoned",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "content_hash": content_hash,
                    "tombstoned_memory_unit_id": str(tombstoned_id),
                },
            )
        return tombstoned_id

    def open_standalone_clarification_interaction(
        self,
        *,
        task_manager: TaskManager,
        tenant_id: UUID,
        candidate_id: UUID,
        task_id: UUID | None = None,
        logical_interaction_key: str | None = None,
        ttl_seconds: int = 86400,
        expires_at: datetime | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[MemoryResolutionCandidateRecord, UUID]:
        """Idempotently bind a quarantined candidate to a non-suspending standalone MOD-03 interaction."""
        corr_id = correlation_id or uuid4()
        cand = self.get_candidate(tenant_id=tenant_id, candidate_id=candidate_id)
        if cand is None:
            raise MemoryNotFoundError(f"Unknown clarification candidate_id: {candidate_id}")
        if cand.status != ClarificationCandidateStatus.PENDING_CLARIFICATION:
            raise MemoryResolutionError(
                f"Candidate {candidate_id} is {cand.status.value}, cannot open standalone interaction"
            )
        resolved_task_id = task_id or cand.source_task_id
        if resolved_task_id is None:
            raise MemoryClarificationBindingError(
                f"Candidate {candidate_id} has no source_task_id and no task_id was provided"
            )
        if cand.source_task_id is not None and cand.source_task_id != resolved_task_id:
            raise MemoryClarificationBindingError(
                f"Candidate {candidate_id} is bound to task {cand.source_task_id}, not {resolved_task_id}"
            )
        if cand.interaction_id is not None:
            return cand, cand.interaction_id

        if expires_at is None:
            if ttl_seconds < 1:
                raise ValueError("ttl_seconds must be >= 1")
            resolved_expires_at = datetime.now(timezone.utc) + timedelta(seconds=int(ttl_seconds))
        else:
            if expires_at.tzinfo is None or expires_at.utcoffset() is None:
                raise ValueError("expires_at must be timezone-aware")
            resolved_expires_at = expires_at

        operation = str(cand.proposed_metadata.get("operation") or cand.proposed_outcome)
        prompt_payload = self._build_clarification_prompt_payload(cand=cand, operation=operation)
        key = logical_interaction_key or f"memory-clarification:{candidate_id}"

        standalone = task_manager.create_standalone_interaction(
            task_id=resolved_task_id,
            logical_interaction_key=key,
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload=prompt_payload,
            expires_at=resolved_expires_at,
            actor="system:mod10_clarification_dispatcher",
            correlation_id=corr_id,
        )
        interaction_id = standalone.interaction.interaction_id
        updated_cand = self.link_candidate_interaction(
            tenant_id=tenant_id,
            candidate_id=candidate_id,
            interaction_id=interaction_id,
            source_task_id=resolved_task_id,
        )
        return updated_cand, interaction_id

    def dispatch_pending_clarification_prompts(
        self,
        *,
        task_manager: TaskManager,
        ttl_seconds: int = 86400,
        max_open_per_user: int = 1,
        batch_size: int = 20,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> dict[str, int]:
        """Recover crash-unlinked candidates and dispatch bounded async standalone prompts (FIFO per user)."""
        if ttl_seconds < 1:
            raise ValueError("ttl_seconds must be >= 1")
        if max_open_per_user < 1:
            raise ValueError("max_open_per_user must be >= 1")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        corr_id = correlation_id or uuid4()
        dispatched = 0
        recovered = 0
        rate_limited = 0
        expired = 0
        failed = 0

        tenant_filter = "AND tenant_id = %s" if tenant_id is not None else ""
        params: list[Any] = []
        if tenant_id is not None:
            params.append(tenant_id)
        params.append(int(batch_size))

        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_CANDIDATE_COLUMNS}
                FROM orbi_memory.memory_resolution_candidates
                WHERE status = 'PENDING_CLARIFICATION'
                  AND interaction_id IS NULL
                  AND source_task_id IS NOT NULL
                  {tenant_filter}
                ORDER BY created_at ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()

        open_counts: dict[tuple[UUID, UUID], int] = {}
        for row in rows:
            cand = _row_to_candidate(row)
            assert cand.source_task_id is not None
            key = f"memory-clarification:{cand.candidate_id}"
            user_key = (cand.tenant_id, cand.created_by_user_id)
            try:
                # 1. Recover any standalone interaction already created before a prior crash.
                existing_inter = task_manager.get_interaction_by_logical_key(
                    task_id=cand.source_task_id,
                    logical_interaction_key=key,
                )
                if existing_inter is not None:
                    self.link_candidate_interaction(
                        tenant_id=cand.tenant_id,
                        candidate_id=cand.candidate_id,
                        interaction_id=existing_inter.interaction_id,
                        source_task_id=cand.source_task_id,
                    )
                    if existing_inter.status in (
                        InteractionStatus.EXPIRED,
                        InteractionStatus.CANCELLED,
                    ):
                        new_status = (
                            ClarificationCandidateStatus.EXPIRED.value
                            if existing_inter.status == InteractionStatus.EXPIRED
                            else ClarificationCandidateStatus.REJECTED_DISCARDED.value
                        )
                        reason = f"INTERACTION_{existing_inter.status.value}"
                        if self._finalize_expired_or_cancelled_candidate(
                            tenant_id=cand.tenant_id,
                            candidate_id=cand.candidate_id,
                            source_task_id=cand.source_task_id,
                            interaction_id=existing_inter.interaction_id,
                            new_status=new_status,
                            reason=reason,
                            correlation_id=corr_id,
                        ):
                            expired += 1
                    else:
                        recovered += 1
                    continue

                # 2. Enforce per-user open standalone clarification rate limit authoritatively.
                if user_key not in open_counts:
                    open_counts[user_key] = task_manager.count_open_standalone_memory_interactions(
                        tenant_id=cand.tenant_id,
                        owner_user_id=cand.created_by_user_id,
                    )
                if open_counts[user_key] >= max_open_per_user:
                    rate_limited += 1
                    continue

                # 3. Create standalone interaction and link candidate idempotently.
                self.open_standalone_clarification_interaction(
                    task_manager=task_manager,
                    tenant_id=cand.tenant_id,
                    candidate_id=cand.candidate_id,
                    task_id=cand.source_task_id,
                    logical_interaction_key=key,
                    ttl_seconds=ttl_seconds,
                    correlation_id=corr_id,
                )
                open_counts[user_key] += 1
                dispatched += 1
            except Exception as exc:
                failed += 1
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.clarification.dispatch_failed",
                    f"Failed dispatching standalone memory clarification ({type(exc).__name__})",
                    module="MOD-10",
                    task_id=cand.source_task_id,
                    correlation_id=corr_id,
                    metadata={
                        "candidate_id": str(cand.candidate_id),
                        "error_type": type(exc).__name__,
                    },
                )

        return {
            "dispatched": dispatched,
            "recovered": recovered,
            "rate_limited": rate_limited,
            "expired": expired,
            "failed": failed,
        }

    def link_candidate_interaction(
        self,
        *,
        tenant_id: UUID,
        candidate_id: UUID,
        interaction_id: UUID,
        source_task_id: UUID | None = None,
    ) -> MemoryResolutionCandidateRecord:
        """Idempotently attach ``interaction_id`` (and ``source_task_id`` if unset) without clobbering."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_resolution_candidates
                SET interaction_id = %s,
                    source_task_id = COALESCE(source_task_id, %s),
                    updated_at = now()
                WHERE tenant_id = %s
                  AND candidate_id = %s
                  AND (interaction_id IS NULL OR interaction_id = %s)
                RETURNING {_CANDIDATE_COLUMNS}
                """,
                (interaction_id, source_task_id, tenant_id, candidate_id, interaction_id),
            ).fetchone()
            if row is not None:
                return _row_to_candidate(row)
            existing = conn.execute(
                f"""
                SELECT {_CANDIDATE_COLUMNS}
                FROM orbi_memory.memory_resolution_candidates
                WHERE tenant_id = %s AND candidate_id = %s
                """,
                (tenant_id, candidate_id),
            ).fetchone()
            if existing is None:
                raise MemoryNotFoundError(f"Unknown clarification candidate_id: {candidate_id}")
            raise MemoryClarificationBindingError(
                f"Candidate {candidate_id} is already bound to interaction {existing['interaction_id']}, "
                f"cannot rebind to {interaction_id}"
            )

    def submit_clarification_decision(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
        action: ClarificationDecisionAction,
        expected_task_id: UUID | None = None,
        expected_interaction_id: UUID | None = None,
        expected_operation: str | None = None,
        target_memory_unit_ids: Sequence[UUID] | None = None,
        entity_bindings: Mapping[str, str] | None = None,
        refined_content: str | None = None,
        refined_valid_from: datetime | None = None,
        idempotency_key: str | None = None,
        execute_deletion_inline: bool = True,
    ) -> ClarificationDecisionResult:
        """Idempotently apply a bound user clarification decision to a quarantined candidate."""
        corr_id = auth_ctx.correlation_id or uuid4()

        with self._pools.memory_connection() as conn:
            cand_row = conn.execute(
                f"""
                SELECT {_CANDIDATE_COLUMNS}
                FROM orbi_memory.memory_resolution_candidates
                WHERE candidate_id = %s
                FOR UPDATE
                """,
                (candidate_id,),
            ).fetchone()
            if cand_row is None:
                raise MemoryNotFoundError(f"Unknown clarification candidate_id: {candidate_id}")
            cand = _row_to_candidate(cand_row)

            # 1. Strict tenant, user, task, interaction, and operation binding verification.
            if cand.tenant_id != auth_ctx.tenant_id:
                raise MemoryTenantMismatchError("Candidate belongs to a different tenant")
            if cand.created_by_user_id != auth_ctx.actor_user_id:
                raise MemoryClarificationBindingError(
                    f"Clarification candidate {candidate_id} is bound to user {cand.created_by_user_id}, "
                    f"not {auth_ctx.actor_user_id}"
                )
            if expected_task_id is not None and cand.source_task_id is not None:
                if cand.source_task_id != expected_task_id:
                    raise MemoryClarificationBindingError(
                        f"Clarification candidate {candidate_id} is bound to task {cand.source_task_id}, "
                        f"not {expected_task_id}"
                    )
            if expected_interaction_id is not None and cand.interaction_id is not None:
                if cand.interaction_id != expected_interaction_id:
                    raise MemoryClarificationBindingError(
                        f"Clarification candidate {candidate_id} is bound to interaction {cand.interaction_id}, "
                        f"not {expected_interaction_id}"
                    )
            bound_operation = str(cand.proposed_metadata.get("operation") or cand.proposed_outcome)
            if expected_operation is not None and bound_operation != expected_operation:
                raise MemoryClarificationBindingError(
                    f"Clarification candidate {candidate_id} is bound to operation {bound_operation!r}, "
                    f"not {expected_operation!r}"
                )

            # 2. Idempotent replay when already finalized.
            if cand.status != ClarificationCandidateStatus.PENDING_CLARIFICATION:
                resolved_unit = (
                    self._store.get_memory_unit(cand.resolved_memory_unit_id)
                    if cand.resolved_memory_unit_id is not None
                    else None
                )
                resolved_del = (
                    self._store.get_deletion_request(
                        tenant_id=cand.tenant_id,
                        deletion_request_id=cand.resolved_deletion_request_id,
                    )
                    if cand.resolved_deletion_request_id is not None
                    else None
                )
                return ClarificationDecisionResult(
                    candidate=cand,
                    action=action,
                    memory_unit=resolved_unit,
                    deletion_request=resolved_del,
                    idempotent_replay=True,
                    reason=f"ALREADY_{cand.status.value}",
                )

            # 3. REJECT_DISCARD — zero writes to memory_units, zero deletions!
            if action == ClarificationDecisionAction.REJECT_DISCARD:
                updated_row = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_resolution_candidates
                    SET status = 'REJECTED_DISCARDED',
                        interaction_id = COALESCE(interaction_id, %s),
                        resolution_reason = 'USER_REJECTED',
                        updated_at = now()
                    WHERE tenant_id = %s AND candidate_id = %s
                    RETURNING {_CANDIDATE_COLUMNS}
                    """,
                    (expected_interaction_id, auth_ctx.tenant_id, candidate_id),
                ).fetchone()
                assert updated_row is not None
                updated_cand = _row_to_candidate(updated_row)
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=auth_ctx.tenant_id,
                    task_id=cand.source_task_id,
                    interaction_id=cand.interaction_id,
                    event_type="memory.clarification.rejected",
                    actor=auth_ctx.actor_principal,
                    outcome=AuditOutcome.INFO,
                    details={
                        "candidate_id": str(candidate_id),
                        "bound_operation": bound_operation,
                    },
                    conn=conn,
                )
                return ClarificationDecisionResult(
                    candidate=updated_cand,
                    action=action,
                    reason="USER_REJECTED",
                )

        # 4. Deletion confirmation / disambiguation path (runs outside row lock for OpenFGA I/O).
        if action == ClarificationDecisionAction.CONFIRM_DELETION:
            if bound_operation not in (
                ClarificationOperation.CONFIRM_DELETION.value,
                ClarificationOperation.DISAMBIGUATE_DELETION.value,
            ):
                raise MemoryClarificationBindingError(
                    f"Action CONFIRM_DELETION is not permitted for bound operation {bound_operation!r}"
                )
            allowed_targets = set(cand.conflicting_memory_unit_ids)
            if target_memory_unit_ids is not None:
                selected = tuple(dict.fromkeys(target_memory_unit_ids))
            elif bound_operation == ClarificationOperation.CONFIRM_DELETION.value:
                selected = cand.conflicting_memory_unit_ids
            else:
                raise MemoryClarificationBindingError(
                    "DISAMBIGUATE_DELETION requires explicit target_memory_unit_ids selection"
                )
            if not selected or not set(selected).issubset(allowed_targets):
                raise MemoryClarificationBindingError(
                    "Selected target_memory_unit_ids must be a non-empty subset of bound deletion targets"
                )

            try:
                del_req = self._store.initiate_durable_deletion(
                    auth_ctx=auth_ctx,
                    target_memory_unit_ids=selected,
                    idempotency_key=idempotency_key or f"clarification-del:{candidate_id}",
                    execute_inline=execute_deletion_inline,
                    exclude_candidate_id=candidate_id,
                )
            except MemoryAuthorizationUnavailableError:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=auth_ctx.tenant_id,
                    task_id=cand.source_task_id,
                    interaction_id=cand.interaction_id or expected_interaction_id,
                    event_type="memory.clarification.deletion_authz_unavailable",
                    actor=auth_ctx.actor_principal,
                    outcome=AuditOutcome.DENIED,
                    details={
                        "candidate_id": str(candidate_id),
                        "target_memory_unit_ids": [str(m) for m in selected],
                        "reason": "OPENFGA_UNAVAILABLE_FAIL_CLOSED",
                    },
                )
                raise
            except MemoryAuthorizationError:
                with self._pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_resolution_candidates
                        SET status = 'REJECTED_DISCARDED',
                            interaction_id = COALESCE(interaction_id, %s),
                            resolution_reason = 'DELETER_AUTHZ_DENIED',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND candidate_id = %s
                          AND status = 'PENDING_CLARIFICATION'
                        """,
                        (expected_interaction_id, auth_ctx.tenant_id, candidate_id),
                    )
                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=auth_ctx.tenant_id,
                        task_id=cand.source_task_id,
                        interaction_id=cand.interaction_id or expected_interaction_id,
                        event_type="memory.clarification.deletion_denied",
                        actor=auth_ctx.actor_principal,
                        outcome=AuditOutcome.DENIED,
                        details={
                            "candidate_id": str(candidate_id),
                            "target_memory_unit_ids": [str(m) for m in selected],
                            "reason": "DELETER_AUTHORIZATION_REVOKED_OR_DENIED",
                        },
                        conn=conn,
                    )
                raise

            if del_req.status == DeletionState.FAILED_REQUIRES_RECONCILIATION:
                with self._pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_resolution_candidates
                        SET status = 'REJECTED_DISCARDED',
                            interaction_id = COALESCE(interaction_id, %s),
                            resolved_deletion_request_id = %s,
                            resolution_reason = 'DELETION_VERIFICATION_FAILED',
                            updated_at = now()
                        WHERE tenant_id = %s AND candidate_id = %s
                        """,
                        (
                            expected_interaction_id,
                            del_req.deletion_request_id,
                            auth_ctx.tenant_id,
                            candidate_id,
                        ),
                    )
                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=auth_ctx.tenant_id,
                        task_id=cand.source_task_id,
                        interaction_id=cand.interaction_id or expected_interaction_id,
                        event_type="memory.clarification.deletion_failed",
                        actor=auth_ctx.actor_principal,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "candidate_id": str(candidate_id),
                            "deletion_request_id": str(del_req.deletion_request_id),
                            "target_memory_unit_ids": [str(m) for m in selected],
                            "deletion_status": del_req.status.value,
                        },
                        conn=conn,
                    )
                raise MemoryDeletionError(
                    f"Durable deletion {del_req.deletion_request_id} did not complete verification "
                    f"(status={del_req.status.value})"
                )

            deletion_verified_complete = del_req.status == DeletionState.COMPLETED
            del_reason = (
                "USER_CONFIRMED_DELETION"
                if deletion_verified_complete
                else "DELETION_PENDING_PROPAGATION"
            )
            with self._pools.memory_connection() as conn:
                updated_row = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_resolution_candidates
                    SET status = 'RESOLVED_COMMITTED',
                        interaction_id = COALESCE(interaction_id, %s),
                        resolved_deletion_request_id = %s,
                        resolution_reason = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND candidate_id = %s
                    RETURNING {_CANDIDATE_COLUMNS}
                    """,
                    (
                        expected_interaction_id,
                        del_req.deletion_request_id,
                        del_reason,
                        auth_ctx.tenant_id,
                        candidate_id,
                    ),
                ).fetchone()
                assert updated_row is not None
                updated_cand = _row_to_candidate(updated_row)
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=auth_ctx.tenant_id,
                    task_id=cand.source_task_id,
                    interaction_id=updated_cand.interaction_id,
                    event_type=(
                        "memory.clarification.deletion_confirmed"
                        if deletion_verified_complete
                        else "memory.clarification.deletion_pending_propagation"
                    ),
                    actor=auth_ctx.actor_principal,
                    outcome=AuditOutcome.SUCCESS if deletion_verified_complete else AuditOutcome.INFO,
                    details={
                        "candidate_id": str(candidate_id),
                        "deletion_request_id": str(del_req.deletion_request_id),
                        "target_memory_unit_ids": [str(m) for m in selected],
                        "deletion_status": del_req.status.value,
                    },
                    conn=conn,
                )
            return ClarificationDecisionResult(
                candidate=updated_cand,
                action=action,
                deletion_request=del_req,
                reason=del_reason,
            )

        # 5. Entity disambiguation commit path (DISAMBIGUATE_ENTITY).
        if bound_operation == ClarificationOperation.DISAMBIGUATE_ENTITY.value:
            if action not in (
                ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
                ClarificationDecisionAction.RESOLVE_ENTITY_NEW,
            ):
                raise MemoryClarificationBindingError(
                    f"Entity disambiguation candidate {candidate_id} only accepts "
                    "RESOLVE_ENTITY_EXISTING, RESOLVE_ENTITY_NEW, or REJECT_DISCARD"
                )
            return self._commit_entity_disambiguation(
                auth_ctx=auth_ctx,
                cand=cand,
                action=action,
                entity_bindings=entity_bindings,
                refined_content=refined_content,
                refined_valid_from=refined_valid_from,
                expected_interaction_id=expected_interaction_id,
                idempotency_key=idempotency_key,
                correlation_id=corr_id,
            )

        # 6. Memory resolution / sharing confirmation commit path.
        if bound_operation in (
            ClarificationOperation.CONFIRM_DELETION.value,
            ClarificationOperation.DISAMBIGUATE_DELETION.value,
        ):
            raise MemoryClarificationBindingError(
                f"Deletion candidate {candidate_id} only accepts CONFIRM_DELETION or REJECT_DISCARD"
            )
        if action in (
            ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
            ClarificationDecisionAction.RESOLVE_ENTITY_NEW,
        ):
            raise MemoryClarificationBindingError(
                f"Action {action.value} is only permitted for bound operation DISAMBIGUATE_ENTITY"
            )

        meta = cand.proposed_metadata
        graph_entities = _deserialize_graph_entities(meta.get("graph_entities"))
        graph_edges = _deserialize_graph_edges(meta.get("graph_edges"))
        custom_readers = tuple(UUID(str(u)) for u in (meta.get("custom_reader_user_ids") or ()))

        chosen_outcome_map = {
            ClarificationDecisionAction.COMMIT_CREATE: ResolutionOutcome.CREATE,
            ClarificationDecisionAction.COMMIT_REINFORCE: ResolutionOutcome.REINFORCE,
            ClarificationDecisionAction.COMMIT_REFINE: ResolutionOutcome.REFINE,
            ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION: ResolutionOutcome.SUPERSEDE_SUCCESSION,
            ClarificationDecisionAction.COMMIT_SUPERSEDE_CORRECTION: ResolutionOutcome.SUPERSEDE_CORRECTION,
            ClarificationDecisionAction.CONFIRM_SHARE: ResolutionOutcome.CREATE,
        }
        chosen_outcome = chosen_outcome_map[action]
        explicit_share_confirmed = (
            action == ClarificationDecisionAction.CONFIRM_SHARE
            or cand.visibility_scope != VisibilityScope.PRIVATE_USER
        )

        # Choose target memory_unit_id if superseding/refining/reinforcing.
        chosen_target_id: UUID | None = None
        if chosen_outcome in (
            ResolutionOutcome.REINFORCE,
            ResolutionOutcome.REFINE,
            ResolutionOutcome.SUPERSEDE_SUCCESSION,
            ResolutionOutcome.SUPERSEDE_CORRECTION,
        ):
            if target_memory_unit_ids:
                chosen_target_id = target_memory_unit_ids[0]
                if (
                    cand.conflicting_memory_unit_ids
                    and chosen_target_id not in cand.conflicting_memory_unit_ids
                ):
                    raise MemoryClarificationBindingError(
                        "Selected target_memory_unit_id is not bound to this clarification candidate"
                    )
            elif cand.conflicting_memory_unit_ids:
                chosen_target_id = cand.conflicting_memory_unit_ids[0]
            else:
                raise MemoryResolutionError(
                    f"Action {action.value} requires a target_memory_unit_id"
                )

        # User's explicit confirmation upgrades authority to USER_EXPLICIT for commit.
        commit_candidate = MemoryCandidateInput(
            content=(refined_content.strip() if refined_content and refined_content.strip() else cand.proposed_content),
            summary=cand.proposed_summary,
            subject_entity_ids=cand.subject_entity_ids,
            proposed_visibility=cand.visibility_scope,
            explicit_user_confirmation=explicit_share_confirmed,
            category=(str(meta["category"]) if meta.get("category") is not None else None),
            is_sensitive=cand.is_sensitive,
            custom_reader_user_ids=custom_readers,
            source_provenance=f"clarification:{candidate_id}|origin:{cand.original_source_provenance}",
            trust_tier=TrustTier.USER_EXPLICIT,
            confidence=1.0,
            source_task_id=cand.source_task_id,
            valid_from=refined_valid_from or cand.proposed_valid_from,
            valid_to=cand.proposed_valid_to,
            proposed_outcome=chosen_outcome,
            target_memory_unit_id=chosen_target_id,
            graph_entities=graph_entities,
            graph_edges=graph_edges,
        )

        res = self.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=commit_candidate,
            idempotency_key=idempotency_key or f"clarification-commit:{candidate_id}",
        )
        if res.memory_unit is None:
            raise MemoryResolutionError(
                f"Clarification commit did not produce a MemoryUnit (outcome={res.outcome.value}, reason={res.reason})"
            )

        with self._pools.memory_connection() as conn:
            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_resolution_candidates
                SET status = 'RESOLVED_COMMITTED',
                    interaction_id = COALESCE(interaction_id, %s),
                    resolved_memory_unit_id = %s,
                    resolution_reason = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING {_CANDIDATE_COLUMNS}
                """,
                (
                    expected_interaction_id,
                    res.memory_unit.memory_unit_id,
                    action.value,
                    auth_ctx.tenant_id,
                    candidate_id,
                ),
            ).fetchone()
            assert updated_row is not None
            updated_cand = _row_to_candidate(updated_row)

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=cand.source_task_id,
                interaction_id=updated_cand.interaction_id,
                event_type="memory.clarification.committed",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "candidate_id": str(candidate_id),
                    "action": action.value,
                    "resolved_memory_unit_id": str(res.memory_unit.memory_unit_id),
                },
                conn=conn,
            )

        return ClarificationDecisionResult(
            candidate=updated_cand,
            action=action,
            memory_unit=res.memory_unit,
            reason=action.value,
        )

    def _finalize_expired_or_cancelled_candidate(
        self,
        *,
        tenant_id: UUID,
        candidate_id: UUID,
        source_task_id: UUID | None,
        interaction_id: UUID | None,
        new_status: str,
        reason: str,
        correlation_id: UUID,
    ) -> bool:
        with self._pools.memory_connection() as conn:
            res = conn.execute(
                """
                UPDATE orbi_memory.memory_resolution_candidates
                SET status = %s,
                    resolution_reason = %s,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND candidate_id = %s
                  AND status = 'PENDING_CLARIFICATION'
                RETURNING candidate_id
                """,
                (new_status, reason, tenant_id, candidate_id),
            ).fetchone()
            if res is None:
                return False
            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=tenant_id,
                task_id=source_task_id,
                interaction_id=interaction_id,
                event_type="memory.clarification.expired",
                actor="system:memory_clarification_reconciler",
                outcome=AuditOutcome.INFO,
                details={
                    "candidate_id": str(candidate_id),
                    "status": new_status,
                    "reason": reason,
                },
                conn=conn,
            )
            return True

    def _discard_candidate_on_reconcile_failure(
        self,
        *,
        tenant_id: UUID,
        candidate_id: UUID | None,
        interaction_id: UUID | None,
        reason: str,
        correlation_id: UUID,
    ) -> None:
        if candidate_id is None:
            return
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                UPDATE orbi_memory.memory_resolution_candidates
                SET status = 'REJECTED_DISCARDED',
                    interaction_id = COALESCE(interaction_id, %s),
                    resolution_reason = %s,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND candidate_id = %s
                  AND status = 'PENDING_CLARIFICATION'
                RETURNING source_task_id
                """,
                (interaction_id, reason, tenant_id, candidate_id),
            ).fetchone()
            if row is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    task_id=row["source_task_id"],
                    interaction_id=interaction_id,
                    event_type="memory.clarification.reconcile_discarded",
                    actor="system:memory_clarification_reconciler",
                    outcome=AuditOutcome.DENIED,
                    details={
                        "candidate_id": str(candidate_id),
                        "reason": reason,
                    },
                    conn=conn,
                )

    def _enqueue_reconciliation_notice(
        self,
        *,
        task_manager: TaskManager,
        task_id: UUID,
        dedupe_key: str,
        source_interaction_id: UUID | None,
        notice_kind: str,
        notice_text: str,
        correlation_id: UUID,
    ) -> bool:
        try:
            task_manager.enqueue_async_user_notice(
                task_id=task_id,
                notice_text=notice_text,
                dedupe_key=dedupe_key,
                notice_kind=notice_kind,
                source_interaction_id=source_interaction_id,
                actor="system:memory_clarification_reconciler",
                correlation_id=correlation_id,
            )
            return True
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "memory.clarification.notice_enqueue_failed",
                f"Failed to enqueue async notice ({type(exc).__name__})",
                module="MOD-10",
                task_id=task_id,
                correlation_id=correlation_id,
                metadata={
                    "dedupe_key": dedupe_key,
                    "notice_kind": notice_kind,
                    "error_type": type(exc).__name__,
                },
            )
            return False

    def _enqueue_reconciliation_failure_notice(
        self,
        *,
        task_manager: TaskManager,
        task_id: UUID,
        event_id: UUID,
        source_interaction_id: UUID | None,
        notice_kind: str,
        notice_text: str,
        correlation_id: UUID,
    ) -> bool:
        return self._enqueue_reconciliation_notice(
            task_manager=task_manager,
            task_id=task_id,
            dedupe_key=f"memory-clarification-failed:{event_id}",
            source_interaction_id=source_interaction_id,
            notice_kind=notice_kind,
            notice_text=notice_text,
            correlation_id=correlation_id,
        )

    def reconcile_pending_clarification_decisions(
        self,
        *,
        task_manager: TaskManager,
        worker_id: str = "mod10-clarification-reconciler",
        consumer_name: str = "mod10-clarification-consumer",
        batch_size: int = 20,
        max_reconcile_attempts: int = 5,
        correlation_id: UUID | None = None,
    ) -> dict[str, int]:
        """Cross-schema reconciler: consume ``MEMORY_CLARIFICATION_DECIDED`` events & sync expiry/cancellations."""
        corr_id = correlation_id or uuid4()
        applied = 0
        denied = 0
        failed = 0
        expired = 0
        notices_sent = 0
        cancelled_interactions = 0

        # 1. Claim and apply MEMORY_CLARIFICATION_DECIDED events emitted by MOD-03.
        seen_event_ids: set[UUID] = set()
        for _ in range(batch_size):
            event = task_manager.claim_next_delivery_event(
                consumer_name=consumer_name,
                worker_id=worker_id,
                event_types=(OutboxEventType.MEMORY_CLARIFICATION_DECIDED,),
            )
            if event is None:
                break
            if event.event_id in seen_event_ids:
                # Event was just released for retry earlier in this pass; yield until next cycle.
                task_manager.release_delivery_event_for_retry(
                    event_id=event.event_id,
                    worker_id=worker_id,
                    error_message=event.last_error or "Deferred retry to next reconciliation pass",
                )
                break
            seen_event_ids.add(event.event_id)

            cand_id: UUID | None = None
            try:
                payload = event.payload
                raw_cand_id = payload.get("candidate_id")
                raw_responder_id = payload.get("responder_user_id")
                response_payload = dict(payload.get("response_payload") or {})
                raw_action = response_payload.get("action")
                if not raw_cand_id or not raw_responder_id or not raw_action:
                    raise MemoryClarificationBindingError(
                        "Malformed MEMORY_CLARIFICATION_DECIDED payload (missing candidate_id, responder_user_id, or action)"
                    )

                cand_id = UUID(str(raw_cand_id))
                responder_uid = UUID(str(raw_responder_id))
                action = ClarificationDecisionAction(str(raw_action))

                raw_targets = response_payload.get("target_memory_unit_ids")
                target_ids: tuple[UUID, ...] | None = None
                if isinstance(raw_targets, list) and raw_targets:
                    target_ids = tuple(UUID(str(x)) for x in raw_targets)
                elif response_payload.get("memory_unit_id"):
                    target_ids = (UUID(str(response_payload["memory_unit_id"])),)

                entity_bindings: dict[str, str] | None = None
                raw_bindings = response_payload.get("entity_bindings")
                if isinstance(raw_bindings, Mapping) and raw_bindings:
                    entity_bindings = {
                        str(k): str(v)
                        for k, v in raw_bindings.items()
                        if str(k).strip() and str(v).strip()
                    }
                elif response_payload.get("mention_ref") and response_payload.get("entity_id"):
                    mref = str(response_payload["mention_ref"]).strip()
                    eid = str(response_payload["entity_id"]).strip()
                    if mref and eid:
                        entity_bindings = {mref: eid}

                refined_content = response_payload.get("refined_content")
                raw_valid_from = response_payload.get("refined_valid_from")
                refined_vf = (
                    datetime.fromisoformat(str(raw_valid_from))
                    if raw_valid_from
                    else None
                )

                decision_result = self.submit_clarification_decision(
                    auth_ctx=MemoryAuthContext(
                        tenant_id=event.tenant_id,
                        actor_user_id=responder_uid,
                        actor_principal=format_ref("user", responder_uid),
                        correlation_id=corr_id,
                    ),
                    candidate_id=cand_id,
                    action=action,
                    expected_task_id=event.task_id,
                    expected_interaction_id=event.interaction_id,
                    expected_operation=(
                        str(payload["expected_operation"])
                        if payload.get("expected_operation") is not None
                        else None
                    ),
                    target_memory_unit_ids=target_ids,
                    entity_bindings=entity_bindings,
                    refined_content=str(refined_content) if refined_content is not None else None,
                    refined_valid_from=refined_vf,
                    idempotency_key=f"outbox-clarification:{event.event_id}",
                )
                task_manager.ack_delivery_event(
                    consumer_name=consumer_name,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                applied += 1

                # Verification-gated completion notice: strictly emit ONLY after zero-retrievability
                # verification passes and DeletionRequestRecord reaches COMPLETED (never before).
                if (
                    action == ClarificationDecisionAction.CONFIRM_DELETION
                    and not decision_result.idempotent_replay
                    and decision_result.deletion_request is not None
                    and decision_result.deletion_request.status == DeletionState.COMPLETED
                ):
                    if self._enqueue_reconciliation_notice(
                        task_manager=task_manager,
                        task_id=event.task_id,
                        dedupe_key=(
                            f"memory-deletion-completed:"
                            f"{decision_result.deletion_request.deletion_request_id}"
                        ),
                        source_interaction_id=event.interaction_id,
                        notice_kind="MEMORY_DELETION_COMPLETED",
                        notice_text=(
                            "Memory permanently deleted and verified removed from retrieval."
                        ),
                        correlation_id=corr_id,
                    ):
                        notices_sent += 1

                # Honest failure notice if a late tap hit an already-expired or deletion-invalidated candidate.
                if (
                    decision_result.idempotent_replay
                    and action != ClarificationDecisionAction.REJECT_DISCARD
                    and decision_result.candidate.status
                    in (
                        ClarificationCandidateStatus.EXPIRED,
                        ClarificationCandidateStatus.REJECTED_DISCARDED,
                    )
                    and decision_result.candidate.resolution_reason != "USER_REJECTED"
                ):
                    if self._enqueue_reconciliation_failure_notice(
                        task_manager=task_manager,
                        task_id=event.task_id,
                        event_id=event.event_id,
                        source_interaction_id=event.interaction_id,
                        notice_kind="MEMORY_CLARIFICATION_STALE",
                        notice_text=(
                            "Your selection was recorded, but this memory request was no longer active "
                            "(it expired or the underlying memory had already changed). No change was made."
                        ),
                        correlation_id=corr_id,
                    ):
                        notices_sent += 1
            except MemoryAuthorizationUnavailableError as exc:
                failed += 1
                if event.attempts >= max_reconcile_attempts:
                    self._discard_candidate_on_reconcile_failure(
                        tenant_id=event.tenant_id,
                        candidate_id=cand_id,
                        interaction_id=event.interaction_id,
                        reason="RECONCILIATION_AUTHZ_UNAVAILABLE_EXHAUSTED",
                        correlation_id=corr_id,
                    )
                    task_manager.ack_delivery_event(
                        consumer_name=consumer_name,
                        event_id=event.event_id,
                        worker_id=worker_id,
                    )
                    if self._enqueue_reconciliation_failure_notice(
                        task_manager=task_manager,
                        task_id=event.task_id,
                        event_id=event.event_id,
                        source_interaction_id=event.interaction_id,
                        notice_kind="MEMORY_CLARIFICATION_AUTHZ_UNAVAILABLE",
                        notice_text=(
                            "Your selection was recorded, but the memory action could not be completed "
                            "because authorization verification was unavailable. No change was made."
                        ),
                        correlation_id=corr_id,
                    ):
                        notices_sent += 1
                else:
                    task_manager.release_delivery_event_for_retry(
                        event_id=event.event_id,
                        worker_id=worker_id,
                        error_message=f"{type(exc).__name__}: {str(exc)[:240]}",
                    )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.clarification.reconcile_authz_unavailable",
                    "Deferred MEMORY_CLARIFICATION_DECIDED due to OpenFGA unavailability (fail closed)",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id), "attempts": event.attempts},
                )
            except (MemoryAuthorizationError, MemoryTenantMismatchError) as exc:
                denied += 1
                self._discard_candidate_on_reconcile_failure(
                    tenant_id=event.tenant_id,
                    candidate_id=cand_id,
                    interaction_id=event.interaction_id,
                    reason="RECONCILIATION_AUTHZ_DENIED",
                    correlation_id=corr_id,
                )
                task_manager.ack_delivery_event(
                    consumer_name=consumer_name,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                if self._enqueue_reconciliation_failure_notice(
                    task_manager=task_manager,
                    task_id=event.task_id,
                    event_id=event.event_id,
                    source_interaction_id=event.interaction_id,
                    notice_kind="MEMORY_CLARIFICATION_AUTHZ_DENIED",
                    notice_text=(
                        "Your selection was recorded, but the memory action could not be completed "
                        "because authorization was denied or revoked. No change was made."
                    ),
                    correlation_id=corr_id,
                ):
                    notices_sent += 1
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.clarification.reconcile_denied",
                    f"Permanently rejected MEMORY_CLARIFICATION_DECIDED ({type(exc).__name__})",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id)},
                )
            except MemoryDeletionError as exc:
                failed += 1
                task_manager.ack_delivery_event(
                    consumer_name=consumer_name,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                if self._enqueue_reconciliation_failure_notice(
                    task_manager=task_manager,
                    task_id=event.task_id,
                    event_id=event.event_id,
                    source_interaction_id=event.interaction_id,
                    notice_kind="MEMORY_DELETION_VERIFICATION_FAILED",
                    notice_text=(
                        "Your deletion confirmation was recorded, but permanent deletion could not be "
                        "verified complete. Deletion is not confirmed; Orbi will retry cleanup."
                    ),
                    correlation_id=corr_id,
                ):
                    notices_sent += 1
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "memory.clarification.reconcile_deletion_failed",
                    f"Confirmed memory deletion did not complete verification ({type(exc).__name__})",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id)},
                )
            except (
                MemoryClarificationBindingError,
                MemoryNotFoundError,
                MemoryResolutionError,
                ValueError,
            ) as exc:
                denied += 1
                self._discard_candidate_on_reconcile_failure(
                    tenant_id=event.tenant_id,
                    candidate_id=cand_id,
                    interaction_id=event.interaction_id,
                    reason="RECONCILIATION_INVALID_OR_STALE",
                    correlation_id=corr_id,
                )
                task_manager.ack_delivery_event(
                    consumer_name=consumer_name,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                if self._enqueue_reconciliation_failure_notice(
                    task_manager=task_manager,
                    task_id=event.task_id,
                    event_id=event.event_id,
                    source_interaction_id=event.interaction_id,
                    notice_kind="MEMORY_CLARIFICATION_INVALID",
                    notice_text=(
                        "Your selection was recorded, but the memory update could not be applied "
                        "because the request was invalid or the memory had already changed. No change was made."
                    ),
                    correlation_id=corr_id,
                ):
                    notices_sent += 1
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.clarification.reconcile_denied",
                    f"Permanently rejected MEMORY_CLARIFICATION_DECIDED ({type(exc).__name__})",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id)},
                )
            except Exception as exc:
                failed += 1
                if event.attempts >= max_reconcile_attempts:
                    self._discard_candidate_on_reconcile_failure(
                        tenant_id=event.tenant_id,
                        candidate_id=cand_id,
                        interaction_id=event.interaction_id,
                        reason="RECONCILIATION_RETRIES_EXHAUSTED",
                        correlation_id=corr_id,
                    )
                    task_manager.ack_delivery_event(
                        consumer_name=consumer_name,
                        event_id=event.event_id,
                        worker_id=worker_id,
                    )
                    if self._enqueue_reconciliation_failure_notice(
                        task_manager=task_manager,
                        task_id=event.task_id,
                        event_id=event.event_id,
                        source_interaction_id=event.interaction_id,
                        notice_kind="MEMORY_CLARIFICATION_FAILED",
                        notice_text=(
                            "Your selection was recorded, but the memory update could not be completed "
                            "after repeated attempts. No change was confirmed."
                        ),
                        correlation_id=corr_id,
                    ):
                        notices_sent += 1
                else:
                    task_manager.release_delivery_event_for_retry(
                        event_id=event.event_id,
                        worker_id=worker_id,
                        error_message=f"{type(exc).__name__}: {str(exc)[:240]}",
                    )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.clarification.reconcile_failed",
                    f"Failed applying MEMORY_CLARIFICATION_DECIDED event ({type(exc).__name__})",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id), "attempts": event.attempts},
                )

        # 2. Expire/cancel quarantined candidates whose MOD-03 interaction expired or was cancelled.
        with self._pools.memory_connection() as conn:
            pending_rows = conn.execute(
                """
                SELECT candidate_id, tenant_id, interaction_id, source_task_id, owner_principal
                FROM orbi_memory.memory_resolution_candidates
                WHERE status = 'PENDING_CLARIFICATION'
                  AND interaction_id IS NOT NULL
                LIMIT %s
                """,
                (int(batch_size),),
            ).fetchall()

        for prow in pending_rows:
            inter = task_manager.get_interaction(prow["interaction_id"])
            if inter is None:
                continue
            if inter.status in (InteractionStatus.EXPIRED, InteractionStatus.CANCELLED):
                new_status = (
                    ClarificationCandidateStatus.EXPIRED.value
                    if inter.status == InteractionStatus.EXPIRED
                    else ClarificationCandidateStatus.REJECTED_DISCARDED.value
                )
                reason = f"INTERACTION_{inter.status.value}"
                if self._finalize_expired_or_cancelled_candidate(
                    tenant_id=prow["tenant_id"],
                    candidate_id=prow["candidate_id"],
                    source_task_id=prow["source_task_id"],
                    interaction_id=prow["interaction_id"],
                    new_status=new_status,
                    reason=reason,
                    correlation_id=corr_id,
                ):
                    expired += 1

        # 3. Cancel still-PENDING standalone MOD-03 interactions whose candidate was discarded/expired (e.g., deletion cleanup).
        with self._pools.memory_connection() as conn:
            stale_linked_rows = conn.execute(
                """
                SELECT candidate_id, interaction_id, resolution_reason
                FROM orbi_memory.memory_resolution_candidates
                WHERE status IN ('REJECTED_DISCARDED', 'EXPIRED')
                  AND interaction_id IS NOT NULL
                  AND resolution_reason IN ('TARGET_MEMORY_DELETED', 'INTERACTION_EXPIRED')
                ORDER BY updated_at DESC
                LIMIT %s
                """,
                (int(batch_size),),
            ).fetchall()
        for srow in stale_linked_rows:
            if task_manager.cancel_standalone_interaction(
                interaction_id=srow["interaction_id"],
                reason=str(srow["resolution_reason"] or "CANDIDATE_DISCARDED"),
                actor="system:memory_clarification_reconciler",
                correlation_id=corr_id,
            ):
                cancelled_interactions += 1

        return {
            "applied": applied,
            "denied": denied,
            "failed": failed,
            "expired": expired,
            "notices_sent": notices_sent,
            "cancelled_interactions": cancelled_interactions,
        }

    # ------------------------------------------------------------------
    # Internal deterministic resolution & atomic PostgreSQL commit logic
    # ------------------------------------------------------------------

    def _find_same_scope_active_matches(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        visibility_scope: VisibilityScope,
        content_hash: str,
        cleaned_content: str,
        subject_entity_ids: Sequence[str],
        target_memory_unit_id: UUID | None,
    ) -> list[MemoryUnit]:
        """Query candidate active beliefs STRICTLY within the same tenant + visibility scope."""
        clauses = [
            "tenant_id = %s",
            "deletion_state = 'ACTIVE'",
            "recorded_to IS NULL",
            "visibility_scope = %s",
        ]
        params: list[Any] = [auth_ctx.tenant_id, visibility_scope.value]
        if visibility_scope == VisibilityScope.PRIVATE_USER:
            clauses.append("owner_principal = %s")
            params.append(auth_ctx.actor_principal)

        match_predicates: list[str] = ["content_hash = %s"]
        params.append(content_hash)
        canonical_norm = " ".join(_canonical_token_sequence(cleaned_content))
        if canonical_norm:
            match_predicates.append(
                "btrim(regexp_replace(lower(coalesce(content, '')), '[^a-z0-9]+', ' ', 'g')) = %s"
            )
            params.append(canonical_norm)
        if target_memory_unit_id is not None:
            match_predicates.append("memory_unit_id = %s")
            params.append(target_memory_unit_id)
        if subject_entity_ids:
            match_predicates.append("subject_entity_ids && %s::text[]")
            params.append(list(subject_entity_ids))

        clauses.append("(" + " OR ".join(match_predicates) + ")")

        sql = f"""
            SELECT memory_unit_id
            FROM orbi_memory.memory_units
            WHERE {" AND ".join(clauses)}
            ORDER BY updated_at DESC, created_at DESC
            LIMIT 25
        """
        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        cand_ids = [r["memory_unit_id"] for r in rows]
        if not cand_ids:
            return []

        units, failed_closed, reason = self._store.get_authorized_memory_units(
            auth_ctx=auth_ctx,
            candidate_ids=cand_ids,
            active_belief_only=True,
        )
        if failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot read same-scope resolution candidates fail-closed: {reason}"
            )
        return units

    def _commit_entity_disambiguation(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cand: MemoryResolutionCandidateRecord,
        action: ClarificationDecisionAction,
        entity_bindings: Mapping[str, str] | None,
        refined_content: str | None,
        refined_valid_from: datetime | None,
        expected_interaction_id: UUID | None = None,
        idempotency_key: str | None,
        correlation_id: UUID,
    ) -> ClarificationDecisionResult:
        """Apply bound user entity disambiguation and commit resolved graph assertions."""
        from orbi.modules.mod10_memory.entity_resolver import EntityResolver

        meta = cand.proposed_metadata
        ambiguous_list = list(meta.get("ambiguous_mentions") or ())
        provisional_mentions = list(meta.get("provisional_mentions") or ())
        provisional_edges = list(meta.get("provisional_edges") or ())
        final_map: dict[str, str] = {
            str(k): str(v) for k, v in dict(meta.get("resolved_entity_map") or {}).items()
        }

        if action == ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING:
            if not entity_bindings:
                raise MemoryClarificationBindingError(
                    "RESOLVE_ENTITY_EXISTING requires explicit entity_bindings for ambiguous mentions"
                )
            for item in ambiguous_list:
                ref = str(item.get("mention_ref") or "")
                chosen_id = entity_bindings.get(ref)
                allowed_ids = {
                    str(opt.get("entity_id"))
                    for opt in (item.get("candidate_options") or ())
                    if opt.get("entity_id")
                }
                if not chosen_id or chosen_id not in allowed_ids:
                    raise MemoryClarificationBindingError(
                        f"Selected entity_id {chosen_id!r} for mention {ref!r} is not in bound "
                        "authorized candidate options"
                    )
                final_map[ref] = chosen_id
        else:
            # RESOLVE_ENTITY_NEW: allocate fresh collision-free entity IDs without touching existing ones.
            allocated = set(
                self._store.graph_fact_store.list_entity_ids(tenant_id=auth_ctx.tenant_id)
            )
            allocated.update(final_map.values())
            for item in ambiguous_list:
                ref = str(item.get("mention_ref") or "")
                etype = str(item.get("entity_type") or "entity")
                sname = str(item.get("surface_name") or ref)
                new_id, _ = EntityResolver._allocate_entity_id_from_set(
                    entity_type=etype,
                    surface_name=sname,
                    allocated_ids=allocated,
                    distinguishing_hint=f"clarification:{cand.candidate_id}:{ref}",
                )
                allocated.add(new_id)
                final_map[ref] = new_id

        graph_entities: list[GraphEntityAssertionInput] = []
        subject_ids: list[str] = list(cand.subject_entity_ids)
        for pm in provisional_mentions:
            ref = str(pm.get("mention_ref") or "")
            eid = final_map.get(ref)
            if not eid:
                continue
            subject_ids.append(eid)
            etype = str(pm.get("entity_type") or "entity")
            sname = str(pm.get("surface_name") or eid)
            ckey = eid.split(":", 1)[1] if ":" in eid else eid
            attrs = dict(pm.get("attributes") or {})
            if pm.get("aliases"):
                attrs.setdefault("aliases", list(pm["aliases"]))
            graph_entities.append(
                GraphEntityAssertionInput(
                    entity_id=eid,
                    entity_type=etype,
                    canonical_key=ckey,
                    label=sname,
                    attributes=attrs,
                )
            )

        graph_edges: list[GraphEdgeInput] = []
        for pe in provisional_edges:
            src_id = final_map.get(str(pe.get("from_mention_ref") or ""))
            dst_id = final_map.get(str(pe.get("to_mention_ref") or ""))
            pred = str(pe.get("predicate") or "").strip()
            if src_id and dst_id and pred:
                graph_edges.append(
                    GraphEdgeInput(
                        from_entity_id=src_id,
                        predicate=pred,
                        to_entity_id=dst_id,
                        attributes=dict(pe.get("attributes") or {}),
                        valid_from=(
                            datetime.fromisoformat(pe["valid_from"]) if pe.get("valid_from") else None
                        ),
                        valid_to=(
                            datetime.fromisoformat(pe["valid_to"]) if pe.get("valid_to") else None
                        ),
                    )
                )

        commit_candidate = MemoryCandidateInput(
            content=(refined_content.strip() if refined_content and refined_content.strip() else cand.proposed_content),
            summary=cand.proposed_summary,
            subject_entity_ids=tuple(dict.fromkeys(subject_ids)),
            proposed_visibility=cand.visibility_scope,
            explicit_user_confirmation=(cand.visibility_scope != VisibilityScope.PRIVATE_USER),
            category=(str(meta["category"]) if meta.get("category") is not None else None),
            is_sensitive=cand.is_sensitive,
            source_provenance=f"clarification:{cand.candidate_id}|origin:{cand.original_source_provenance}",
            trust_tier=TrustTier.USER_EXPLICIT,
            confidence=1.0,
            source_task_id=cand.source_task_id,
            valid_from=refined_valid_from or cand.proposed_valid_from,
            valid_to=cand.proposed_valid_to,
            proposed_outcome=ResolutionOutcome.CREATE,
            graph_entities=tuple(graph_entities),
            graph_edges=tuple(graph_edges),
        )
        res = self.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=commit_candidate,
            idempotency_key=idempotency_key or f"clarification-entity:{cand.candidate_id}",
        )
        if res.memory_unit is None:
            raise MemoryResolutionError(
                f"Entity disambiguation commit did not produce a MemoryUnit "
                f"(outcome={res.outcome.value}, reason={res.reason})"
            )

        with self._pools.memory_connection() as conn:
            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_resolution_candidates
                SET status = 'RESOLVED_COMMITTED',
                    interaction_id = COALESCE(interaction_id, %s),
                    resolved_memory_unit_id = %s,
                    resolution_reason = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING {_CANDIDATE_COLUMNS}
                """,
                (
                    expected_interaction_id,
                    res.memory_unit.memory_unit_id,
                    action.value,
                    auth_ctx.tenant_id,
                    cand.candidate_id,
                ),
            ).fetchone()
            assert updated_row is not None
            updated_cand = _row_to_candidate(updated_row)

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=cand.source_task_id,
                interaction_id=updated_cand.interaction_id,
                event_type="memory.clarification.entity_disambiguated",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "candidate_id": str(cand.candidate_id),
                    "action": action.value,
                    "resolved_memory_unit_id": str(res.memory_unit.memory_unit_id),
                    "resolved_entity_count": len(final_map),
                },
                conn=conn,
            )

        return ClarificationDecisionResult(
            candidate=updated_cand,
            action=action,
            memory_unit=res.memory_unit,
            reason=action.value,
        )

    def _decide_resolution(
        self,
        *,
        candidate: MemoryCandidateInput,
        cleaned_content: str,
        content_hash: str,
        resolved_valid_from: datetime,
        same_scope_matches: Sequence[MemoryUnit],
    ) -> tuple[ResolutionOutcome, MemoryUnit | None, tuple[UUID, ...], str]:
        """Pure deterministic MOD-10 decision function enforcing trust-tier dominance & conflict rules."""
        hint = candidate.proposed_outcome
        cand_rank = _TRUST_RANK[candidate.trust_tier]
        auto_supersede_disabled = (not candidate.allow_auto_supersede) or (
            candidate.trust_tier == TrustTier.USER_INFERRED
        )

        # 1. Explicit NEEDS_CLARIFICATION hint always quarantines.
        if hint == ResolutionOutcome.NEEDS_CLARIFICATION:
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                tuple(u.memory_unit_id for u in same_scope_matches),
                "EXPLICIT_CLARIFICATION_HINT",
            )

        # 2. Semantic equivalence check in the same scope -> REINFORCE ONLY when temporal scope is compatible.
        equiv_match = next(
            (
                u
                for u in same_scope_matches
                if u.content_hash == content_hash
                or _are_semantically_equivalent(u.content, cleaned_content)
            ),
            None,
        )
        if equiv_match is not None and hint in (None, ResolutionOutcome.REINFORCE, ResolutionOutcome.CREATE):
            if _are_temporal_scopes_compatible(equiv_match, resolved_valid_from, candidate.valid_to):
                return (
                    ResolutionOutcome.REINFORCE,
                    equiv_match,
                    (equiv_match.memory_unit_id,),
                    "EXACT_SAME_SCOPE_CORROBORATION",
                )
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                (equiv_match.memory_unit_id,),
                "TEMPORAL_SCOPE_MISMATCH_QUARANTINE",
            )

        # 3. Identify target unit if explicitly targeted or matched by subject overlap.
        target_unit: MemoryUnit | None = None
        if candidate.target_memory_unit_id is not None:
            target_unit = next(
                (u for u in same_scope_matches if u.memory_unit_id == candidate.target_memory_unit_id),
                None,
            )
            if target_unit is None:
                raise MemoryResolutionError(
                    f"target_memory_unit_id {candidate.target_memory_unit_id} was not found as an active "
                    "authorized belief in the same visibility scope"
                )
        elif len(same_scope_matches) == 1:
            target_unit = same_scope_matches[0]

        # 4. No matching/conflicting same-scope active belief -> CREATE (or quarantine if very low confidence).
        if not same_scope_matches:
            if candidate.confidence < _LOW_CONFIDENCE_CLARIFICATION_THRESHOLD:
                return (
                    ResolutionOutcome.NEEDS_CLARIFICATION,
                    None,
                    (),
                    "LOW_CONFIDENCE_NOVEL_CANDIDATE",
                )
            return ResolutionOutcome.CREATE, None, (), "NOVEL_SAME_SCOPE_BELIEF"

        # 5. Multiple overlapping same-scope beliefs without an explicit target_memory_unit_id -> quarantine.
        if target_unit is None:
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                tuple(u.memory_unit_id for u in same_scope_matches),
                "MULTIPLE_CONFLICTING_BELIEFS",
            )

        # 6. Trust-tier dominance: lower trust (UNTRUSTED_EXTERNAL or USER_INFERRED) can NEVER
        #    overwrite, refine, supersede, or downgrade a higher-trust belief.
        existing_rank = _TRUST_RANK[target_unit.trust_tier]
        if cand_rank < existing_rank:
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                (target_unit.memory_unit_id,),
                "TRUST_TIER_DOMINANCE_QUARANTINE",
            )

        # 7. Low-confidence mutations always quarantine rather than silently overwriting.
        if candidate.confidence < _LOW_CONFIDENCE_CLARIFICATION_THRESHOLD:
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                (target_unit.memory_unit_id,),
                "LOW_CONFIDENCE_CONFLICT",
            )

        # 8. Automatic extraction / auto_supersede=False guard:
        #    NEVER silently refine, correct, or supersede an existing belief (even same-tier USER_INFERRED).
        if auto_supersede_disabled:
            return (
                ResolutionOutcome.NEEDS_CLARIFICATION,
                None,
                (target_unit.memory_unit_id,),
                "AUTO_SUPERSEDE_DISABLED_QUARANTINE",
            )

        # 9. Validated explicit transitions (REFINE / SUPERSEDE_SUCCESSION / SUPERSEDE_CORRECTION / REINFORCE).
        if hint == ResolutionOutcome.REINFORCE:
            if not _are_temporal_scopes_compatible(target_unit, resolved_valid_from, candidate.valid_to):
                return (
                    ResolutionOutcome.NEEDS_CLARIFICATION,
                    None,
                    (target_unit.memory_unit_id,),
                    "TEMPORAL_SCOPE_MISMATCH_QUARANTINE",
                )
            return ResolutionOutcome.REINFORCE, target_unit, (target_unit.memory_unit_id,), "HINT_REINFORCE"
        if hint == ResolutionOutcome.REFINE:
            return ResolutionOutcome.REFINE, target_unit, (target_unit.memory_unit_id,), "HINT_REFINE"
        if hint == ResolutionOutcome.SUPERSEDE_SUCCESSION:
            return (
                ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_unit,
                (target_unit.memory_unit_id,),
                "HINT_SUPERSEDE_SUCCESSION",
            )
        if hint == ResolutionOutcome.SUPERSEDE_CORRECTION:
            return (
                ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_unit,
                (target_unit.memory_unit_id,),
                "HINT_SUPERSEDE_CORRECTION",
            )
        if hint == ResolutionOutcome.CREATE:
            # Caller explicitly asked to create a distinct coexisting belief on the same subject.
            return ResolutionOutcome.CREATE, None, (), "HINT_COEXISTING_CREATE"

        # 10. Heuristic fallback when no hint was provided and a same-scope subject belief exists:
        #     - Strict superset enrichment -> REFINE
        #     - Otherwise conflicting claim with ambiguous succession vs. correction -> NEEDS_CLARIFICATION
        existing_norm = _normalize_text(target_unit.content or "")
        cand_norm = _normalize_text(cleaned_content)
        existing_tokens = _tokenize(existing_norm)
        cand_tokens = _tokenize(cand_norm)
        if existing_norm and existing_norm in cand_norm and len(cand_norm) > len(existing_norm):
            return ResolutionOutcome.REFINE, target_unit, (target_unit.memory_unit_id,), "DETERMINISTIC_SUPERSET_REFINE"
        if existing_tokens and existing_tokens.issubset(cand_tokens) and len(cand_tokens) > len(existing_tokens):
            return ResolutionOutcome.REFINE, target_unit, (target_unit.memory_unit_id,), "DETERMINISTIC_TOKEN_REFINE"

        return (
            ResolutionOutcome.NEEDS_CLARIFICATION,
            None,
            (target_unit.memory_unit_id,),
            "AMBIGUOUS_SAME_SCOPE_CONFLICT",
        )

    def _require_curator_permission(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
        correlation_id: UUID,
    ) -> None:
        authz = self._authz_service.authorize_memory_mutation(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_id=memory_unit_id,
            relation="curator",
            correlation_id=correlation_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify curator authorization fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Actor {auth_ctx.actor_principal} lacks curator permission on memory_unit:{memory_unit_id}"
            )

    def _commit_create(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidateInput,
        resolved_valid_from: datetime,
        idempotency_key: str | None,
        correlation_id: UUID,
    ) -> MemoryUnit:
        unit = self._store.create_memory_unit(
            tenant_id=auth_ctx.tenant_id,
            created_by_user_id=auth_ctx.actor_user_id,
            content=candidate.content,
            summary=candidate.summary,
            subject_entity_ids=candidate.subject_entity_ids,
            proposed_visibility=candidate.proposed_visibility,
            explicit_user_confirmation=candidate.explicit_user_confirmation,
            approved_sharing_rule_id=candidate.approved_sharing_rule_id,
            category=candidate.category,
            is_sensitive=candidate.is_sensitive,
            custom_reader_user_ids=candidate.custom_reader_user_ids,
            source_provenance=candidate.source_provenance,
            trust_tier=candidate.trust_tier,
            confidence=candidate.confidence,
            source_task_id=candidate.source_task_id,
            valid_from=resolved_valid_from,
            valid_to=candidate.valid_to,
            graph_entities=candidate.graph_entities,
            graph_edges=candidate.graph_edges,
            correlation_id=correlation_id,
        )
        if idempotency_key:
            self._record_resolution_idempotency(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=idempotency_key,
                payload={
                    "outcome": ResolutionOutcome.CREATE.value,
                    "memory_unit_id": str(unit.memory_unit_id),
                },
            )
        return unit

    def _commit_reinforce(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_unit: MemoryUnit,
        candidate: MemoryCandidateInput,
        idempotency_key: str | None,
        correlation_id: UUID,
    ) -> MemoryUnit:
        self._require_curator_permission(
            auth_ctx=auth_ctx,
            memory_unit_id=target_unit.memory_unit_id,
            correlation_id=correlation_id,
        )
        now_utc = datetime.now(timezone.utc)
        is_lower_trust_corroboration = (
            _TRUST_RANK[candidate.trust_tier] < _TRUST_RANK[target_unit.trust_tier]
        )
        new_conf = (
            float(target_unit.confidence)
            if is_lower_trust_corroboration
            else min(1.0, max(target_unit.confidence, candidate.confidence) + 0.05)
        )

        with self._pools.memory_connection() as conn:
            self._store._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            locked = conn.execute(
                f"""
                SELECT {_MEMORY_UNIT_COLUMNS}
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (auth_ctx.tenant_id, target_unit.memory_unit_id),
            ).fetchone()
            if locked is None or locked["deletion_state"] != DeletionState.ACTIVE.value or locked["recorded_to"] is not None:
                raise MemoryResolutionError("Target MemoryUnit is no longer an active belief")

            corroborating = list(locked["corroborating_provenance"] or ())
            if candidate.source_provenance and candidate.source_provenance not in corroborating:
                corroborating.append(candidate.source_provenance)

            # Lower-trust corroboration (e.g., USER_INFERRED reinforcing USER_EXPLICIT / SYSTEM_VERIFIED)
            # NEVER alters content, summary, trust_tier, confidence, visibility, valid_from/valid_to,
            # source_provenance, or graph assertions — it strictly appends corroborating provenance.
            persisted_conf = (
                float(locked["confidence"]) if is_lower_trust_corroboration else float(new_conf)
            )
            # Preserve existing category; only fill NULL category on non-lower-trust reinforcement.
            existing_cat = locked.get("memory_category")
            candidate_cat = normalize_memory_category(
                candidate.category,
                strict=(candidate.approved_sharing_rule_id is None),
                fallback=None,
            )
            persisted_cat = (
                existing_cat
                if existing_cat is not None or is_lower_trust_corroboration
                else candidate_cat
            )
            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_units
                SET confirmation_count = confirmation_count + 1,
                    last_confirmed_at = %s,
                    confidence = %s,
                    corroborating_provenance = %s,
                    memory_category = %s,
                    source_version = source_version + 1,
                    updated_at = now()
                WHERE tenant_id = %s AND memory_unit_id = %s
                RETURNING {_MEMORY_UNIT_COLUMNS}
                """,
                (
                    now_utc,
                    persisted_conf,
                    Jsonb(corroborating),
                    persisted_cat,
                    auth_ctx.tenant_id,
                    target_unit.memory_unit_id,
                ),
            ).fetchone()
            assert updated_row is not None
            unit = _row_to_memory_unit(updated_row)

            if not is_lower_trust_corroboration and (candidate.graph_entities or candidate.graph_edges):
                self._store.graph_fact_store.write_unit_facts(
                    conn,
                    tenant_id=auth_ctx.tenant_id,
                    memory_unit_id=unit.memory_unit_id,
                    graph_entities=candidate.graph_entities,
                    graph_edges=candidate.graph_edges,
                )

            self._store._fanout_graph_projection_events_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                events=(
                    (
                        unit.memory_unit_id,
                        "GRAPH_UPSERT",
                        unit.source_version,
                        {
                            "memory_unit_id": str(unit.memory_unit_id),
                            "source_version": unit.source_version,
                            "resolution_origin": ResolutionOrigin.REINFORCE.value,
                            "confirmation_count": unit.confirmation_count,
                        },
                    ),
                ),
            )

            if idempotency_key:
                self._record_resolution_idempotency_in_conn(
                    conn,
                    tenant_id=auth_ctx.tenant_id,
                    idempotency_key=idempotency_key,
                    payload={
                        "outcome": ResolutionOutcome.REINFORCE.value,
                        "memory_unit_id": str(unit.memory_unit_id),
                    },
                )

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=candidate.source_task_id,
                event_type="memory.unit.reinforced",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "memory_unit_id": str(unit.memory_unit_id),
                    "confirmation_count": unit.confirmation_count,
                    "content_hash": unit.content_hash,
                },
                conn=conn,
            )
        return unit

    def _commit_versioned_transition(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_unit: MemoryUnit,
        candidate: MemoryCandidateInput,
        outcome: ResolutionOutcome,
        resolved_visibility: VisibilityScope,
        sharing_basis: str | None,
        resolved_valid_from: datetime,
        idempotency_key: str | None,
        correlation_id: UUID,
    ) -> MemoryUnit:
        """Atomically supersede/refine ``target_unit`` with a new bitemporal version + ACL convergence."""
        self._require_curator_permission(
            auth_ctx=auth_ctx,
            memory_unit_id=target_unit.memory_unit_id,
            correlation_id=correlation_id,
        )

        cleaned_content = candidate.content.strip()
        content_hash = compute_memory_content_hash(cleaned_content)
        now_utc = datetime.now(timezone.utc)
        new_id = uuid4()
        acl_outbox_id = uuid4()
        embedding_outbox_id = uuid4()
        normalized_subjects = list(
            dict.fromkeys(
                [
                    *target_unit.subject_entity_ids,
                    *(s.strip() for s in candidate.subject_entity_ids if isinstance(s, str) and s.strip()),
                ]
            )
        )
        normalized_custom_readers = [str(uid) for uid in dict.fromkeys(candidate.custom_reader_user_ids)]
        resolved_summary = candidate.summary.strip() or cleaned_content[:240]
        candidate_cat = normalize_memory_category(
            candidate.category,
            strict=(candidate.approved_sharing_rule_id is None),
            fallback=None,
        )
        resolved_category = candidate_cat or target_unit.memory_category

        if outcome == ResolutionOutcome.REFINE:
            new_valid_from = target_unit.valid_from
            new_valid_to = candidate.valid_to if candidate.valid_to is not None else target_unit.valid_to
            old_valid_to = target_unit.valid_to
            origin = ResolutionOrigin.REFINE
        elif outcome == ResolutionOutcome.SUPERSEDE_SUCCESSION:
            new_valid_from = max(resolved_valid_from, target_unit.valid_from)
            new_valid_to = candidate.valid_to
            old_valid_to = new_valid_from
            origin = ResolutionOrigin.SUPERSEDE_SUCCESSION
        elif outcome == ResolutionOutcome.SUPERSEDE_CORRECTION:
            new_valid_from = candidate.valid_from or target_unit.valid_from
            new_valid_to = candidate.valid_to
            # Preserve prior valid_to untouched while closing recorded_to=now_utc & superseded_by=new_id
            # so historical queries (as_of_recorded_ts=None) exclude the error via resolution_origin,
            # while past system-time snapshots (as_of_recorded_ts < now_utc) reconstruct prior belief accurately.
            old_valid_to = target_unit.valid_to
            origin = ResolutionOrigin.SUPERSEDE_CORRECTION
        else:
            raise MemoryResolutionError(f"Unsupported versioned outcome: {outcome.value}")

        with self._pools.memory_connection() as conn:
            self._store._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            if resolved_visibility == VisibilityScope.CUSTOM_ACL:
                for reader_uid in dict.fromkeys(candidate.custom_reader_user_ids):
                    self._store._require_tenant_member(
                        conn,
                        tenant_id=auth_ctx.tenant_id,
                        user_id=reader_uid,
                    )

            locked = conn.execute(
                """
                SELECT memory_unit_id, deletion_state, recorded_to, visibility_scope, owner_principal
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (auth_ctx.tenant_id, target_unit.memory_unit_id),
            ).fetchone()
            if (
                locked is None
                or locked["deletion_state"] != DeletionState.ACTIVE.value
                or locked["recorded_to"] is not None
            ):
                raise MemoryResolutionError("Target MemoryUnit is no longer an active belief")
            if locked["visibility_scope"] != resolved_visibility.value:
                raise MemoryResolutionError("Cross-scope refinement/supersession is strictly prohibited")

            # 1. Insert new version first (so FK superseded_by -> new_id is valid immediately).
            new_row = conn.execute(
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
                    new_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    normalized_subjects,
                    resolved_visibility.value,
                    sharing_basis,
                    candidate.is_sensitive or target_unit.is_sensitive,
                    cleaned_content,
                    resolved_summary,
                    content_hash,
                    candidate.source_provenance,
                    candidate.trust_tier.value,
                    float(candidate.confidence),
                    candidate.source_task_id,
                    origin.value,
                    new_valid_from,
                    new_valid_to,
                    now_utc,
                    resolved_category,
                ),
            ).fetchone()
            assert new_row is not None
            new_unit = _row_to_memory_unit(new_row)

            # 2. Atomically retire the prior belief row via shared helper (exact single +1 source_version).
            retired_source_version = self._store._retire_belief_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                memory_unit_id=target_unit.memory_unit_id,
                valid_to=old_valid_to,
                recorded_to=now_utc,
                superseded_by=new_id,
                close_valid_time=False,
            )

            # 3. Write graph projections for the new version.
            if candidate.graph_entities or candidate.graph_edges:
                self._store.graph_fact_store.write_unit_facts(
                    conn,
                    tenant_id=auth_ctx.tenant_id,
                    memory_unit_id=new_id,
                    graph_entities=candidate.graph_entities,
                    graph_edges=candidate.graph_edges,
                )

            # 4. Conditional graph projection fan-out (Level 3.5 shared advisory -> Level 4 FOR SHARE -> Level 7)
            # plus explicit target_consumer ACL_UPDATE and EMBEDDING UPSERT rows in the same atomic TX.
            self._store._fanout_graph_projection_events_in_conn(
                conn,
                tenant_id=auth_ctx.tenant_id,
                events=(
                    (
                        new_id,
                        "GRAPH_UPSERT",
                        new_unit.source_version,
                        {
                            "memory_unit_id": str(new_id),
                            "source_version": new_unit.source_version,
                            "resolution_origin": origin.value,
                            "supersedes": str(target_unit.memory_unit_id),
                        },
                    ),
                    (
                        target_unit.memory_unit_id,
                        "GRAPH_RETIRE",
                        retired_source_version,
                        {
                            "memory_unit_id": str(target_unit.memory_unit_id),
                            "source_version": retired_source_version,
                            "superseded_by": str(new_id),
                            "resolution_origin": origin.value,
                        },
                    ),
                ),
            )
            acl_payload: dict[str, Any] = {
                "memory_unit_id": str(new_id),
                "content_hash": content_hash,
                "resolution_origin": origin.value,
                "supersedes": str(target_unit.memory_unit_id),
                "source_version": new_unit.source_version,
            }
            if resolved_visibility == VisibilityScope.CUSTOM_ACL and normalized_custom_readers:
                acl_payload["custom_reader_user_ids"] = normalized_custom_readers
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
                VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', %s, %s, 'PENDING')
                """,
                (acl_outbox_id, auth_ctx.tenant_id, new_id, new_unit.source_version, Jsonb(acl_payload)),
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
                VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, %s, 'PENDING')
                """,
                (
                    embedding_outbox_id,
                    auth_ctx.tenant_id,
                    new_id,
                    new_unit.source_version,
                    Jsonb(
                        {
                            "memory_unit_id": str(new_id),
                            "content_hash": content_hash,
                            "resolution_origin": origin.value,
                            "source_version": new_unit.source_version,
                            "operation": "EMBEDDING_UPSERT",
                        }
                    ),
                ),
            )

            if idempotency_key:
                self._record_resolution_idempotency_in_conn(
                    conn,
                    tenant_id=auth_ctx.tenant_id,
                    idempotency_key=idempotency_key,
                    payload={
                        "outcome": outcome.value,
                        "memory_unit_id": str(new_id),
                        "superseded_memory_unit_id": str(target_unit.memory_unit_id),
                    },
                )

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=candidate.source_task_id,
                event_type=f"memory.unit.{outcome.value.lower()}",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "memory_unit_id": str(new_id),
                    "superseded_memory_unit_id": str(target_unit.memory_unit_id),
                    "visibility_scope": resolved_visibility.value,
                    "content_hash": content_hash,
                    "outbox_event_id": str(acl_outbox_id),
                },
                conn=conn,
            )

        # 5. Immediate post-commit OpenFGA convergence (PG-first outbox pattern from M6.1).
        self._store.sync_acl_outbox_event(
            tenant_id=auth_ctx.tenant_id,
            event_id=acl_outbox_id,
            worker_id=f"inline:{outcome.value.lower()}",
            actor=auth_ctx.actor_principal,
            correlation_id=correlation_id,
        )
        # 6. Best-effort post-commit embedding sync (never blocks refinement/supersession).
        if self._store.embedding_adapter is not None:
            self._store.sync_embedding_outbox_event(
                tenant_id=auth_ctx.tenant_id,
                event_id=embedding_outbox_id,
                worker_id=f"inline:{outcome.value.lower()}",
                actor=auth_ctx.actor_principal,
                correlation_id=correlation_id,
                reraise_on_failure=False,
            )
        refreshed = self._store.get_memory_unit(new_id)
        return refreshed if refreshed is not None else new_unit

    def _persist_quarantine_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidateInput,
        visibility_scope: VisibilityScope,
        sharing_basis: str | None,
        resolved_valid_from: datetime,
        conflicting_ids: Sequence[UUID],
        operation: ClarificationOperation,
        reason: str,
        idempotency_key: str | None,
        correlation_id: UUID,
        extra_metadata: Mapping[str, Any] | None = None,
    ) -> MemoryResolutionCandidateRecord:
        candidate_id = uuid4()
        normalized_subjects = list(
            dict.fromkeys(
                s.strip() for s in candidate.subject_entity_ids if isinstance(s, str) and s.strip()
            )
        )
        proposed_metadata: dict[str, Any] = {
            "operation": operation.value,
            "graph_entities": _serialize_graph_entities(candidate.graph_entities),
            "graph_edges": _serialize_graph_edges(candidate.graph_edges),
            "custom_reader_user_ids": [str(u) for u in candidate.custom_reader_user_ids],
            "category": candidate.category,
        }
        if extra_metadata:
            proposed_metadata.update(extra_metadata)

        with self._pools.memory_connection() as conn:
            self._store._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_resolution_candidates (
                    candidate_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    subject_entity_ids,
                    visibility_scope,
                    sharing_basis,
                    is_sensitive,
                    proposed_content,
                    proposed_summary,
                    proposed_valid_from,
                    proposed_valid_to,
                    original_source_provenance,
                    original_trust_tier,
                    confidence,
                    conflicting_memory_unit_ids,
                    proposed_outcome,
                    status,
                    source_task_id,
                    proposed_metadata,
                    resolution_reason
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    'NEEDS_CLARIFICATION', 'PENDING_CLARIFICATION', %s, %s, %s
                )
                RETURNING {_CANDIDATE_COLUMNS}
                """,
                (
                    candidate_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    normalized_subjects,
                    visibility_scope.value,
                    sharing_basis,
                    candidate.is_sensitive,
                    candidate.content.strip(),
                    candidate.summary.strip() or candidate.content.strip()[:240],
                    resolved_valid_from,
                    candidate.valid_to,
                    candidate.source_provenance,
                    candidate.trust_tier.value,
                    float(candidate.confidence),
                    list(conflicting_ids),
                    candidate.source_task_id,
                    Jsonb(proposed_metadata),
                    reason,
                ),
            ).fetchone()
            assert row is not None
            record = _row_to_candidate(row)

            if idempotency_key:
                self._record_resolution_idempotency_in_conn(
                    conn,
                    tenant_id=auth_ctx.tenant_id,
                    idempotency_key=idempotency_key,
                    payload={
                        "outcome": ResolutionOutcome.NEEDS_CLARIFICATION.value,
                        "candidate_id": str(candidate_id),
                        "reason": reason,
                    },
                )

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=auth_ctx.tenant_id,
                task_id=candidate.source_task_id,
                event_type="memory.resolution.quarantined",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "candidate_id": str(candidate_id),
                    "operation": operation.value,
                    "reason": reason,
                    "trust_tier": candidate.trust_tier.value,
                    "conflicting_count": len(conflicting_ids),
                },
                conn=conn,
            )
            return record

    def _build_clarification_prompt_payload(
        self,
        *,
        cand: MemoryResolutionCandidateRecord,
        operation: str,
    ) -> dict[str, Any]:
        if operation == ClarificationOperation.CONFIRM_DELETION.value:
            title = "Confirm Memory Deletion"
            presentation_kind = PresentationKind.CONFIRMATION.value
            summaries = cand.proposed_metadata.get("candidate_summaries") or []
            target_label = (
                str(summaries[0].get("summary") or summaries[0].get("memory_unit_id"))
                if summaries
                else ", ".join(str(m) for m in cand.conflicting_memory_unit_ids)
            )
            prompt = f"Please confirm permanent deletion of this memory: {target_label}"
            options = [
                {
                    "option_id": "confirm_del",
                    "action": ClarificationDecisionAction.CONFIRM_DELETION.value,
                    "target_memory_unit_ids": [str(m) for m in cand.conflicting_memory_unit_ids],
                    "label": _clamp_button_label("Confirm permanent deletion"),
                    "style": "danger",
                },
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Cancel (keep memory)"),
                    "style": "secondary",
                },
            ]
        elif operation == ClarificationOperation.DISAMBIGUATE_DELETION.value:
            title = "Select Memory to Delete"
            presentation_kind = PresentationKind.CHOICE.value
            summaries = cand.proposed_metadata.get("candidate_summaries") or []
            prompt = "Multiple matching memories were found. Select which memory to permanently delete, or cancel."
            options = []
            for idx, item in enumerate(summaries):
                uid_str = str(item.get("memory_unit_id") or "").strip()
                if not uid_str:
                    continue
                options.append(
                    {
                        "option_id": f"del_{idx}",
                        "action": ClarificationDecisionAction.CONFIRM_DELETION.value,
                        "memory_unit_id": uid_str,
                        "target_memory_unit_ids": [uid_str],
                        "label": _clamp_button_label(f"Delete: {item.get('summary') or uid_str}"),
                        "style": "danger",
                    }
                )
            options.append(
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Cancel (keep all)"),
                    "style": "secondary",
                }
            )
        elif operation == ClarificationOperation.CONFIRM_SHARE.value:
            title = "Confirm Memory Sharing"
            presentation_kind = PresentationKind.CONFIRMATION.value
            prompt = (
                f"Confirm sharing this memory with scope '{cand.visibility_scope.value}': "
                f"{cand.proposed_summary}"
            )
            options = [
                {
                    "option_id": "confirm_share",
                    "action": ClarificationDecisionAction.CONFIRM_SHARE.value,
                    "label": _clamp_button_label("Confirm sharing"),
                    "style": "primary",
                },
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Cancel (keep private)"),
                    "style": "secondary",
                },
            ]
        elif operation == ClarificationOperation.DISAMBIGUATE_ENTITY.value:
            title = "Clarify Memory Entity"
            presentation_kind = PresentationKind.CHOICE.value
            ambiguous = cand.proposed_metadata.get("ambiguous_mentions") or []
            mention_names = ", ".join(
                str(m.get("surface_name") or m.get("mention_ref") or "entity")
                for m in ambiguous
                if isinstance(m, Mapping)
            )
            prompt = (
                f"Please clarify which entity '{mention_names or 'mentioned'}' refers to before saving: "
                f"{cand.proposed_summary}"
            )
            options = []
            opt_idx = 0
            for item in ambiguous:
                if not isinstance(item, Mapping):
                    continue
                mref = str(item.get("mention_ref") or "").strip()
                for opt in item.get("candidate_options") or ():
                    if isinstance(opt, Mapping):
                        eid = str(opt.get("entity_id") or "").strip()
                        raw_label = str(
                            opt.get("distinguishing_summary")
                            or opt.get("display_label")
                            or eid
                        )
                        if mref and eid:
                            options.append(
                                {
                                    "option_id": f"ent_{opt_idx}",
                                    "action": ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING.value,
                                    "mention_ref": mref,
                                    "entity_id": eid,
                                    "entity_bindings": {mref: eid},
                                    "label": _clamp_button_label(raw_label),
                                    "style": "primary",
                                }
                            )
                            opt_idx += 1
            options.append(
                {
                    "option_id": "ent_new",
                    "action": ClarificationDecisionAction.RESOLVE_ENTITY_NEW.value,
                    "label": _clamp_button_label("Create a new separate entity"),
                    "style": "secondary",
                }
            )
            options.append(
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Discard proposed memory"),
                    "style": "secondary",
                }
            )
        elif not cand.conflicting_memory_unit_ids:
            presentation_kind = PresentationKind.CONFIRMATION.value
            reason_code = str(cand.resolution_reason or "")
            if cand.is_sensitive or "TIER_B_SENSITIVE" in reason_code:
                title = "Confirm Saving Sensitive Memory"
                prompt = (
                    "This memory contains sensitive personal information. Confirm if you want "
                    f"Orbi to save it privately (private_user, never auto-shared): {cand.proposed_summary}"
                )
            elif "TOMBSTONED" in reason_code:
                title = "Confirm Re-Saving Deleted Memory"
                prompt = (
                    "A matching memory was previously deleted. Confirm if you want to save this "
                    f"as a new private memory: {cand.proposed_summary}"
                )
            else:
                title = "Confirm Saving Memory"
                prompt = f"Please confirm saving this private memory: {cand.proposed_summary}"
            options = [
                {
                    "option_id": "confirm_save",
                    "action": ClarificationDecisionAction.COMMIT_CREATE.value,
                    "label": _clamp_button_label("Confirm and save privately"),
                    "style": "primary",
                },
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Cancel (do not save)"),
                    "style": "secondary",
                },
            ]
        else:
            title = "Clarify Memory Update"
            presentation_kind = PresentationKind.CLARIFICATION.value
            prompt = (
                f"Clarification needed before updating memory ({cand.resolution_reason or 'conflict'}): "
                f"{cand.proposed_summary}"
            )
            options = [
                {
                    "option_id": "supersede_new",
                    "action": ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION.value,
                    "label": _clamp_button_label("Update as a new change (keep history)"),
                    "style": "primary",
                },
                {
                    "option_id": "correct_old",
                    "action": ClarificationDecisionAction.COMMIT_SUPERSEDE_CORRECTION.value,
                    "label": _clamp_button_label("Correct previous mistake"),
                    "style": "primary",
                },
                {
                    "option_id": "refine",
                    "action": ClarificationDecisionAction.COMMIT_REFINE.value,
                    "label": _clamp_button_label("Refine existing memory"),
                    "style": "secondary",
                },
                {
                    "option_id": "cancel",
                    "action": ClarificationDecisionAction.REJECT_DISCARD.value,
                    "label": _clamp_button_label("Discard proposed change"),
                    "style": "secondary",
                },
            ]

        return {
            "clarification_kind": "MEMORY_CLARIFICATION",
            "presentation_kind": presentation_kind,
            "title": title,
            "candidate_id": str(cand.candidate_id),
            "proposed_operation": operation,
            "target_memory_unit_ids": [str(m) for m in cand.conflicting_memory_unit_ids],
            "prompt": prompt,
            "options": options,
        }

    def _record_resolution_idempotency(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
        payload: Mapping[str, Any],
    ) -> None:
        with self._pools.memory_connection() as conn:
            self._record_resolution_idempotency_in_conn(
                conn,
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                payload=payload,
            )

    def _record_resolution_idempotency_in_conn(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        idempotency_key: str,
        payload: Mapping[str, Any],
    ) -> None:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_processed_events (
                consumer_name, idempotency_key, tenant_id, result_payload
            )
            VALUES ('mod10_resolution', %s, %s, %s)
            ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
            """,
            (idempotency_key, tenant_id, Jsonb(dict(payload))),
        )

    def _load_resolution_idempotency(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> MemoryResolutionResult | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT result_payload
                FROM orbi_memory.memory_sync_processed_events
                WHERE consumer_name = 'mod10_resolution'
                  AND idempotency_key = %s
                  AND tenant_id = %s
                """,
                (idempotency_key, tenant_id),
            ).fetchone()
        if row is None:
            return None
        payload = dict(row["result_payload"] or {})
        raw_outcome = payload.get("outcome")
        if not raw_outcome:
            return None
        outcome = ResolutionOutcome(str(raw_outcome))
        unit = (
            self._store.get_memory_unit(UUID(str(payload["memory_unit_id"])))
            if payload.get("memory_unit_id")
            else None
        )
        cand = (
            self.get_candidate(
                tenant_id=tenant_id,
                candidate_id=UUID(str(payload["candidate_id"])),
            )
            if payload.get("candidate_id")
            else None
        )
        sup_id = (
            UUID(str(payload["superseded_memory_unit_id"]))
            if payload.get("superseded_memory_unit_id")
            else None
        )
        return MemoryResolutionResult(
            outcome=outcome,
            memory_unit=unit,
            superseded_memory_unit_id=sup_id,
            candidate=cand,
            interaction_id=cand.interaction_id if cand is not None else None,
            reason=str(payload.get("reason") or "IDEMPOTENT_REPLAY"),
            idempotent_replay=True,
        )

    def _load_forget_init_idempotency(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> ForgetConfirmationInitResult | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT result_payload
                FROM orbi_memory.memory_sync_processed_events
                WHERE consumer_name = 'mod10_forget_init'
                  AND idempotency_key = %s
                  AND tenant_id = %s
                """,
                (idempotency_key, tenant_id),
            ).fetchone()
        if row is None:
            return None
        payload = dict(row["result_payload"] or {})
        cand_id = payload.get("candidate_id")
        if not cand_id:
            return None
        cand = self.get_candidate(tenant_id=tenant_id, candidate_id=UUID(str(cand_id)))
        if cand is None:
            return None
        summaries = tuple(cand.proposed_metadata.get("candidate_summaries") or ())
        return ForgetConfirmationInitResult(
            status=str(payload.get("status") or "CONFIRMATION_REQUIRED"),
            candidate=cand,
            interaction_id=cand.interaction_id,
            target_memory_unit_ids=cand.conflicting_memory_unit_ids,
            candidate_summaries=summaries,
            idempotent_replay=True,
            reason="IDEMPOTENT_REPLAY",
        )
