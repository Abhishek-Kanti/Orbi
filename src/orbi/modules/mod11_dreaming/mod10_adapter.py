"""MOD-11 Milestone 7: Adapter bridging MemoryGatewayPort to authoritative MOD-10."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone

from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
)
from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemorySearchResult,
    ResolutionOutcome,
    TemporalQueryMode,
)
from orbi.modules.mod10_memory.resolution import MemoryResolutionEngine
from orbi.modules.mod10_memory.store import MemoryFoundationStore
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    ConsolidationResult,
    MemoryCandidate,
)


class Mod10MemoryGatewayAdapter:
    """Bridges ``MemoryGatewayPort`` to MOD-10 ``MemoryFoundationStore`` and ``MemoryResolutionEngine``.

    Never bypasses MOD-10 authorization, never modifies MOD-10 internals, and maps
    MOD-10's authoritative outcomes back into ``ConsolidationResult``.
    """

    def __init__(
        self,
        *,
        store: MemoryFoundationStore,
        resolution_engine: MemoryResolutionEngine,
        allow_proposal_submission: bool = False,
    ) -> None:
        self._store = store
        self._resolution_engine = resolution_engine
        self._allow_proposal_submission = allow_proposal_submission

    def search_existing_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids: Sequence[str] = (),
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        limit: int = 20,
    ) -> MemorySearchResult:
        """Query authorized existing memories via MOD-10's fail-closed OpenFGA gate."""
        return self._store.search_authorized_memories(
            auth_ctx=auth_ctx,
            query=query,
            subject_entity_ids=subject_entity_ids,
            temporal_mode=temporal_mode,
            limit=limit,
        )

    def propose_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        idempotency_key: str,
    ) -> ConsolidationResult:
        """Submit a CREATE/UPDATE/MERGE candidate to MOD-10 ``MemoryResolutionEngine``."""
        now_utc = datetime.now(timezone.utc)
        if candidate.operation == CandidateOperation.REJECT:
            return ConsolidationResult(
                candidate_id=candidate.candidate_id,
                cycle_id=candidate.provenance.cycle_id,
                operation=candidate.operation,
                status=ConsolidationOutcomeStatus.REJECTED_BY_DREAMING,
                processed_at=now_utc,
                reason=candidate.reason,
            )

        if not self._allow_proposal_submission:
            return ConsolidationResult(
                candidate_id=candidate.candidate_id,
                cycle_id=candidate.provenance.cycle_id,
                operation=candidate.operation,
                status=ConsolidationOutcomeStatus.PROPOSED_PENDING_MOD10,
                processed_at=now_utc,
                reason=candidate.reason,
            )

        mod10_input = candidate.to_mod10_candidate_input()
        try:
            res = self._resolution_engine.resolve_candidate(
                auth_ctx=auth_ctx,
                candidate=mod10_input,
                idempotency_key=idempotency_key,
            )
        except (MemoryAuthorizationError, MemoryAuthorizationUnavailableError) as exc:
            return ConsolidationResult(
                candidate_id=candidate.candidate_id,
                cycle_id=candidate.provenance.cycle_id,
                operation=candidate.operation,
                status=ConsolidationOutcomeStatus.FAILED,
                processed_at=now_utc,
                reason=f"MOD10_AUTHZ_FAILED:{type(exc).__name__}",
            )

        if res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION:
            status = ConsolidationOutcomeStatus.QUARANTINED_NEEDS_CLARIFICATION
        elif res.outcome == ResolutionOutcome.SUPPRESSED_TOMBSTONED:
            status = ConsolidationOutcomeStatus.SUPPRESSED_TOMBSTONED
        else:
            status = ConsolidationOutcomeStatus.APPLIED

        return ConsolidationResult(
            candidate_id=candidate.candidate_id,
            cycle_id=candidate.provenance.cycle_id,
            operation=candidate.operation,
            status=status,
            processed_at=now_utc,
            mod10_resolution_outcome=res.outcome,
            resulting_memory_unit_id=res.memory_unit.memory_unit_id if res.memory_unit else None,
            superseded_memory_unit_id=res.superseded_memory_unit_id,
            quarantined_candidate_id=res.candidate.candidate_id if res.candidate else None,
            reason=res.reason,
        )

    def retire_memory(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        idempotency_key: str,
    ) -> ConsolidationResult:
        """Dreaming never autonomously retires MOD-10 memories; retirement is owned by MOD-10."""
        now_utc = datetime.now(timezone.utc)
        return ConsolidationResult(
            candidate_id=candidate.candidate_id,
            cycle_id=candidate.provenance.cycle_id,
            operation=candidate.operation,
            status=ConsolidationOutcomeStatus.REJECTED_BY_DREAMING,
            processed_at=now_utc,
            reason="AUTONOMOUS_RETIREMENT_FORBIDDEN",
        )

    def submit_approved_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        idempotency_key: str,
    ) -> ConsolidationResult:
        """Narrowly scoped user-approved submission path into MOD-10 ``MemoryResolutionEngine``.

        Preserves ``allow_proposal_submission=False`` for all automated Dreaming paths and
        propagates typed MOD-10 errors so ``ProposalReviewService`` can distinguish retryable
        availability/timeout failures from permanent governance rejections.
        """
        now_utc = datetime.now(timezone.utc)
        if candidate.operation in (CandidateOperation.ARCHIVE, CandidateOperation.EXPIRE, CandidateOperation.REJECT):
            raise ValueError(
                f"CandidateOperation.{candidate.operation.value} cannot be submitted via MemoryResolutionEngine"
            )
        mod10_input = candidate.to_mod10_candidate_input()
        res = self._resolution_engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=mod10_input,
            idempotency_key=idempotency_key,
        )
        if res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION:
            status = ConsolidationOutcomeStatus.QUARANTINED_NEEDS_CLARIFICATION
        elif res.outcome == ResolutionOutcome.SUPPRESSED_TOMBSTONED:
            status = ConsolidationOutcomeStatus.SUPPRESSED_TOMBSTONED
        else:
            status = ConsolidationOutcomeStatus.APPLIED

        return ConsolidationResult(
            candidate_id=candidate.candidate_id,
            cycle_id=candidate.provenance.cycle_id,
            operation=candidate.operation,
            status=status,
            processed_at=now_utc,
            mod10_resolution_outcome=res.outcome,
            resulting_memory_unit_id=res.memory_unit.memory_unit_id if res.memory_unit else None,
            superseded_memory_unit_id=res.superseded_memory_unit_id,
            quarantined_candidate_id=res.candidate.candidate_id if res.candidate else None,
            reason=res.reason,
        )
