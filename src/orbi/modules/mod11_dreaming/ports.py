"""MOD-11: Architectural ports (Protocols) isolating Dreaming from storage and MOD-10 internals."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable
from uuid import UUID

from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemorySearchResult,
    MemoryUnit,
    TemporalQueryMode,
)
from orbi.modules.mod11_dreaming.contracts import (
    ConsolidationResult,
    CycleStageCheckpoint,
    DreamingCycle,
    DreamingStage,
    Episode,
    Experience,
    MemoryCandidate,
    Pattern,
    ProvenanceRecord,
)


@runtime_checkable
class ExperienceSourcePort(Protocol):
    """Authorized read-only source of episodic experiences (conversations, tasks, verifications)."""

    def fetch_experiences(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        include_sensitive: bool = False,
        limit: int = 500,
    ) -> Sequence[Experience]:
        """Return bounded, tenant/principal-authorized experiences within ``[window_start, window_end]``."""
        ...


@runtime_checkable
class MemoryGatewayPort(Protocol):
    """Boundary between Dreaming proposals and authoritative MOD-10 memory lifecycle.

    Dreaming never mutates ``orbi_memory.memory_units`` directly; all proposals are
    translated and validated through MOD-10's ``MemoryResolutionEngine`` or
    ``MemoryFoundationStore.retire_memory_unit_belief``.
    """

    def search_existing_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids: Sequence[str] = (),
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        limit: int = 20,
    ) -> MemorySearchResult:
        """Query authorized existing long-term memories for comparison and contradiction detection."""
        ...

    def propose_candidate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        idempotency_key: str,
    ) -> ConsolidationResult:
        """Submit a CREATE/UPDATE/MERGE candidate proposal to MOD-10 for deterministic resolution."""
        ...

    def retire_memory(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        idempotency_key: str,
    ) -> ConsolidationResult:
        """Request curator-authorized retirement (ARCHIVE/EXPIRE) of a target memory unit via MOD-10."""
        ...


@runtime_checkable
class CycleStorePort(Protocol):
    """Persistence port for Dreaming cycle state, checkpoints, leases, and provenance."""

    def create_cycle(self, cycle: DreamingCycle) -> DreamingCycle:
        """Persist a newly initialized ``DreamingCycle`` (idempotent on tenant + idempotency_key)."""
        ...

    def get_cycle(self, *, tenant_id: UUID, cycle_id: UUID) -> DreamingCycle | None:
        """Fetch a ``DreamingCycle`` scoped to ``tenant_id``."""
        ...

    def get_cycle_by_idempotency_key(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> DreamingCycle | None:
        """Look up an existing cycle by ``(tenant_id, idempotency_key)`` for idempotent replay."""
        ...

    def update_cycle(
        self,
        cycle: DreamingCycle,
        *,
        expected_version: int | None = None,
    ) -> DreamingCycle:
        """Persist updated cycle state with optimistic concurrency check."""
        ...

    def acquire_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        worker_id: str,
        lease_ttl_seconds: int,
        now_utc: datetime,
    ) -> DreamingCycle | None:
        """Acquire or renew an exclusive worker lease on ``cycle_id``, returning None if held."""
        ...

    def release_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        lease_token: UUID,
    ) -> None:
        """Release an active worker lease matching ``lease_token``."""
        ...

    def reclaim_expired_leases(self, *, now_utc: datetime) -> tuple[UUID, ...]:
        """Transition in-progress cycles with expired leases to ``RECOVERABLE``."""
        ...

    def list_recoverable_cycles(
        self,
        *,
        tenant_id: UUID | None = None,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        """List cycles in ``RECOVERABLE`` or interrupted states eligible for recovery."""
        ...

    def save_stage_checkpoint(
        self,
        checkpoint: CycleStageCheckpoint,
        *,
        lease_token: UUID | None = None,
    ) -> CycleStageCheckpoint:
        """Idempotently persist a stage output checkpoint before advancing."""
        ...

    def get_stage_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        stage: DreamingStage,
    ) -> CycleStageCheckpoint | None:
        """Retrieve a persisted checkpoint for ``(cycle_id, stage)``."""
        ...

    def get_latest_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> CycleStageCheckpoint | None:
        """Retrieve the most recent stage checkpoint for ``cycle_id``."""
        ...

    def save_candidates_and_provenance(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        candidates: Sequence[MemoryCandidate],
        provenance_records: Sequence[ProvenanceRecord],
        consolidation_results: Sequence[ConsolidationResult],
        lease_token: UUID | None = None,
    ) -> None:
        """Idempotently persist generated candidates, provenance records, and consolidation results."""
        ...

    def get_candidates(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> Sequence[MemoryCandidate]:
        """Retrieve persisted ``MemoryCandidate`` proposals for ``cycle_id``."""
        ...

    def resolve_provenance(
        self,
        *,
        tenant_id: UUID,
        reference_key: str,
    ) -> ProvenanceRecord | None:
        """Resolve a compact MOD-10 reference (``dreaming:cycle:...:cand:...``) to full provenance."""
        ...


@runtime_checkable
class PatternExtractorPort(Protocol):
    """Pluggable pattern discovery port (deterministic rules or MOD-04 ModelAdapterPort)."""

    def discover_patterns(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        episodes: Sequence[Episode],
        existing_memories: Sequence[MemoryUnit],
    ) -> Sequence[Pattern]:
        """Analyze episodes against existing memories and return discovered ``Pattern`` records."""
        ...
