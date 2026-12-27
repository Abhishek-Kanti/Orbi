"""MOD-11 Milestone 6: Thread-safe, serialization-backed InMemoryCycleStore."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timedelta
import threading
from typing import Any
from uuid import UUID, uuid4

from orbi.modules.mod11_dreaming.contracts import (
    ConsolidationResult,
    CycleStageCheckpoint,
    CycleState,
    DreamingCycle,
    DreamingStage,
    MemoryCandidate,
    ProvenanceRecord,
)

_STAGE_ORDER: dict[DreamingStage, int] = {
    DreamingStage.EXPERIENCE_INGESTION: 0,
    DreamingStage.EPISODE_FORMATION: 1,
    DreamingStage.PATTERN_DISCOVERY: 2,
    DreamingStage.EVALUATION: 3,
    DreamingStage.CANDIDATE_GENERATION: 4,
    DreamingStage.CONSOLIDATION_RESULT: 5,
}

_ACTIVE_LEASE_STATES: frozenset[CycleState] = frozenset(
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


class StaleCycleVersionError(RuntimeError):
    """Raised when an optimistic-concurrency update targets an outdated cycle version."""


class CycleLeaseConflictError(RuntimeError):
    """Raised when a worker attempts to mutate a cycle whose lease is held by another worker."""


class InMemoryCycleStore:
    """Thread-safe, JSON-serialized CycleStorePort implementation for deterministic testing.

    NOTE: This is a development/testing store ONLY and is NOT production-durable across
    OS process restarts unless explicitly exported/rehydrated via ``export_state()`` /
    ``from_state()``. Production durability requires a PostgreSQL-backed ``CycleStorePort``
    with Alembic migrations (deferred to M7).
    """

    is_durable: bool = False

    def __init__(self, initial_state: dict[str, Any] | None = None) -> None:
        self._lock = threading.RLock()
        if initial_state is not None:
            self._cycles: dict[str, dict[str, Any]] = dict(initial_state.get("cycles", {}))
            self._idempotency: dict[str, str] = dict(initial_state.get("idempotency", {}))
            self._checkpoints: dict[str, dict[str, dict[str, Any]]] = {
                k: dict(v) for k, v in initial_state.get("checkpoints", {}).items()
            }
            self._candidates: dict[str, list[dict[str, Any]]] = {
                k: list(v) for k, v in initial_state.get("candidates", {}).items()
            }
            self._provenance: dict[str, dict[str, dict[str, Any]]] = {
                k: dict(v) for k, v in initial_state.get("provenance", {}).items()
            }
            self._consolidation: dict[str, list[dict[str, Any]]] = {
                k: list(v) for k, v in initial_state.get("consolidation", {}).items()
            }
        else:
            self._cycles = {}
            self._idempotency = {}
            self._checkpoints = {}
            self._candidates = {}
            self._provenance = {}
            self._consolidation = {}

    def export_state(self) -> dict[str, Any]:
        """Export serialized store state to simulate durable restart recovery."""
        with self._lock:
            return {
                "cycles": dict(self._cycles),
                "idempotency": dict(self._idempotency),
                "checkpoints": {k: dict(v) for k, v in self._checkpoints.items()},
                "candidates": {k: list(v) for k, v in self._candidates.items()},
                "provenance": {k: dict(v) for k, v in self._provenance.items()},
                "consolidation": {k: list(v) for k, v in self._consolidation.items()},
            }

    @classmethod
    def from_state(cls, state: dict[str, Any]) -> InMemoryCycleStore:
        """Rehydrate a fresh store instance from exported serialized state."""
        return cls(initial_state=state)

    def create_cycle(self, cycle: DreamingCycle) -> DreamingCycle:
        with self._lock:
            idem_key = f"{cycle.tenant_id}:{cycle.idempotency_key}"
            existing_id = self._idempotency.get(idem_key)
            if existing_id is not None and existing_id in self._cycles:
                return DreamingCycle.from_dict(self._cycles[existing_id])
            cid = str(cycle.cycle_id)
            self._cycles[cid] = cycle.to_dict()
            self._idempotency[idem_key] = cid
            return DreamingCycle.from_dict(self._cycles[cid])

    def get_cycle(self, *, tenant_id: UUID, cycle_id: UUID) -> DreamingCycle | None:
        with self._lock:
            raw = self._cycles.get(str(cycle_id))
            if raw is None:
                return None
            rec = DreamingCycle.from_dict(raw)
            return rec if rec.tenant_id == tenant_id else None

    def get_cycle_by_idempotency_key(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> DreamingCycle | None:
        with self._lock:
            cid = self._idempotency.get(f"{tenant_id}:{idempotency_key}")
            if cid is None:
                return None
            raw = self._cycles.get(cid)
            return DreamingCycle.from_dict(raw) if raw is not None else None

    def update_cycle(
        self,
        cycle: DreamingCycle,
        *,
        expected_version: int | None = None,
    ) -> DreamingCycle:
        with self._lock:
            cid = str(cycle.cycle_id)
            raw = self._cycles.get(cid)
            if raw is None:
                raise KeyError(f"Unknown dreaming cycle: {cycle.cycle_id}")
            current = DreamingCycle.from_dict(raw)
            if current.tenant_id != cycle.tenant_id:
                raise KeyError(f"Cycle {cycle.cycle_id} does not belong to tenant {cycle.tenant_id}")
            if expected_version is not None and current.version != expected_version:
                raise StaleCycleVersionError(
                    f"Stale cycle update for {cycle.cycle_id}: expected v{expected_version}, found v{current.version}"
                )
            updated = replace(cycle, version=current.version + 1)
            self._cycles[cid] = updated.to_dict()
            return DreamingCycle.from_dict(self._cycles[cid])

    def acquire_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        worker_id: str,
        lease_ttl_seconds: int,
        now_utc: datetime,
    ) -> DreamingCycle | None:
        with self._lock:
            cid = str(cycle_id)
            raw = self._cycles.get(cid)
            if raw is None:
                return None
            current = DreamingCycle.from_dict(raw)
            if current.tenant_id != tenant_id:
                return None
            if current.state in (CycleState.COMPLETED, CycleState.CANCELLED):
                return None
            if (
                current.lease_token is not None
                and current.lease_expires_at is not None
                and current.lease_expires_at > now_utc
                and current.locked_by != worker_id
            ):
                return None
            token = uuid4()
            leased = replace(
                current,
                locked_by=worker_id,
                lease_token=token,
                lease_expires_at=now_utc + timedelta(seconds=lease_ttl_seconds),
                version=current.version + 1,
                updated_at=now_utc,
            )
            self._cycles[cid] = leased.to_dict()
            return DreamingCycle.from_dict(self._cycles[cid])

    def release_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        lease_token: UUID,
    ) -> None:
        with self._lock:
            cid = str(cycle_id)
            raw = self._cycles.get(cid)
            if raw is None:
                return
            current = DreamingCycle.from_dict(raw)
            if current.tenant_id != tenant_id or current.lease_token != lease_token:
                return
            released = replace(
                current,
                locked_by=None,
                lease_token=None,
                lease_expires_at=None,
                version=current.version + 1,
            )
            self._cycles[cid] = released.to_dict()

    def reclaim_expired_leases(self, *, now_utc: datetime) -> tuple[UUID, ...]:
        with self._lock:
            reclaimed: list[UUID] = []
            for cid, raw in list(self._cycles.items()):
                current = DreamingCycle.from_dict(raw)
                if (
                    current.state in _ACTIVE_LEASE_STATES
                    and current.lease_expires_at is not None
                    and current.lease_expires_at <= now_utc
                ):
                    recovered = replace(
                        current.transition_to(
                            CycleState.RECOVERABLE,
                            now_utc=now_utc,
                            checkpoint_stage=current.checkpoint_stage,
                            error_code="LEASE_EXPIRED",
                            error_message="Worker lease expired before completion",
                        ),
                        locked_by=None,
                        lease_token=None,
                        lease_expires_at=None,
                        version=current.version + 1,
                    )
                    self._cycles[cid] = recovered.to_dict()
                    reclaimed.append(current.cycle_id)
            return tuple(reclaimed)

    def list_recoverable_cycles(
        self,
        *,
        tenant_id: UUID | None = None,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        with self._lock:
            items: list[DreamingCycle] = []
            for raw in self._cycles.values():
                c = DreamingCycle.from_dict(raw)
                if tenant_id is not None and c.tenant_id != tenant_id:
                    continue
                if c.state in (CycleState.PENDING, CycleState.RECOVERABLE, CycleState.PAUSED) or (
                    c.state == CycleState.FAILED and c.retryable_failure
                ):
                    items.append(c)
            items.sort(key=lambda c: (c.created_at, str(c.cycle_id)))
            return tuple(items[:limit])

    def _assert_lease_owner(self, *, tenant_id: UUID, cycle_id: UUID, lease_token: UUID | None) -> None:
        if lease_token is None:
            return
        raw = self._cycles.get(str(cycle_id))
        if raw is None:
            raise KeyError(f"Unknown dreaming cycle: {cycle_id}")
        current = DreamingCycle.from_dict(raw)
        if current.tenant_id != tenant_id:
            raise KeyError(f"Cycle {cycle_id} does not belong to tenant {tenant_id}")
        if current.lease_token != lease_token:
            raise CycleLeaseConflictError(
                f"Stale or lost lease token for cycle {cycle_id}"
            )

    def save_stage_checkpoint(
        self,
        checkpoint: CycleStageCheckpoint,
        *,
        lease_token: UUID | None = None,
    ) -> CycleStageCheckpoint:
        with self._lock:
            self._assert_lease_owner(
                tenant_id=checkpoint.tenant_id,
                cycle_id=checkpoint.cycle_id,
                lease_token=lease_token,
            )
            cid = str(checkpoint.cycle_id)
            stage_map = self._checkpoints.setdefault(cid, {})
            existing = stage_map.get(checkpoint.stage.value)
            if existing is not None:
                return CycleStageCheckpoint.from_dict(existing)
            stage_map[checkpoint.stage.value] = checkpoint.to_dict()
            return CycleStageCheckpoint.from_dict(stage_map[checkpoint.stage.value])

    def get_stage_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        stage: DreamingStage,
    ) -> CycleStageCheckpoint | None:
        with self._lock:
            raw = self._checkpoints.get(str(cycle_id), {}).get(stage.value)
            if raw is None:
                return None
            cp = CycleStageCheckpoint.from_dict(raw)
            return cp if cp.tenant_id == tenant_id else None

    def get_latest_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> CycleStageCheckpoint | None:
        with self._lock:
            stage_map = self._checkpoints.get(str(cycle_id), {})
            best: CycleStageCheckpoint | None = None
            best_rank = -1
            for raw in stage_map.values():
                cp = CycleStageCheckpoint.from_dict(raw)
                if cp.tenant_id != tenant_id:
                    continue
                rank = _STAGE_ORDER.get(cp.stage, -1)
                if rank > best_rank:
                    best_rank = rank
                    best = cp
            return best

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
        with self._lock:
            self._assert_lease_owner(
                tenant_id=tenant_id,
                cycle_id=cycle_id,
                lease_token=lease_token,
            )
            cid = str(cycle_id)
            # Stage all serialized payloads before mutating state so partial failures cannot
            # leave candidates without provenance.
            cand_payloads = [(str(c.candidate_id), c.to_dict()) for c in candidates]
            prov_payloads = [(rec.reference_key, rec.to_dict()) for rec in provenance_records]
            res_payloads = [(str(r.candidate_id), r.to_dict()) for r in consolidation_results]

            existing_cands = {
                c["candidate_id"]: c for c in self._candidates.get(cid, [])
            }
            for k, v in cand_payloads:
                existing_cands.setdefault(k, v)
            self._candidates[cid] = list(existing_cands.values())

            tenant_prov = self._provenance.setdefault(str(tenant_id), {})
            for k, v in prov_payloads:
                tenant_prov.setdefault(k, v)

            existing_res = {
                r["candidate_id"]: r for r in self._consolidation.get(cid, [])
            }
            for k, v in res_payloads:
                existing_res.setdefault(k, v)
            self._consolidation[cid] = list(existing_res.values())

    def get_candidates(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> Sequence[MemoryCandidate]:
        with self._lock:
            cycle = self.get_cycle(tenant_id=tenant_id, cycle_id=cycle_id)
            if cycle is None:
                return ()
            return tuple(
                MemoryCandidate.from_dict(raw)
                for raw in self._candidates.get(str(cycle_id), [])
            )

    def resolve_provenance(
        self,
        *,
        tenant_id: UUID,
        reference_key: str,
    ) -> ProvenanceRecord | None:
        with self._lock:
            raw = self._provenance.get(str(tenant_id), {}).get(reference_key)
            return ProvenanceRecord.from_dict(raw) if raw is not None else None
