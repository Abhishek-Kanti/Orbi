"""MOD-10: Stage-4 Candidate Fusion (`CandidateFusionPort` and `ReciprocalRankFusion`)."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from orbi.modules.mod10_memory.errors import MemoryAuthorizationUnavailableError
from orbi.modules.mod10_memory.models import (
    BranchCandidate,
    BranchResult,
    DeletionState,
    FusedMemoryCandidate,
    MemoryUnit,
)


@runtime_checkable
class CandidateFusionPort(Protocol):
    """Provider-independent contract for fusing pre-authorized multi-branch retrieval candidates."""

    def fuse(
        self,
        branch_results: Sequence[BranchResult],
        *,
        top_k: int | None = None,
    ) -> tuple[FusedMemoryCandidate, ...]:
        """Fuse pre-authorized candidates across branches into a deterministically ordered sequence."""
        ...


class ReciprocalRankFusion:
    """Reciprocal Rank Fusion (RRF) with baseline ``k=60`` and strict ``memory_unit_id`` deduplication.

    Invariants (`DOC-HLD-001` §4 & ADR-008):
    - Computes ``sum(weight[branch] / (k + rank[branch]))`` across contributing branches.
    - Deduplicates strictly by ``memory_unit_id`` (NEVER by content or ``content_hash``), ensuring
      private and shared memories with identical content remain separate entities.
    - Refuses failed-closed branch results and never admits non-``ACTIVE`` (tombstoned) units.
    - Deterministic tie-breaking: ``(-fused_score, -branch_count, min_branch_rank, -updated_at, str(memory_unit_id))``.
    """

    def __init__(
        self,
        *,
        k: int = 60,
        branch_weights: Mapping[str, float] | None = None,
    ) -> None:
        if k < 1:
            raise ValueError("RRF k must be >= 1")
        validated_weights: dict[str, float] = {}
        if branch_weights is not None:
            for name, weight in branch_weights.items():
                clean_name = name.strip()
                if not clean_name:
                    raise ValueError("branch_weights keys must be non-empty")
                w = float(weight)
                if not math.isfinite(w) or w <= 0.0:
                    raise ValueError(
                        f"branch weight for {clean_name!r} must be a finite positive float"
                    )
                validated_weights[clean_name] = w
        self._k = int(k)
        self._branch_weights = validated_weights

    @property
    def k(self) -> int:
        return self._k

    @property
    def branch_weights(self) -> dict[str, float]:
        return dict(self._branch_weights)

    def weight_for(self, branch_name: str) -> float:
        return self._branch_weights.get(branch_name, 1.0)

    def fuse(
        self,
        branch_results: Sequence[BranchResult],
        *,
        top_k: int | None = None,
    ) -> tuple[FusedMemoryCandidate, ...]:
        """Fuse pre-authorized ``BranchResult``s strictly by ``memory_unit_id``."""
        if top_k is not None and top_k < 1:
            raise ValueError("top_k must be >= 1 when specified")

        for br in branch_results:
            if br.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot fuse failed-closed branch {br.branch_name!r}: {br.reason}"
                )

        # Accumulate strictly by memory_unit_id (never by content or content_hash).
        units_by_id: dict[UUID, MemoryUnit] = {}
        ranks_by_id: dict[UUID, dict[str, int]] = {}
        raw_scores_by_id: dict[UUID, dict[str, float]] = {}
        metadata_by_id: dict[UUID, dict[str, dict[str, Any]]] = {}

        for br in branch_results:
            branch_name = br.branch_name
            best_in_branch: dict[UUID, BranchCandidate] = {}
            for fallback_idx, cand in enumerate(br.candidates, start=1):
                if cand.unit.deletion_state != DeletionState.ACTIVE:
                    # Defense-in-depth: tombstoned units must never enter fusion.
                    continue
                if cand.memory_unit_id != cand.unit.memory_unit_id:
                    raise ValueError(
                        "BranchCandidate.memory_unit_id does not match candidate.unit.memory_unit_id"
                    )
                eff_rank = cand.rank if cand.rank >= 1 else fallback_idx
                existing = best_in_branch.get(cand.memory_unit_id)
                if existing is None or eff_rank < existing.rank:
                    best_in_branch[cand.memory_unit_id] = BranchCandidate(
                        memory_unit_id=cand.memory_unit_id,
                        branch_name=branch_name,
                        rank=eff_rank,
                        raw_score=float(cand.raw_score),
                        unit=cand.unit,
                        metadata=dict(cand.metadata),
                    )

            for mid, cand in best_in_branch.items():
                if mid not in units_by_id:
                    units_by_id[mid] = cand.unit
                    ranks_by_id[mid] = {}
                    raw_scores_by_id[mid] = {}
                    metadata_by_id[mid] = {}
                ranks_by_id[mid][branch_name] = cand.rank
                raw_scores_by_id[mid][branch_name] = cand.raw_score
                metadata_by_id[mid][branch_name] = dict(cand.metadata)

        if not units_by_id:
            return ()

        scored_entries: list[tuple[UUID, float, int, int, float, str]] = []
        for mid, unit in units_by_id.items():
            b_ranks = ranks_by_id[mid]
            rrf_score = sum(
                self.weight_for(b_name) / float(self._k + b_rank)
                for b_name, b_rank in b_ranks.items()
            )
            min_rank = min(b_ranks.values())
            updated_ts = unit.updated_at.timestamp()
            scored_entries.append(
                (mid, rrf_score, len(b_ranks), min_rank, updated_ts, str(mid))
            )

        # Deterministic total ordering:
        # 1. Higher RRF score
        # 2. More contributing branches
        # 3. Better (smaller) best single-branch rank
        # 4. More recent updated_at
        # 5. Canonical UUID string ascending
        scored_entries.sort(
            key=lambda item: (-item[1], -item[2], item[3], -item[4], item[5])
        )

        if top_k is not None:
            scored_entries = scored_entries[:top_k]

        fused: list[FusedMemoryCandidate] = []
        for idx, (mid, rrf_score, _, _, _, _) in enumerate(scored_entries, start=1):
            unit = units_by_id[mid]
            sorted_branches = tuple(sorted(ranks_by_id[mid].keys()))
            fused.append(
                FusedMemoryCandidate(
                    memory_unit_id=mid,
                    unit=unit,
                    fused_score=rrf_score,
                    fused_rank=idx,
                    contributing_branches=sorted_branches,
                    branch_ranks={b: ranks_by_id[mid][b] for b in sorted_branches},
                    branch_raw_scores={b: raw_scores_by_id[mid][b] for b in sorted_branches},
                    branch_metadata={b: dict(metadata_by_id[mid][b]) for b in sorted_branches},
                    source_provenance=unit.source_provenance,
                    corroborating_provenance=unit.corroborating_provenance,
                    trust_tier=unit.trust_tier,
                    visibility_scope=unit.visibility_scope,
                    valid_from=unit.valid_from,
                    valid_to=unit.valid_to,
                    recorded_from=unit.recorded_from,
                    recorded_to=unit.recorded_to,
                )
            )
        return tuple(fused)
