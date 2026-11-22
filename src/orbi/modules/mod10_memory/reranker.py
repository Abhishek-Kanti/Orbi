"""MOD-10: Stage-5 Reranker Contract (`RerankerPort`, `NoOpReranker`, and safe timeout/error fallback)."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import replace
from typing import Protocol, runtime_checkable
from uuid import UUID

from orbi.logging_config import log_event
from orbi.modules.mod10_memory.models import FusedMemoryCandidate

_LOGGER = logging.getLogger("orbi.mod10_memory")


@runtime_checkable
class RerankerPort(Protocol):
    """Replaceable Stage-5 reranking interface operating strictly on pre-authorized fused candidates."""

    @property
    def name(self) -> str:
        """Stable identifier for observability and telemetry."""
        ...

    def rerank(
        self,
        *,
        query: str,
        candidates: Sequence[FusedMemoryCandidate],
        limit: int | None = None,
    ) -> tuple[FusedMemoryCandidate, ...]:
        """Reorder and truncate pre-authorized ``candidates`` to at most ``limit`` items."""
        ...


class NoOpReranker:
    """M6.3 baseline pass-through reranker that preserves exact RRF ordering (`ADR-008`).

    Applies configurable final-context limits without making external model calls, while keeping
    the Stage-5 reranking boundary drop-in replaceable for future cross-encoder/API rerankers.
    """

    def __init__(
        self,
        *,
        default_limit: int = 8,
        max_limit: int | None = None,
    ) -> None:
        if default_limit < 1 or default_limit > 100:
            raise ValueError("default_limit must be between 1 and 100")
        if max_limit is not None and (max_limit < 1 or max_limit > 100):
            raise ValueError("max_limit must be between 1 and 100 when specified")
        self._default_limit = int(default_limit)
        self._max_limit = int(max_limit) if max_limit is not None else None

    @property
    def name(self) -> str:
        return "noop"

    @property
    def default_limit(self) -> int:
        return self._default_limit

    @property
    def max_limit(self) -> int | None:
        return self._max_limit

    def rerank(
        self,
        *,
        query: str,
        candidates: Sequence[FusedMemoryCandidate],
        limit: int | None = None,
    ) -> tuple[FusedMemoryCandidate, ...]:
        """Preserve exact RRF order and apply configured final-context limits."""
        del query
        resolved_limit = self._default_limit if limit is None else int(limit)
        if resolved_limit < 1:
            raise ValueError("limit must be >= 1")
        if self._max_limit is not None:
            resolved_limit = min(resolved_limit, self._max_limit)

        result: list[FusedMemoryCandidate] = []
        for cand in candidates[:resolved_limit]:
            result.append(
                replace(
                    cand,
                    reranker_name=self.name,
                    reranker_score=cand.fused_score,
                )
            )
        return tuple(result)


def safe_rerank(
    reranker: RerankerPort,
    *,
    query: str,
    candidates: Sequence[FusedMemoryCandidate],
    limit: int,
    timeout_seconds: float | None = 2.0,
    correlation_id: UUID | None = None,
) -> tuple[tuple[FusedMemoryCandidate, ...], bool]:
    """Invoke ``reranker`` with timeout/error/contract fallback to exact RRF ordering.

    Security & safety guarantees:
    - If the reranker times out, raises any exception, or attempts to inject an unknown
      ``memory_unit_id`` not present in the pre-authorized input ``candidates``, safely falls back
      to the pre-authorized RRF order truncated to ``limit``.
    - Never duplicates a ``memory_unit_id`` in the returned sequence.
    """
    if limit < 1:
        raise ValueError("limit must be >= 1")
    if timeout_seconds is not None and timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be > 0 when specified")
    if not candidates:
        return ((), False)

    allowed_by_id: dict[UUID, FusedMemoryCandidate] = {
        c.memory_unit_id: c for c in candidates
    }
    reranker_name = getattr(reranker, "name", type(reranker).__name__)

    def _fallback(reason: str) -> tuple[tuple[FusedMemoryCandidate, ...], bool]:
        log_event(
            _LOGGER,
            logging.WARNING,
            "memory.reranker.fallback",
            f"Reranker {reranker_name!r} fell back to RRF order ({reason})",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "reranker_name": reranker_name,
                "candidate_count": len(candidates),
                "limit": limit,
                "reason": reason,
            },
        )
        fallback_items = tuple(
            replace(
                c,
                reranker_name="noop_fallback",
                reranker_score=c.fused_score,
            )
            for c in candidates[:limit]
        )
        return (fallback_items, True)

    try:
        # Fast-path synchronous execution for deterministic in-process NoOpReranker.
        if isinstance(reranker, NoOpReranker) or timeout_seconds is None:
            raw_output = reranker.rerank(query=query, candidates=candidates, limit=limit)
        else:
            pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="orbi-rerank")
            future = pool.submit(reranker.rerank, query=query, candidates=candidates, limit=limit)
            try:
                raw_output = future.result(timeout=timeout_seconds)
            except FuturesTimeoutError:
                future.cancel()
                pool.shutdown(wait=False, cancel_futures=True)
                return _fallback("TIMEOUT")
            else:
                pool.shutdown(wait=False)
    except Exception as exc:
        return _fallback(f"ERROR:{type(exc).__name__}")

    # Validate output strictly against pre-authorized input candidates (zero unauthorized injection).
    validated: list[FusedMemoryCandidate] = []
    seen_ids: set[UUID] = set()
    for item in raw_output:
        if not isinstance(item, FusedMemoryCandidate):
            return _fallback("INVALID_RETURN_TYPE")
        if item.memory_unit_id not in allowed_by_id:
            return _fallback("UNAUTHORIZED_CANDIDATE_INJECTION")
        if item.memory_unit_id in seen_ids:
            continue
        seen_ids.add(item.memory_unit_id)
        base = allowed_by_id[item.memory_unit_id]
        # Preserve authoritative provenance/unit/scope from pre-authorized base candidate.
        validated.append(
            replace(
                base,
                reranker_name=item.reranker_name or reranker_name,
                reranker_score=(
                    item.reranker_score if item.reranker_score is not None else base.fused_score
                ),
            )
        )
        if len(validated) >= limit:
            break

    return (tuple(validated), False)
