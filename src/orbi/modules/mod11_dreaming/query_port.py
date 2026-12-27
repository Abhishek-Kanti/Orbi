"""MOD-11 Milestone 8: Read-only DreamingQueryPort for operational status & cycle history."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod11_dreaming.config_store import DreamingConfigPort
from orbi.modules.mod11_dreaming.contracts import CycleState, DreamingCycle
from orbi.modules.mod11_dreaming.cycle_store import InMemoryCycleStore
from orbi.modules.mod11_dreaming.postgres_cycle_store import _row_to_cycle


@dataclass(frozen=True)
class DreamingStatusSummary:
    """Operational status snapshot derived from authoritative config & cycle records."""

    enabled: bool
    auto_schedule_enabled: bool
    frequency_minutes: int
    missed_window_policy: str
    max_cycles_per_day: int
    schedule_timezone: str
    next_scheduled_run_at: datetime | None
    last_scheduled_run_at: datetime | None
    active_cycle: DreamingCycle | None
    last_successful_cycle: DreamingCycle | None
    last_failed_cycle: DreamingCycle | None
    pending_proposal_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        def _cyc_view(c: DreamingCycle | None) -> dict[str, Any] | None:
            if c is None:
                return None
            dur = (
                (c.completed_at - c.created_at).total_seconds()
                if c.completed_at is not None
                else None
            )
            return {
                "cycle_id": str(c.cycle_id),
                "state": c.state.value,
                "trigger": c.trigger,
                "checkpoint_stage": c.checkpoint_stage,
                "experience_count": c.experience_count,
                "episode_count": c.episode_count,
                "pattern_count": c.pattern_count,
                "candidate_count": c.candidate_count,
                "duration_seconds": dur,
                "error_code": c.error_code,
                "error_message": c.error_message,
                "created_at": c.created_at.isoformat(),
                "completed_at": c.completed_at.isoformat() if c.completed_at else None,
            }

        return {
            "enabled": self.enabled,
            "auto_schedule_enabled": self.auto_schedule_enabled,
            "frequency_minutes": self.frequency_minutes,
            "missed_window_policy": self.missed_window_policy,
            "max_cycles_per_day": self.max_cycles_per_day,
            "schedule_timezone": self.schedule_timezone,
            "next_scheduled_run_at": (
                self.next_scheduled_run_at.isoformat() if self.next_scheduled_run_at else None
            ),
            "last_scheduled_run_at": (
                self.last_scheduled_run_at.isoformat() if self.last_scheduled_run_at else None
            ),
            "active_cycle": _cyc_view(self.active_cycle),
            "last_successful_cycle": _cyc_view(self.last_successful_cycle),
            "last_failed_cycle": _cyc_view(self.last_failed_cycle),
            "pending_proposal_count": self.pending_proposal_count,
        }


@runtime_checkable
class DreamingQueryPort(Protocol):
    """Dedicated read-only query port keeping CycleStorePort free of presentation concerns."""

    def get_status_summary(self, *, auth_ctx: MemoryAuthContext) -> DreamingStatusSummary:
        ...

    def list_cycles(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        ...


class InMemoryDreamingQueryAdapter:
    """In-memory DreamingQueryPort reading from InMemoryCycleStore & DreamingConfigPort."""

    def __init__(
        self,
        *,
        cycle_store: InMemoryCycleStore,
        config_store: DreamingConfigPort,
        review_store: Any | None = None,
    ) -> None:
        self._cycle_store = cycle_store
        self._config_store = config_store
        self._review_store = review_store

    def list_cycles(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        with self._cycle_store._lock:
            items = [
                DreamingCycle.from_dict(raw)
                for raw in self._cycle_store._cycles.values()
            ]
        scoped = [
            c
            for c in items
            if c.tenant_id == auth_ctx.tenant_id and c.actor_user_id == auth_ctx.actor_user_id
        ]
        scoped.sort(key=lambda c: c.created_at, reverse=True)
        return tuple(scoped[: max(1, min(100, limit))])

    def get_status_summary(self, *, auth_ctx: MemoryAuthContext) -> DreamingStatusSummary:
        cfg = self._config_store.get_config(auth_ctx=auth_ctx)
        cycles = self.list_cycles(auth_ctx=auth_ctx, limit=50)
        active = next(
            (c for c in cycles if c.state not in (CycleState.COMPLETED, CycleState.CANCELLED, CycleState.FAILED)),
            None,
        )
        last_ok = next((c for c in cycles if c.state == CycleState.COMPLETED), None)
        last_fail = next((c for c in cycles if c.state in (CycleState.FAILED, CycleState.RECOVERABLE) and c.error_code), None)
        pending_count = 0
        if self._review_store is not None:
            pending_count = len(self._review_store.list_pending_reviews(auth_ctx=auth_ctx))
        return DreamingStatusSummary(
            enabled=cfg.enabled,
            auto_schedule_enabled=cfg.auto_schedule_enabled,
            frequency_minutes=cfg.frequency_minutes,
            missed_window_policy=cfg.missed_window_policy,
            max_cycles_per_day=cfg.max_cycles_per_day,
            schedule_timezone=cfg.schedule_timezone,
            next_scheduled_run_at=cfg.next_scheduled_run_at,
            last_scheduled_run_at=cfg.last_scheduled_run_at,
            active_cycle=active,
            last_successful_cycle=last_ok,
            last_failed_cycle=last_fail,
            pending_proposal_count=pending_count,
        )


class PostgresDreamingQueryAdapter:
    """PostgreSQL DreamingQueryPort querying authoritative dreaming_* tables."""

    def __init__(
        self,
        *,
        pools: DatabasePools,
        config_store: DreamingConfigPort,
    ) -> None:
        self._pools = pools
        self._config_store = config_store

    def list_cycles(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        bounded = max(1, min(100, int(limit)))
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND actor_user_id = %s
                ORDER BY created_at DESC, cycle_id DESC
                LIMIT %s
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id, bounded),
            ).fetchall()
            return tuple(_row_to_cycle(r) for r in rows)

    def get_status_summary(self, *, auth_ctx: MemoryAuthContext) -> DreamingStatusSummary:
        cfg = self._config_store.get_config(auth_ctx=auth_ctx)
        cycles = self.list_cycles(auth_ctx=auth_ctx, limit=50)
        active = next(
            (c for c in cycles if c.state not in (CycleState.COMPLETED, CycleState.CANCELLED, CycleState.FAILED)),
            None,
        )
        last_ok = next((c for c in cycles if c.state == CycleState.COMPLETED), None)
        last_fail = next((c for c in cycles if c.state in (CycleState.FAILED, CycleState.RECOVERABLE) and c.error_code), None)
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM orbi_memory.dreaming_proposal_reviews
                WHERE tenant_id = %s AND actor_user_id = %s AND review_state = 'PENDING_REVIEW'
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id),
            ).fetchone()
            pending_count = int(row["cnt"]) if row is not None else 0
        return DreamingStatusSummary(
            enabled=cfg.enabled,
            auto_schedule_enabled=cfg.auto_schedule_enabled,
            frequency_minutes=cfg.frequency_minutes,
            missed_window_policy=cfg.missed_window_policy,
            max_cycles_per_day=cfg.max_cycles_per_day,
            schedule_timezone=cfg.schedule_timezone,
            next_scheduled_run_at=cfg.next_scheduled_run_at,
            last_scheduled_run_at=cfg.last_scheduled_run_at,
            active_cycle=active,
            last_successful_cycle=last_ok,
            last_failed_cycle=last_fail,
            pending_proposal_count=pending_count,
        )
