"""MOD-11 Milestone 8: Authenticated DreamingActivationService with atomic quota & idempotency."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod11_dreaming.config_store import (
    DreamingConfig,
    DreamingConfigPort,
    InMemoryDreamingConfigStore,
)
from orbi.modules.mod11_dreaming.contracts import CycleState, DreamingCycle
from orbi.modules.mod11_dreaming.cycle_store import InMemoryCycleStore
from orbi.modules.mod11_dreaming.orchestrator import (
    CycleExecutionReport,
    DreamingOrchestrator,
    DreamingOrchestratorConfig,
)
from orbi.modules.mod11_dreaming.postgres_cycle_store import _row_to_cycle
from orbi.modules.mod15_audit.service import AuditOutcome, AuditService

_ACTIVE_STATES: frozenset[str] = frozenset(
    {
        CycleState.INITIALIZING.value,
        CycleState.RUNNING.value,
        CycleState.INGESTING.value,
        CycleState.EPISODE_FORMATION.value,
        CycleState.PATTERN_DISCOVERY.value,
        CycleState.EVALUATION.value,
        CycleState.CANDIDATE_GENERATION.value,
        CycleState.PROPOSING.value,
    }
)


class DreamingActivationError(RuntimeError):
    """Base error for Dreaming activation failures."""


class DreamingDisabledError(DreamingActivationError):
    """Raised when Dreaming is disabled in user configuration."""


class IdempotencyConflictError(DreamingActivationError):
    """Raised when an idempotency key is reused with different execution parameters."""


class DailyQuotaExceededError(DreamingActivationError):
    """Raised when the user's daily cycle limit has been reached."""


class CycleInProgressError(DreamingActivationError):
    """Raised when another cycle for the same user is already actively executing."""


@dataclass(frozen=True)
class ActivationResult:
    """Result returned to manual or scheduled callers of ``DreamingActivationService``."""

    cycle: DreamingCycle
    execution_report: CycleExecutionReport | None = None
    idempotent_replay: bool = False
    in_progress_replay: bool = False
    triggered_by_principal: str = ""


def compute_request_fingerprint(
    *,
    auth_ctx: MemoryAuthContext,
    trigger: str,
    window_start: datetime,
    window_end: datetime,
    orchestrator_config: DreamingOrchestratorConfig,
) -> str:
    """Compute canonical SHA-256 fingerprint over all material cycle execution parameters."""
    payload = {
        "tenant_id": str(auth_ctx.tenant_id),
        "actor_user_id": str(auth_ctx.actor_user_id),
        "actor_principal": auth_ctx.actor_principal,
        "trigger": trigger,
        "window_start": window_start.astimezone(timezone.utc).isoformat(),
        "window_end": window_end.astimezone(timezone.utc).isoformat(),
        "include_sensitive": bool(orchestrator_config.include_sensitive),
        "experience_limit": int(orchestrator_config.experience_limit),
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class DreamingActivationService:
    """Authenticated, tenant-scoped activation boundary owning quota & PENDING cycle creation."""

    def __init__(
        self,
        *,
        orchestrator: DreamingOrchestrator,
        config_store: DreamingConfigPort,
        pools: DatabasePools | None = None,
        audit_service: AuditService | None = None,
    ) -> None:
        self._orchestrator = orchestrator
        self._config_store = config_store
        self._pools = pools
        self._audit = audit_service

    def trigger_cycle(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        idempotency_key: str,
        trigger: str = "manual",
        execution_principal: str | None = None,
        wait: bool = False,
        worker_id: str = "dream-activation",
        now_utc: datetime | None = None,
        review_service: Any | None = None,
    ) -> ActivationResult:
        """Validate config, atomically reserve quota + create PENDING cycle, and optionally run."""
        if window_end < window_start:
            raise ValueError("window_end must be >= window_start")
        if not idempotency_key or not idempotency_key.strip():
            raise ValueError("idempotency_key must not be empty")

        ts = now_utc or datetime.now(timezone.utc)
        cfg = self._config_store.get_config(auth_ctx=auth_ctx)
        if not cfg.enabled:
            raise DreamingDisabledError("Dreaming is disabled for this user")
        if trigger == "scheduled" and not cfg.auto_schedule_enabled:
            raise DreamingDisabledError("Automatic Dreaming scheduling is disabled for this user")

        scoped_key = f"{trigger}:{auth_ctx.actor_user_id}:{idempotency_key.strip()}"
        fingerprint = compute_request_fingerprint(
            auth_ctx=auth_ctx,
            trigger=trigger,
            window_start=window_start,
            window_end=window_end,
            orchestrator_config=self._orchestrator._config,
        )
        caller_principal = execution_principal or auth_ctx.actor_principal

        cycle, is_replay, in_progress = self._reserve_and_create_cycle(
            auth_ctx=auth_ctx,
            cfg=cfg,
            scoped_key=scoped_key,
            fingerprint=fingerprint,
            trigger=trigger,
            caller_principal=caller_principal,
            window_start=window_start,
            window_end=window_end,
            now_utc=ts,
        )

        if self._audit is not None and not is_replay:
            self._audit.record_event(
                correlation_id=auth_ctx.correlation_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="dreaming.cycle.triggered",
                actor=caller_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "cycle_id": str(cycle.cycle_id),
                    "actor_user_id": str(auth_ctx.actor_user_id),
                    "trigger": trigger,
                    "wait": wait,
                },
            )

        report: CycleExecutionReport | None = None
        if wait and not in_progress:
            report = self._orchestrator.run_cycle(
                auth_ctx=auth_ctx,
                window_start=window_start,
                window_end=window_end,
                worker_id=worker_id,
                trigger=trigger,
                idempotency_key=scoped_key,
                now_utc=ts,
            )
            cycle = report.cycle
            if review_service is not None and report.proposals:
                review_service.sync_cycle_proposals(
                    auth_ctx=auth_ctx,
                    cycle_id=cycle.cycle_id,
                    candidates=report.proposals,
                    now_utc=ts,
                )

        return ActivationResult(
            cycle=cycle,
            execution_report=report,
            idempotent_replay=is_replay,
            in_progress_replay=in_progress,
            triggered_by_principal=caller_principal,
        )

    def _reserve_and_create_cycle(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cfg: DreamingConfig,
        scoped_key: str,
        fingerprint: str,
        trigger: str,
        caller_principal: str,
        window_start: datetime,
        window_end: datetime,
        now_utc: datetime,
    ) -> tuple[DreamingCycle, bool, bool]:
        if self._pools is not None:
            return self._reserve_and_create_pg(
                auth_ctx=auth_ctx,
                cfg=cfg,
                scoped_key=scoped_key,
                fingerprint=fingerprint,
                trigger=trigger,
                caller_principal=caller_principal,
                window_start=window_start,
                window_end=window_end,
                now_utc=now_utc,
            )
        return self._reserve_and_create_inmemory(
            auth_ctx=auth_ctx,
            cfg=cfg,
            scoped_key=scoped_key,
            fingerprint=fingerprint,
            trigger=trigger,
            caller_principal=caller_principal,
            window_start=window_start,
            window_end=window_end,
            now_utc=now_utc,
        )

    def _reserve_and_create_inmemory(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cfg: DreamingConfig,
        scoped_key: str,
        fingerprint: str,
        trigger: str,
        caller_principal: str,
        window_start: datetime,
        window_end: datetime,
        now_utc: datetime,
    ) -> tuple[DreamingCycle, bool, bool]:
        assert isinstance(self._config_store, InMemoryDreamingConfigStore)
        store = self._orchestrator._store
        assert isinstance(store, InMemoryCycleStore)

        with self._config_store._lock, store._lock:
            existing = store.get_cycle_by_idempotency_key(
                tenant_id=auth_ctx.tenant_id,
                idempotency_key=scoped_key,
            )
            if existing is not None:
                fp_key = f"{auth_ctx.tenant_id}:{scoped_key}"
                saved_fp = getattr(store, "_fingerprints", {}).get(fp_key)
                if saved_fp is not None and saved_fp != fingerprint:
                    raise IdempotencyConflictError(
                        "Idempotency key already used with different execution parameters"
                    )
                in_prog = existing.state.value in _ACTIVE_STATES
                return existing, True, in_prog

            # Enforce single active cycle per user
            for raw in store._cycles.values():
                if (
                    str(raw["tenant_id"]) == str(auth_ctx.tenant_id)
                    and str(raw["actor_user_id"]) == str(auth_ctx.actor_user_id)
                    and raw["state"] in _ACTIVE_STATES
                ):
                    raise CycleInProgressError(
                        f"Cycle {raw['cycle_id']} is already in progress"
                    )

            # Atomic daily quota check & increment
            local_dt = cfg.local_date_for(now_utc)
            qkey = (auth_ctx.tenant_id, auth_ctx.actor_user_id, local_dt)
            used = self._config_store._quotas.get(qkey, 0)
            if used >= cfg.max_cycles_per_day:
                raise DailyQuotaExceededError(
                    f"Daily Dreaming quota ({cfg.max_cycles_per_day}) exceeded for {local_dt}"
                )

            cycle_id = uuid5(
                NAMESPACE_URL,
                f"orbi:dreaming:cycle:{auth_ctx.tenant_id}:{scoped_key}",
            )
            cycle = DreamingCycle(
                cycle_id=cycle_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                actor_principal=auth_ctx.actor_principal,
                state=CycleState.PENDING,
                trigger=trigger,
                window_start=window_start,
                window_end=window_end,
                idempotency_key=scoped_key,
                created_at=now_utc,
                updated_at=now_utc,
            )
            created = store.create_cycle(cycle)
            if not hasattr(store, "_fingerprints"):
                store._fingerprints = {}  # type: ignore[attr-defined]
            store._fingerprints[f"{auth_ctx.tenant_id}:{scoped_key}"] = fingerprint  # type: ignore[attr-defined]
            self._config_store._quotas[qkey] = used + 1
            return created, False, False

    def _reserve_and_create_pg(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cfg: DreamingConfig,
        scoped_key: str,
        fingerprint: str,
        trigger: str,
        caller_principal: str,
        window_start: datetime,
        window_end: datetime,
        now_utc: datetime,
    ) -> tuple[DreamingCycle, bool, bool]:
        assert self._pools is not None
        local_dt = cfg.local_date_for(now_utc)
        cycle_id = uuid5(
            NAMESPACE_URL,
            f"orbi:dreaming:cycle:{auth_ctx.tenant_id}:{scoped_key}",
        )

        with self._pools.memory_connection() as conn:
            # 1. Fast-path lookup (does not consume quota on replay)
            existing_row = conn.execute(
                """
                SELECT *, request_fingerprint FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND idempotency_key = %s
                FOR UPDATE
                """,
                (auth_ctx.tenant_id, scoped_key),
            ).fetchone()
            if existing_row is not None:
                saved_fp = existing_row.get("request_fingerprint")
                if saved_fp is not None and saved_fp != fingerprint:
                    raise IdempotencyConflictError(
                        "Idempotency key already used with different execution parameters"
                    )
                cyc = _row_to_cycle(existing_row)
                return cyc, True, (cyc.state.value in _ACTIVE_STATES)

            # 2. Check active cycle exclusivity
            active_row = conn.execute(
                """
                SELECT cycle_id FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND actor_user_id = %s AND state = ANY(%s)
                LIMIT 1
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id, list(_ACTIVE_STATES)),
            ).fetchone()
            if active_row is not None:
                raise CycleInProgressError(f"Cycle {active_row['cycle_id']} is already in progress")

            # 3. Atomic quota reservation in the same transaction
            qrow = conn.execute(
                """
                INSERT INTO orbi_memory.dreaming_daily_quotas (
                    tenant_id, actor_user_id, local_date, reserved_count, updated_at
                )
                VALUES (%s, %s, %s, 1, %s)
                ON CONFLICT (tenant_id, actor_user_id, local_date) DO UPDATE
                SET reserved_count = orbi_memory.dreaming_daily_quotas.reserved_count + 1,
                    updated_at = EXCLUDED.updated_at
                WHERE orbi_memory.dreaming_daily_quotas.reserved_count < %s
                RETURNING reserved_count
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id, local_dt, now_utc, cfg.max_cycles_per_day),
            ).fetchone()
            if qrow is None:
                raise DailyQuotaExceededError(
                    f"Daily Dreaming quota ({cfg.max_cycles_per_day}) exceeded for {local_dt}"
                )

            # 4. Insert PENDING cycle with ON CONFLICT ... DO NOTHING RETURNING
            ins_row = conn.execute(
                """
                INSERT INTO orbi_memory.dreaming_cycles (
                    cycle_id, tenant_id, actor_user_id, actor_principal, state, trigger,
                    window_start, window_end, idempotency_key,
                    request_fingerprint, triggered_by_principal,
                    created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, 'PENDING', %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                RETURNING *
                """,
                (
                    cycle_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    trigger,
                    window_start,
                    window_end,
                    scoped_key,
                    fingerprint,
                    caller_principal,
                    now_utc,
                    now_utc,
                ),
            ).fetchone()

            if ins_row is not None:
                return _row_to_cycle(ins_row), False, False

            # 5. Concurrent race lost: rollback losing tx (reverts quota increment!) & reload winner
            conn.rollback()

        with self._pools.memory_connection() as conn:
            winner = conn.execute(
                """
                SELECT *, request_fingerprint FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND idempotency_key = %s
                """,
                (auth_ctx.tenant_id, scoped_key),
            ).fetchone()
            if winner is None:
                raise DreamingActivationError("Concurrent cycle creation conflict; retry")
            saved_fp = winner.get("request_fingerprint")
            if saved_fp is not None and saved_fp != fingerprint:
                raise IdempotencyConflictError(
                    "Idempotency key already used with different execution parameters"
                )
            cyc = _row_to_cycle(winner)
            return cyc, True, (cyc.state.value in _ACTIVE_STATES)
