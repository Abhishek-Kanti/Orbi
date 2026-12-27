"""MOD-11 Milestone 8: Distributed, lease-fenced DreamingScheduler."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod11_dreaming.activation import (
    CycleInProgressError,
    DailyQuotaExceededError,
    DreamingActivationService,
    DreamingDisabledError,
)
from orbi.modules.mod11_dreaming.config_store import (
    DreamingConfig,
    DreamingConfigPort,
    InMemoryDreamingConfigStore,
    _row_to_config,
)


@dataclass(frozen=True)
class SchedulerTickResult:
    """Observability summary of a single scheduler tick."""

    claimed_count: int
    activated_count: int
    skipped_quota_count: int
    skipped_busy_count: int
    failed_count: int


def _compute_window_and_next(
    cfg: DreamingConfig,
    *,
    now_utc: datetime,
) -> tuple[datetime, datetime, datetime]:
    """Compute ``(window_start, window_end, next_scheduled_run_at)`` for missed-window policy."""
    freq = timedelta(minutes=cfg.frequency_minutes)
    if cfg.claimed_window_end is not None:
        window_end = cfg.claimed_window_end
        window_start = window_end - freq
        next_run = window_end + freq
        while next_run <= now_utc:
            next_run += freq
        return window_start, window_end, next_run

    due_at = cfg.next_scheduled_run_at or now_utc
    if cfg.missed_window_policy == "skip":
        # Advance to the latest aligned slot <= now_utc, skip missed slots, schedule next > now_utc
        slot = due_at
        while slot + freq <= now_utc:
            slot += freq
        window_end = slot
        window_start = window_end - freq
        next_run = slot + freq
        return window_start, window_end, next_run

    # "run_once": run the most recent missed window once, discard intermediate missed windows
    slot = due_at
    while slot + freq <= now_utc:
        slot += freq
    window_end = slot
    window_start = window_end - freq
    next_run = slot + freq
    return window_start, window_end, next_run


class DreamingScheduler:
    """Multi-instance-safe scheduler claiming configs via PostgreSQL row locks & fenced tokens."""

    def __init__(
        self,
        *,
        activation_service: DreamingActivationService,
        config_store: DreamingConfigPort,
        pools: DatabasePools | None = None,
        lease_ttl_seconds: int = 120,
        execution_principal: str = "system:dreaming_scheduler",
    ) -> None:
        self._activation = activation_service
        self._config_store = config_store
        self._pools = pools
        self._lease_ttl_seconds = lease_ttl_seconds
        self._execution_principal = execution_principal

    def run_pending_schedules(
        self,
        *,
        worker_id: str,
        limit: int = 10,
        now_utc: datetime | None = None,
    ) -> SchedulerTickResult:
        """Claim due configs in short txs, activate outside tx, and advance schedule with fencing."""
        ts = now_utc or datetime.now(timezone.utc)
        claimed_rows = self._claim_due_configs(worker_id=worker_id, limit=limit, now_utc=ts)
        activated = 0
        skipped_quota = 0
        skipped_busy = 0
        failed = 0

        for cfg, lease_token, window_start, window_end, next_run in claimed_rows:
            # If policy is 'skip' and the scheduled slot was already missed (>60s late),
            # advance next_scheduled_run_at without executing the missed window.
            if (
                cfg.missed_window_policy == "skip"
                and cfg.next_scheduled_run_at is not None
                and (ts - cfg.next_scheduled_run_at) > timedelta(seconds=60)
            ):
                self._release_and_advance(
                    tenant_id=cfg.tenant_id,
                    actor_user_id=cfg.actor_user_id,
                    lease_token=lease_token,
                    last_run_at=cfg.last_scheduled_run_at,
                    next_run_at=next_run,
                    now_utc=ts,
                )
                continue

            auth_ctx = MemoryAuthContext(
                tenant_id=cfg.tenant_id,
                actor_user_id=cfg.actor_user_id,
                actor_principal=f"user:{cfg.actor_user_id}",
            )
            try:
                self._activation.trigger_cycle(
                    auth_ctx=auth_ctx,
                    window_start=window_start,
                    window_end=window_end,
                    idempotency_key=window_end.astimezone(timezone.utc).isoformat(),
                    trigger="scheduled",
                    execution_principal=self._execution_principal,
                    wait=False,
                    worker_id=worker_id,
                    now_utc=ts,
                )
                activated += 1
                self._release_and_advance(
                    tenant_id=cfg.tenant_id,
                    actor_user_id=cfg.actor_user_id,
                    lease_token=lease_token,
                    last_run_at=ts,
                    next_run_at=next_run,
                    now_utc=ts,
                )
            except DailyQuotaExceededError:
                skipped_quota += 1
                self._release_and_advance(
                    tenant_id=cfg.tenant_id,
                    actor_user_id=cfg.actor_user_id,
                    lease_token=lease_token,
                    last_run_at=cfg.last_scheduled_run_at,
                    next_run_at=next_run,
                    now_utc=ts,
                )
            except (CycleInProgressError, DreamingDisabledError):
                skipped_busy += 1
                self._release_and_advance(
                    tenant_id=cfg.tenant_id,
                    actor_user_id=cfg.actor_user_id,
                    lease_token=lease_token,
                    last_run_at=cfg.last_scheduled_run_at,
                    next_run_at=next_run,
                    now_utc=ts,
                )
            except Exception:
                failed += 1
                self._release_lease_only(
                    tenant_id=cfg.tenant_id,
                    actor_user_id=cfg.actor_user_id,
                    lease_token=lease_token,
                    now_utc=ts,
                )

        return SchedulerTickResult(
            claimed_count=len(claimed_rows),
            activated_count=activated,
            skipped_quota_count=skipped_quota,
            skipped_busy_count=skipped_busy,
            failed_count=failed,
        )

    def _claim_due_configs(
        self,
        *,
        worker_id: str,
        limit: int,
        now_utc: datetime,
    ) -> list[tuple[DreamingConfig, UUID, datetime, datetime, datetime]]:
        expires_at = now_utc + timedelta(seconds=self._lease_ttl_seconds)
        results: list[tuple[DreamingConfig, UUID, datetime, datetime, datetime]] = []

        if self._pools is None:
            assert isinstance(self._config_store, InMemoryDreamingConfigStore)
            with self._config_store._lock:
                for cfg in self._config_store._list_all():
                    if len(results) >= limit:
                        break
                    if not (cfg.enabled and cfg.auto_schedule_enabled):
                        continue
                    if cfg.next_scheduled_run_at is not None and cfg.next_scheduled_run_at > now_utc:
                        continue
                    if cfg.scheduler_lease_expires_at is not None and cfg.scheduler_lease_expires_at > now_utc:
                        continue
                    win_start, win_end, next_run = _compute_window_and_next(cfg, now_utc=now_utc)
                    token = uuid4()
                    claimed = replace(
                        cfg,
                        claimed_window_end=win_end,
                        scheduler_locked_by=worker_id,
                        scheduler_lease_token=token,
                        scheduler_lease_expires_at=expires_at,
                        updated_at=now_utc,
                    )
                    self._config_store._put_raw(claimed)
                    results.append((claimed, token, win_start, win_end, next_run))
            return results

        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_configs
                WHERE enabled = TRUE
                  AND auto_schedule_enabled = TRUE
                  AND (next_scheduled_run_at IS NULL OR next_scheduled_run_at <= %s)
                  AND (scheduler_lease_expires_at IS NULL OR scheduler_lease_expires_at <= %s)
                ORDER BY COALESCE(next_scheduled_run_at, updated_at) ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (now_utc, now_utc, limit),
            ).fetchall()
            for row in rows:
                cfg = _row_to_config(row)
                win_start, win_end, next_run = _compute_window_and_next(cfg, now_utc=now_utc)
                token = uuid4()
                upd = conn.execute(
                    """
                    UPDATE orbi_memory.dreaming_configs
                    SET claimed_window_end = %s,
                        scheduler_locked_by = %s,
                        scheduler_lease_token = %s,
                        scheduler_lease_expires_at = %s,
                        updated_at = %s
                    WHERE tenant_id = %s AND actor_user_id = %s
                    RETURNING *
                    """,
                    (win_end, worker_id, token, expires_at, now_utc, cfg.tenant_id, cfg.actor_user_id),
                ).fetchone()
                assert upd is not None
                results.append((_row_to_config(upd), token, win_start, win_end, next_run))
        return results

    def _release_and_advance(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        lease_token: UUID,
        last_run_at: datetime | None,
        next_run_at: datetime,
        now_utc: datetime,
    ) -> bool:
        if self._pools is None:
            assert isinstance(self._config_store, InMemoryDreamingConfigStore)
            with self._config_store._lock:
                cfg = self._config_store._configs.get((tenant_id, actor_user_id))
                if cfg is None or cfg.scheduler_lease_token != lease_token:
                    return False
                self._config_store._put_raw(
                    replace(
                        cfg,
                        last_scheduled_run_at=last_run_at,
                        next_scheduled_run_at=next_run_at,
                        claimed_window_end=None,
                        scheduler_locked_by=None,
                        scheduler_lease_token=None,
                        scheduler_lease_expires_at=None,
                        updated_at=now_utc,
                    )
                )
                return True

        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                UPDATE orbi_memory.dreaming_configs
                SET last_scheduled_run_at = %s,
                    next_scheduled_run_at = %s,
                    claimed_window_end = NULL,
                    scheduler_locked_by = NULL,
                    scheduler_lease_token = NULL,
                    scheduler_lease_expires_at = NULL,
                    updated_at = %s
                WHERE tenant_id = %s
                  AND actor_user_id = %s
                  AND scheduler_lease_token = %s
                RETURNING tenant_id
                """,
                (last_run_at, next_run_at, now_utc, tenant_id, actor_user_id, lease_token),
            ).fetchone()
            return row is not None

    def _release_lease_only(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        lease_token: UUID,
        now_utc: datetime,
    ) -> None:
        if self._pools is None:
            assert isinstance(self._config_store, InMemoryDreamingConfigStore)
            with self._config_store._lock:
                cfg = self._config_store._configs.get((tenant_id, actor_user_id))
                if cfg is not None and cfg.scheduler_lease_token == lease_token:
                    self._config_store._put_raw(
                        replace(
                            cfg,
                            scheduler_locked_by=None,
                            scheduler_lease_token=None,
                            scheduler_lease_expires_at=None,
                            updated_at=now_utc,
                        )
                    )
            return

        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.dreaming_configs
                SET scheduler_locked_by = NULL,
                    scheduler_lease_token = NULL,
                    scheduler_lease_expires_at = NULL,
                    updated_at = %s
                WHERE tenant_id = %s
                  AND actor_user_id = %s
                  AND scheduler_lease_token = %s
                """,
                (now_utc, tenant_id, actor_user_id, lease_token),
            )
