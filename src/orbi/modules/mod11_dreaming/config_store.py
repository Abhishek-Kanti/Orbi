"""MOD-11 Milestone 8: Persistent, tenant-isolated Dreaming configuration & daily quota stores."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
import threading
from typing import Any, Protocol, runtime_checkable
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod15_audit.service import AuditOutcome, AuditService

_VALID_MISSED_POLICIES: frozenset[str] = frozenset({"run_once", "skip"})


def _validate_tz(tz_name: str) -> str:
    cleaned = tz_name.strip()
    if not cleaned:
        raise ValueError("schedule_timezone must not be empty")
    try:
        ZoneInfo(cleaned)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Invalid schedule_timezone: {tz_name!r}") from exc
    return cleaned


@dataclass(frozen=True)
class DreamingConfig:
    """Persistent, user-within-tenant Dreaming operational configuration."""

    tenant_id: UUID
    actor_user_id: UUID
    enabled: bool = False
    auto_schedule_enabled: bool = False
    frequency_minutes: int = 1440
    missed_window_policy: str = "run_once"
    max_cycles_per_day: int = 4
    schedule_timezone: str = "UTC"
    last_scheduled_run_at: datetime | None = None
    next_scheduled_run_at: datetime | None = None
    claimed_window_end: datetime | None = None
    scheduler_locked_by: str | None = None
    scheduler_lease_token: UUID | None = None
    scheduler_lease_expires_at: datetime | None = None
    updated_by_principal: str = "system:default"
    updated_at: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def __post_init__(self) -> None:
        if not (15 <= self.frequency_minutes <= 10080):
            raise ValueError("frequency_minutes must be between 15 and 10080")
        if self.missed_window_policy not in _VALID_MISSED_POLICIES:
            raise ValueError(
                f"missed_window_policy must be one of {sorted(_VALID_MISSED_POLICIES)}"
            )
        if not (1 <= self.max_cycles_per_day <= 48):
            raise ValueError("max_cycles_per_day must be between 1 and 48")
        _validate_tz(self.schedule_timezone)

    def local_date_for(self, ts: datetime) -> date:
        """Compute local calendar date in ``schedule_timezone`` for daily quota accounting."""
        tz = ZoneInfo(self.schedule_timezone)
        return ts.astimezone(tz).date()

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "enabled": self.enabled,
            "auto_schedule_enabled": self.auto_schedule_enabled,
            "frequency_minutes": self.frequency_minutes,
            "missed_window_policy": self.missed_window_policy,
            "max_cycles_per_day": self.max_cycles_per_day,
            "schedule_timezone": self.schedule_timezone,
            "last_scheduled_run_at": (
                self.last_scheduled_run_at.isoformat() if self.last_scheduled_run_at else None
            ),
            "next_scheduled_run_at": (
                self.next_scheduled_run_at.isoformat() if self.next_scheduled_run_at else None
            ),
            "updated_by_principal": self.updated_by_principal,
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass(frozen=True)
class DreamingConfigUpdate:
    """Validated partial/full configuration update payload."""

    enabled: bool | None = None
    auto_schedule_enabled: bool | None = None
    frequency_minutes: int | None = None
    missed_window_policy: str | None = None
    max_cycles_per_day: int | None = None
    schedule_timezone: str | None = None


@runtime_checkable
class DreamingConfigPort(Protocol):
    """Port for reading and updating persistent Dreaming configuration."""

    def get_config(self, *, auth_ctx: MemoryAuthContext) -> DreamingConfig:
        """Return persisted config or safe disabled defaults for ``auth_ctx``."""
        ...

    def upsert_config(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        update: DreamingConfigUpdate,
        now_utc: datetime | None = None,
    ) -> DreamingConfig:
        """Validate, persist, and audit-log a Dreaming configuration update."""
        ...

    def get_daily_quota_count(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        local_date: date,
    ) -> int:
        """Return number of cycles reserved on ``local_date``."""
        ...


def _emit_config_audit(
    audit_service: AuditService | None,
    *,
    auth_ctx: MemoryAuthContext,
    before: DreamingConfig,
    after: DreamingConfig,
) -> None:
    if audit_service is None:
        return
    audit_service.record_event(
        correlation_id=auth_ctx.correlation_id,
        tenant_id=auth_ctx.tenant_id,
        event_type="dreaming.config.updated",
        actor=auth_ctx.actor_principal,
        outcome=AuditOutcome.SUCCESS,
        details={
            "actor_user_id": str(auth_ctx.actor_user_id),
            "enabled_before": before.enabled,
            "enabled_after": after.enabled,
            "auto_schedule_before": before.auto_schedule_enabled,
            "auto_schedule_after": after.auto_schedule_enabled,
            "frequency_minutes": after.frequency_minutes,
            "missed_window_policy": after.missed_window_policy,
            "max_cycles_per_day": after.max_cycles_per_day,
            "schedule_timezone": after.schedule_timezone,
        },
    )


class InMemoryDreamingConfigStore:
    """Thread-safe in-memory DreamingConfigPort for unit tests."""

    def __init__(self, *, audit_service: AuditService | None = None) -> None:
        self._lock = threading.RLock()
        self._configs: dict[tuple[UUID, UUID], DreamingConfig] = {}
        self._quotas: dict[tuple[UUID, UUID, date], int] = {}
        self._audit = audit_service

    def get_config(self, *, auth_ctx: MemoryAuthContext) -> DreamingConfig:
        with self._lock:
            existing = self._configs.get((auth_ctx.tenant_id, auth_ctx.actor_user_id))
            if existing is not None:
                return existing
            return DreamingConfig(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                updated_by_principal=auth_ctx.actor_principal,
            )

    def upsert_config(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        update: DreamingConfigUpdate,
        now_utc: datetime | None = None,
    ) -> DreamingConfig:
        ts = now_utc or datetime.now(timezone.utc)
        with self._lock:
            before = self.get_config(auth_ctx=auth_ctx)
            after = DreamingConfig(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                enabled=before.enabled if update.enabled is None else bool(update.enabled),
                auto_schedule_enabled=(
                    before.auto_schedule_enabled
                    if update.auto_schedule_enabled is None
                    else bool(update.auto_schedule_enabled)
                ),
                frequency_minutes=(
                    before.frequency_minutes
                    if update.frequency_minutes is None
                    else int(update.frequency_minutes)
                ),
                missed_window_policy=(
                    before.missed_window_policy
                    if update.missed_window_policy is None
                    else str(update.missed_window_policy)
                ),
                max_cycles_per_day=(
                    before.max_cycles_per_day
                    if update.max_cycles_per_day is None
                    else int(update.max_cycles_per_day)
                ),
                schedule_timezone=(
                    before.schedule_timezone
                    if update.schedule_timezone is None
                    else str(update.schedule_timezone)
                ),
                last_scheduled_run_at=before.last_scheduled_run_at,
                next_scheduled_run_at=before.next_scheduled_run_at,
                claimed_window_end=before.claimed_window_end,
                scheduler_locked_by=before.scheduler_locked_by,
                scheduler_lease_token=before.scheduler_lease_token,
                scheduler_lease_expires_at=before.scheduler_lease_expires_at,
                updated_by_principal=auth_ctx.actor_principal,
                updated_at=ts,
            )
            self._configs[(auth_ctx.tenant_id, auth_ctx.actor_user_id)] = after
            _emit_config_audit(self._audit, auth_ctx=auth_ctx, before=before, after=after)
            return after

    def get_daily_quota_count(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        local_date: date,
    ) -> int:
        with self._lock:
            return self._quotas.get((tenant_id, actor_user_id, local_date), 0)

    def _put_raw(self, cfg: DreamingConfig) -> None:
        with self._lock:
            self._configs[(cfg.tenant_id, cfg.actor_user_id)] = cfg

    def _list_all(self) -> list[DreamingConfig]:
        with self._lock:
            return list(self._configs.values())


def _row_to_config(row: Mapping[str, Any]) -> DreamingConfig:
    return DreamingConfig(
        tenant_id=row["tenant_id"],
        actor_user_id=row["actor_user_id"],
        enabled=bool(row["enabled"]),
        auto_schedule_enabled=bool(row["auto_schedule_enabled"]),
        frequency_minutes=int(row["frequency_minutes"]),
        missed_window_policy=str(row["missed_window_policy"]),
        max_cycles_per_day=int(row["max_cycles_per_day"]),
        schedule_timezone=str(row["schedule_timezone"]),
        last_scheduled_run_at=row["last_scheduled_run_at"],
        next_scheduled_run_at=row["next_scheduled_run_at"],
        claimed_window_end=row["claimed_window_end"],
        scheduler_locked_by=row["scheduler_locked_by"],
        scheduler_lease_token=row["scheduler_lease_token"],
        scheduler_lease_expires_at=row["scheduler_lease_expires_at"],
        updated_by_principal=str(row["updated_by_principal"]),
        updated_at=row["updated_at"],
    )


class PostgresDreamingConfigStore:
    """Production PostgreSQL-backed DreamingConfigPort."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        audit_service: AuditService | None = None,
    ) -> None:
        self._pools = pools
        self._audit = audit_service

    def get_config(self, *, auth_ctx: MemoryAuthContext) -> DreamingConfig:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_configs
                WHERE tenant_id = %s AND actor_user_id = %s
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id),
            ).fetchone()
            if row is not None:
                return _row_to_config(row)
        return DreamingConfig(
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            updated_by_principal=auth_ctx.actor_principal,
        )

    def upsert_config(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        update: DreamingConfigUpdate,
        now_utc: datetime | None = None,
    ) -> DreamingConfig:
        ts = now_utc or datetime.now(timezone.utc)
        before = self.get_config(auth_ctx=auth_ctx)
        after = DreamingConfig(
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            enabled=before.enabled if update.enabled is None else bool(update.enabled),
            auto_schedule_enabled=(
                before.auto_schedule_enabled
                if update.auto_schedule_enabled is None
                else bool(update.auto_schedule_enabled)
            ),
            frequency_minutes=(
                before.frequency_minutes
                if update.frequency_minutes is None
                else int(update.frequency_minutes)
            ),
            missed_window_policy=(
                before.missed_window_policy
                if update.missed_window_policy is None
                else str(update.missed_window_policy)
            ),
            max_cycles_per_day=(
                before.max_cycles_per_day
                if update.max_cycles_per_day is None
                else int(update.max_cycles_per_day)
            ),
            schedule_timezone=(
                before.schedule_timezone
                if update.schedule_timezone is None
                else str(update.schedule_timezone)
            ),
            last_scheduled_run_at=before.last_scheduled_run_at,
            next_scheduled_run_at=before.next_scheduled_run_at,
            claimed_window_end=before.claimed_window_end,
            scheduler_locked_by=before.scheduler_locked_by,
            scheduler_lease_token=before.scheduler_lease_token,
            scheduler_lease_expires_at=before.scheduler_lease_expires_at,
            updated_by_principal=auth_ctx.actor_principal,
            updated_at=ts,
        )
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                INSERT INTO orbi_memory.dreaming_configs (
                    tenant_id, actor_user_id, enabled, auto_schedule_enabled,
                    frequency_minutes, missed_window_policy, max_cycles_per_day,
                    schedule_timezone, updated_by_principal, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, actor_user_id) DO UPDATE
                SET enabled = EXCLUDED.enabled,
                    auto_schedule_enabled = EXCLUDED.auto_schedule_enabled,
                    frequency_minutes = EXCLUDED.frequency_minutes,
                    missed_window_policy = EXCLUDED.missed_window_policy,
                    max_cycles_per_day = EXCLUDED.max_cycles_per_day,
                    schedule_timezone = EXCLUDED.schedule_timezone,
                    updated_by_principal = EXCLUDED.updated_by_principal,
                    updated_at = EXCLUDED.updated_at
                RETURNING *
                """,
                (
                    after.tenant_id,
                    after.actor_user_id,
                    after.enabled,
                    after.auto_schedule_enabled,
                    after.frequency_minutes,
                    after.missed_window_policy,
                    after.max_cycles_per_day,
                    after.schedule_timezone,
                    after.updated_by_principal,
                    after.updated_at,
                ),
            ).fetchone()
            assert row is not None
            saved = _row_to_config(row)
        _emit_config_audit(self._audit, auth_ctx=auth_ctx, before=before, after=saved)
        return saved

    def get_daily_quota_count(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        local_date: date,
    ) -> int:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT reserved_count FROM orbi_memory.dreaming_daily_quotas
                WHERE tenant_id = %s AND actor_user_id = %s AND local_date = %s
                """,
                (tenant_id, actor_user_id, local_date),
            ).fetchone()
            return int(row["reserved_count"]) if row is not None else 0
