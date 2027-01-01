"""Narrow DTOs and enums for the standalone Phabric Desktop Companion service."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any


class ExecutionLevel(StrEnum):
    """Three-level execution architecture preference."""

    L1_NATIVE_API = "L1_NATIVE_API"
    L2_DETERMINISTIC_NOCA = "L2_DETERMINISTIC_NOCA"
    L3_AUTONOMOUS_NOCA = "L3_AUTONOMOUS_NOCA"


class OwnershipStatus(StrEnum):
    """Authoritative durable desktop lock state (mirrors MOD-19 DesktopOwnershipStatus)."""

    FREE = "FREE"
    ACTIVE = "ACTIVE"
    UNCERTAIN_HELD = "UNCERTAIN_HELD"


class OwnershipAuthorityMode(StrEnum):
    """Single-authority ownership backend selection (no dual competing stores)."""

    STANDALONE_SQLITE = "standalone_sqlite"
    SHARED_EXTERNAL_PROVIDER = "shared_external_provider"


class TransportMode(StrEnum):
    """Supported deterministic controller transport modes."""

    PERSISTENT_STDIO_WORKER = "persistent_stdio_worker"
    OUTER_LITE_CLI = "outer_lite_cli"


class RiskTier(StrEnum):
    """Risk classification for desktop and system operations."""

    READ_ONLY = "read_only"
    LOW_RISK_REVERSIBLE = "low_risk_reversible"
    SENSITIVE_STATE_CHANGE = "sensitive_state_change"
    DESTRUCTIVE_OR_DISRUPTIVE = "destructive_or_disruptive"


@dataclass(frozen=True, slots=True)
class RouteSpec:
    """One allowlisted NOCA controller HTTP route (exact parity with noca_agent/lite.py)."""

    name: str
    service: str
    method: str
    path: str
    mutating: bool
    description: str


@dataclass(frozen=True, slots=True)
class DeviceRecord:
    """Registered desktop device managed by the Desktop Companion."""

    device_id: str
    canonical_target: str
    vm_name: str
    sandbox_name: str
    sandbox_interface: str = "regular"
    desktop_session_id: int = 1
    registered_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class DesktopLease:
    """Fenced exclusive ownership lease on a canonical desktop."""

    canonical_target: str
    owner_id: str
    lease_token: str
    execution_level: ExecutionLevel
    acquired_at: datetime
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class ExternalCliProbe:
    """Result of cooperative standalone native `noca` CLI conflict detection."""

    sandbox_name: str
    vm_name: str
    linked_sandbox_on_vm: str | None
    active_task_ids: tuple[str, ...]
    conflict_reason: str | None = None

    @property
    def has_conflict(self) -> bool:
        return self.conflict_reason is not None


@dataclass(frozen=True, slots=True)
class ControllerCallResult:
    """Raw structured response from a single allowlisted controller HTTP call."""

    route: RouteSpec
    status_code: int
    ctrl_ms: float
    wall_ms: float
    raw_bytes: int
    body: Any
    headers: dict[str, str] = field(default_factory=dict)
    transport: TransportMode = TransportMode.PERSISTENT_STDIO_WORKER


@dataclass(frozen=True, slots=True)
class DeviceHealthSnapshot:
    """Read-only health status of a registered desktop device and its worker."""

    device_id: str
    canonical_target: str
    sandbox_name: str
    transport: TransportMode
    worker_running: bool
    worker_pid: int | None
    worker_request_count: int
    controller_live: bool
    controller_ready: bool
    controller_live_ms: float | None
    controller_ready_ms: float | None
    ownership_status: OwnershipStatus
    external_cli_conflict: str | None = None
    ready_detail: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class WindowInfo:
    """Discovered Windows desktop root/window entry."""

    root_id: str
    provider: str
    title: str | None
    app_name: str | None
    kind: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class UiaSnapshotResult:
    """Result of a scoped UI Automation snapshot."""

    state_id: str | None
    root_id: str | None
    lane: str | None
    created_at: str | None
    expires_at: str | None
    retained: bool
    outline: tuple[dict[str, Any], ...]
    counts: dict[str, Any]
    ctrl_ms: float
    wall_ms: float
    raw_bytes: int


@dataclass(frozen=True, slots=True)
class UiaQueryResult:
    """Result of a retained-snapshot UIA search, inspect, or read-text query."""

    operation: str
    state_id: str
    data: dict[str, Any]
    ctrl_ms: float
    wall_ms: float
    raw_bytes: int


@dataclass(frozen=True, slots=True)
class ScreenshotResult:
    """Result of a read-only desktop screenshot capture."""

    state_id: str | None
    created_at: str | None
    expires_at: str | None
    media_type: str
    decoded_bytes: int
    png_bytes: bytes
    ctrl_ms: float
    wall_ms: float


@dataclass(frozen=True, slots=True)
class CompanionAuditEntry:
    """One redacted audit log record persisted in companion.sqlite3."""

    seq: int
    recorded_at: str
    device_id: str
    execution_level: str
    transport: str
    route_name: str
    service: str
    method: str
    path: str
    mutating: bool
    status_code: int | None
    ctrl_ms: float | None
    wall_ms: float | None
    raw_bytes: int | None
    error_code: str | None
    uncertain: bool
