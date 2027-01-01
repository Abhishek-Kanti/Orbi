"""MOD-19: Strict domain, protocol, and persistence models for the NOCA execution bridge.

Every CLI schema model matches the verified NVIDIA/NOCA v0.0.2 Phase 0 fixtures under
``tests/fixtures/noca_phase0/`` and ADR-015.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
import re
from typing import Any, Literal
from uuid import UUID

NOCA_TASK_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
NOCA_SANDBOX_NAME_PATTERN = re.compile(r"^[a-z0-9](?:[-a-z0-9]{0,17}[a-z0-9])?$")
NOCA_VM_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SHA256_HEX_PATTERN = re.compile(r"\A[0-9a-f]{64}\Z")

NOCA_RAW_STATUS_TO_STATE: dict[str, str] = {
    "planning": "starting",
    "pausing": "running",
    "awaiting_input": "awaiting_feedback",
    "succeeded": "completed",
    "starting": "starting",
    "running": "running",
    "awaiting_feedback": "awaiting_feedback",
    "paused": "paused",
    "interrupted": "interrupted",
    "completed": "completed",
    "failed": "failed",
    "stopped": "stopped",
}

NOCA_STATE_TO_EXECUTION_STATUS: dict[str, str] = {
    "starting": "STARTING",
    "running": "RUNNING",
    "awaiting_feedback": "AWAITING_FEEDBACK",
    "paused": "PAUSED",
    "interrupted": "INTERRUPTED",
    "completed": "COMPLETED",
    "failed": "FAILED",
    "stopped": "STOPPED",
}


class NocaTaskState(StrEnum):
    """Normalized NOCA CLI task states (Go CLI + noca-agent v0.0.2)."""

    STARTING = "starting"
    RUNNING = "running"
    AWAITING_FEEDBACK = "awaiting_feedback"
    PAUSED = "paused"
    INTERRUPTED = "interrupted"
    COMPLETED = "completed"
    FAILED = "failed"
    STOPPED = "stopped"

    @classmethod
    def from_noca_value(cls, value: str) -> NocaTaskState:
        normalized = NOCA_RAW_STATUS_TO_STATE.get(value.strip().lower())
        if normalized is None:
            raise ValueError(f"Unsupported NOCA task state: {value!r}")
        return cls(normalized)

    @property
    def is_terminal(self) -> bool:
        return self in {
            NocaTaskState.COMPLETED,
            NocaTaskState.FAILED,
            NocaTaskState.STOPPED,
        }


class NocaExecutionStatus(StrEnum):
    """Orbi PostgreSQL lifecycle states for ``orbi_app.noca_executions``."""

    QUEUED = "QUEUED"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    AWAITING_FEEDBACK = "AWAITING_FEEDBACK"
    PAUSED = "PAUSED"
    INTERRUPTED = "INTERRUPTED"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"
    STOPPING = "STOPPING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    STOPPED = "STOPPED"

    @property
    def is_active_slot(self) -> bool:
        """True for every status guarded by the two PG partial unique concurrency indexes."""
        return self in ACTIVE_EXECUTION_STATUSES

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_EXECUTION_STATUSES


ACTIVE_EXECUTION_STATUSES: frozenset[NocaExecutionStatus] = frozenset(
    {
        NocaExecutionStatus.STARTING,
        NocaExecutionStatus.RUNNING,
        NocaExecutionStatus.AWAITING_FEEDBACK,
        NocaExecutionStatus.PAUSED,
        NocaExecutionStatus.INTERRUPTED,
        NocaExecutionStatus.RECOVERY_REQUIRED,
        NocaExecutionStatus.STOPPING,
    }
)

TERMINAL_EXECUTION_STATUSES: frozenset[NocaExecutionStatus] = frozenset(
    {
        NocaExecutionStatus.COMPLETED,
        NocaExecutionStatus.FAILED,
        NocaExecutionStatus.STOPPED,
    }
)


class KillSwitchTier(StrEnum):
    """Three-tier kill-switch verification states (ADR-015 §1)."""

    NONE = "NONE"
    STOP_REQUESTED = "STOP_REQUESTED"
    NOCA_TASK_STOP_CONFIRMED = "NOCA_TASK_STOP_CONFIRMED"
    CONTROLLER_ACTIVITY_DRAINED = "CONTROLLER_ACTIVITY_DRAINED"
    DESKTOP_INPUT_HALT_VERIFIED = "DESKTOP_INPUT_HALT_VERIFIED"

    @property
    def rank(self) -> int:
        return _KILL_SWITCH_RANK[self]


_KILL_SWITCH_RANK: dict[KillSwitchTier, int] = {
    KillSwitchTier.NONE: 0,
    KillSwitchTier.STOP_REQUESTED: 1,
    KillSwitchTier.NOCA_TASK_STOP_CONFIRMED: 2,
    KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED: 3,
    KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED: 4,
}


class NocaHilRequestKind(StrEnum):
    """Discriminated HIL subtypes derived from NOCA ``kind=='input'`` + ``payload.approvals``."""

    TOOL_APPROVAL = "TOOL_APPROVAL"
    CLARIFICATION = "CLARIFICATION"
    RECOVERY = "RECOVERY"


class NocaRequestStatus(StrEnum):
    """Persisted NOCA SQLite ``requests.status`` values."""

    PENDING = "pending"
    ANSWERED = "answered"
    CONSUMED = "consumed"
    SUPERSEDED = "superseded"


class OrbiDispatchStatus(StrEnum):
    """Orbi-side HIL dispatch and reconciliation state."""

    PENDING = "PENDING"
    DISPATCH_IN_FLIGHT = "DISPATCH_IN_FLIGHT"
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    ANSWERED_CONFIRMED = "ANSWERED_CONFIRMED"
    CONSUMED_CONFIRMED = "CONSUMED_CONFIRMED"
    SUPERSEDED = "SUPERSEDED"
    EXPIRED_ESCALATED = "EXPIRED_ESCALATED"


class NocaDesktopTargetStatus(StrEnum):
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    DISABLED = "DISABLED"


class NocaSandboxStatus(StrEnum):
    READY = "READY"
    DRAINING = "DRAINING"
    OFFLINE = "OFFLINE"
    DECOMMISSIONED = "DECOMMISSIONED"


class LaunchProvenance(StrEnum):
    """Authoritative launch provenance tracked on ``orbi_app.noca_executions`` (v7.2 §6)."""

    UNKNOWN = "UNKNOWN"
    CLAIMED_NOT_LAUNCHED = "CLAIMED_NOT_LAUNCHED"
    LAUNCH_ATTEMPTED = "LAUNCH_ATTEMPTED"
    LAUNCH_CONFIRMED = "LAUNCH_CONFIRMED"


class ObservationKind(StrEnum):
    """Strict observation categories recorded in ``orbi_app.noca_observations`` (v7.2 §5.2)."""

    TASK_STATUS = "TASK_STATUS"
    DEFENSIVE_ABSENCE = "DEFENSIVE_ABSENCE"
    CORROBORATED_ABSENCE = "CORROBORATED_ABSENCE"


class TransportSource(StrEnum):
    """Provenance of the transport that captured a ``VerifiedNocaObservation``."""

    SUBPROCESS_NOCA_CLI = "SUBPROCESS_NOCA_CLI"
    INJECTED_TEST_TRANSPORT = "INJECTED_TEST_TRANSPORT"


class WorkerMode(StrEnum):
    """Mode-segregated execution writer identities for fenced SQL updates (v7.2 §12.5)."""

    DISPATCHER_START = "DISPATCHER_START"
    NON_STOP_WORKER = "NON_STOP_WORKER"
    STOP_WORKER = "STOP_WORKER"


class NocaStopRecoveryState(StrEnum):
    """Lifecycle states of the Plane 2 ``NocaStopRecoverySupervisor`` (v7.2 §3.1)."""

    STARTING = "STARTING"
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    FAILED = "FAILED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    STOPPED_UNCLEAN = "STOPPED_UNCLEAN"


ApprovalDecision = Literal["approve", "deny"]


@dataclass(frozen=True, slots=True)
class NocaCliResult:
    """Raw outcome of a single NOCA CLI transport execution."""

    argv: tuple[str, ...]
    exit_code: int
    stdout: str
    stderr: str
    duration_ms: float
    timed_out: bool = False


@dataclass(frozen=True, slots=True)
class NocaAgentErrorPayload:
    """Structured error object from ``noca-agent`` JSON error envelope."""

    code: str
    message: str
    retryable: bool = False


@dataclass(frozen=True, slots=True)
class NocaTaskSummary:
    """Task summary row returned by ``noca task list`` / ``noca-agent list``."""

    task_id: str
    state: NocaTaskState
    raw_status: str
    query: str
    mode: str | None = None
    revision: int = 0
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class NocaApprovalCall:
    """One deferred tool call inside ``payload.approvals``."""

    call_id: str
    tool: str
    args: dict[str, Any]
    step_id: str
    profile: str
    coordinate_scale: int | None = None


@dataclass(frozen=True, slots=True)
class NocaHilRequest:
    """Parsed NOCA HIL request (``kind == 'input'``) with discriminated subtype."""

    request_id: str
    noca_status: NocaRequestStatus
    request_kind: NocaHilRequestKind
    question: str
    approvals: tuple[NocaApprovalCall, ...] = ()
    response: dict[str, Any] | None = None
    host_verified: bool | None = None
    raw_payload: dict[str, Any] = field(default_factory=dict)

    @property
    def requires_decision(self) -> bool:
        """True iff NOCA requires ``--decision approve|deny`` instead of ``--message``."""
        return self.request_kind == NocaHilRequestKind.TOOL_APPROVAL


@dataclass(frozen=True, slots=True)
class NocaControlRequest:
    """Parsed non-input control row (``pause`` / ``stop`` / ``replan``) from ``status.requests``."""

    request_id: str
    kind: str
    status: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class NocaTaskStatus:
    """Parsed ``noca task status`` / ``noca-agent status`` response."""

    task_id: str
    state: NocaTaskState
    raw_status: str
    query: str
    mode: str | None
    revision: int
    used_requests: int
    checkpoint: dict[str, Any] | None
    plan: list[dict[str, Any]] | dict[str, Any]
    final: dict[str, Any] | None
    steps: tuple[dict[str, Any], ...]
    hil_requests: tuple[NocaHilRequest, ...]
    control_requests: tuple[NocaControlRequest, ...]
    missing_artifacts: tuple[str, ...] = ()
    reason: str | None = None

    @property
    def pending_hil_requests(self) -> tuple[NocaHilRequest, ...]:
        return tuple(r for r in self.hil_requests if r.noca_status == NocaRequestStatus.PENDING)

    @property
    def pending_recovery_requests(self) -> tuple[NocaHilRequest, ...]:
        return tuple(
            r
            for r in self.hil_requests
            if r.noca_status == NocaRequestStatus.PENDING
            and r.request_kind == NocaHilRequestKind.RECOVERY
        )

    @property
    def require_reapproval(self) -> bool:
        return bool((self.checkpoint or {}).get("require_reapproval", False))


@dataclass(frozen=True, slots=True)
class NocaTaskEvent:
    """Single persisted event from ``noca task events``."""

    seq: int
    kind: str
    data: dict[str, Any]
    task_id: str | None = None

    @property
    def request_id(self) -> str | None:
        raw = self.data.get("request_id")
        return raw if isinstance(raw, str) and raw else None


@dataclass(frozen=True, slots=True)
class NocaEventsPage:
    """Ordered page of events strictly after the requested cursor."""

    task_id: str | None
    events: tuple[NocaTaskEvent, ...]
    last_seq: int


@dataclass(frozen=True, slots=True)
class NocaServiceProcessStatus:
    """Single target controller service status from ``noca vm services status``."""

    name: str
    port: int
    process_id: int
    executable_path: str
    listening: bool
    owned: bool
    live: bool
    ready: bool
    diagnostic: str = ""


@dataclass(frozen=True, slots=True)
class NocaServiceLifecycleStatus:
    """Aggregate target controller bundle status from ``noca vm services status``."""

    state: str
    platform: str
    services: tuple[NocaServiceProcessStatus, ...]
    vm: str = ""
    version: str = ""
    active_stage: str = ""
    diagnostic: str = ""
    error: str = ""

    @property
    def is_confirmed_stopped(self) -> bool:
        return (
            self.state == "stopped"
            and len(self.services) == 3
            and all((not s.listening) and s.process_id == 0 for s in self.services)
        )


@dataclass(frozen=True, slots=True)
class NocaDesktopTargetRecord:
    """PostgreSQL row representation of ``orbi_app.noca_desktop_targets``."""

    desktop_target_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    slug: str
    display_name: str
    host_identity: str
    os_kind: str
    controller_port: int
    companion_endpoint: str | None
    status: NocaDesktopTargetStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    canonical_desktop_id: str | None = None


@dataclass(frozen=True, slots=True)
class NocaSandboxRecord:
    """PostgreSQL row representation of ``orbi_app.noca_sandboxes``."""

    sandbox_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    desktop_target_id: UUID
    sandbox_name: str
    agent_runtime: str
    openshell_workspace: str
    noca_version_pin: str
    openshell_version_pin: str
    is_lite: bool
    status: NocaSandboxStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class NocaExecutionRecord:
    """PostgreSQL row representation of ``orbi_app.noca_executions``."""

    execution_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    orbi_task_id: UUID | None
    sandbox_id: UUID
    desktop_target_id: UUID
    noca_task_id: str
    authorization_ref: str
    status: NocaExecutionStatus
    noca_reported_state: str | None
    noca_revision: int
    last_event_seq: int
    last_event_at: datetime | None
    last_polled_at: datetime | None
    stale_runner_suspected: bool
    kill_switch_state: KillSwitchTier
    kill_switch_evidence: dict[str, Any]
    claimed_by_worker_id: str | None
    lease_token: UUID | None
    lease_expires_at: datetime | None
    version: int
    final_payload: dict[str, Any] | None
    error_code: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    # Phase 2 additive columns (Migration 0023; defaulted for Phase 1 constructor compatibility)
    idempotency_key: str | None = None
    request_fingerprint: str | None = None
    queued_query: str | None = None
    launch_provenance: LaunchProvenance = LaunchProvenance.CLAIMED_NOT_LAUNCHED
    launch_attempted_at: datetime | None = None
    visibility_grace_anchor_at: datetime | None = None
    active_stop_operation_id: UUID | None = None
    terminal_observation_id: UUID | None = None
    lookup_failure_count: int = 0
    next_reconcile_after: datetime | None = None
    is_legacy_0022_backfill: bool = False


@dataclass(frozen=True, slots=True)
class NocaExecutionSummary:
    """Redacted execution summary DTO that explicitly excludes ``queued_query`` (v7.2 §1)."""

    execution_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    orbi_task_id: UUID | None
    sandbox_id: UUID
    desktop_target_id: UUID
    noca_task_id: str
    status: NocaExecutionStatus
    launch_provenance: LaunchProvenance
    noca_reported_state: str | None
    noca_revision: int
    last_event_seq: int
    last_event_at: datetime | None
    last_polled_at: datetime | None
    stale_runner_suspected: bool
    kill_switch_state: KillSwitchTier
    kill_switch_evidence: dict[str, Any]
    active_stop_operation_id: UUID | None
    terminal_observation_id: UUID | None
    lookup_failure_count: int
    next_reconcile_after: datetime | None
    has_queued_query: bool
    version: int
    final_payload: dict[str, Any] | None
    error_code: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    idempotency_key: str | None = None
    is_legacy_0022_backfill: bool = False

    @classmethod
    def from_record(cls, record: NocaExecutionRecord) -> NocaExecutionSummary:
        """Build a redacted summary from a full record without exposing ``queued_query``."""
        return cls(
            execution_id=record.execution_id,
            tenant_id=record.tenant_id,
            owner_user_id=record.owner_user_id,
            orbi_task_id=record.orbi_task_id,
            sandbox_id=record.sandbox_id,
            desktop_target_id=record.desktop_target_id,
            noca_task_id=record.noca_task_id,
            status=record.status,
            launch_provenance=record.launch_provenance,
            noca_reported_state=record.noca_reported_state,
            noca_revision=record.noca_revision,
            last_event_seq=record.last_event_seq,
            last_event_at=record.last_event_at,
            last_polled_at=record.last_polled_at,
            stale_runner_suspected=record.stale_runner_suspected,
            kill_switch_state=record.kill_switch_state,
            kill_switch_evidence=dict(record.kill_switch_evidence),
            active_stop_operation_id=record.active_stop_operation_id,
            terminal_observation_id=record.terminal_observation_id,
            lookup_failure_count=record.lookup_failure_count,
            next_reconcile_after=record.next_reconcile_after,
            has_queued_query=record.queued_query is not None,
            version=record.version,
            final_payload=dict(record.final_payload) if record.final_payload is not None else None,
            error_code=record.error_code,
            error_message=record.error_message,
            created_at=record.created_at,
            updated_at=record.updated_at,
            completed_at=record.completed_at,
            idempotency_key=record.idempotency_key,
            is_legacy_0022_backfill=record.is_legacy_0022_backfill,
        )


@dataclass(frozen=True, slots=True)
class VerifiedNocaObservation:
    """Internal trusted observation produced strictly by ``NocaProtocolClient`` (v7.2 §5.1).

    Maps 1-to-1 onto ``orbi_app.noca_observations`` structural invariants and excludes
    raw prompt/query/HIL plaintext from ``evidence_payload``.
    """

    observation_id: UUID
    sandbox_name: str
    noca_task_id: str
    observation_kind: ObservationKind
    reported_state: NocaTaskState | None
    noca_revision: int | None
    status_exit_code: int
    status_error_code: str | None
    status_response_sha256: str
    list_corroborated: bool
    list_complete: bool
    list_task_count: int | None
    list_response_sha256: str | None
    transport_source: TransportSource
    captured_at: datetime
    expires_at: datetime
    evidence_payload: dict[str, Any] = field(default_factory=dict)
    task_status: NocaTaskStatus | None = None

    def __post_init__(self) -> None:
        if not self.sandbox_name or not self.sandbox_name.strip():
            raise ValueError("sandbox_name must not be blank")
        if not self.noca_task_id or not self.noca_task_id.strip():
            raise ValueError("noca_task_id must not be blank")
        if not _SHA256_HEX_PATTERN.match(self.status_response_sha256):
            raise ValueError("status_response_sha256 must be a 64-char lowercase hex SHA-256 digest")
        if self.list_response_sha256 is not None and not _SHA256_HEX_PATTERN.match(
            self.list_response_sha256
        ):
            raise ValueError("list_response_sha256 must be a 64-char lowercase hex SHA-256 digest")
        if self.captured_at.tzinfo is None or self.expires_at.tzinfo is None:
            raise ValueError("captured_at and expires_at must be timezone-aware UTC datetimes")
        ttl_seconds = (self.expires_at - self.captured_at).total_seconds()
        if ttl_seconds <= 0.0 or ttl_seconds > 120.0:
            raise ValueError("expires_at must be strictly after captured_at and within 120 seconds")
        if self.noca_revision is not None and self.noca_revision < 0:
            raise ValueError("noca_revision must be non-negative when set")
        if self.list_task_count is not None and self.list_task_count < 0:
            raise ValueError("list_task_count must be non-negative when set")
        if self.observation_kind == ObservationKind.TASK_STATUS:
            if (
                self.status_exit_code != 0
                or self.status_error_code is not None
                or self.reported_state is None
                or self.list_corroborated
                or self.list_complete
                or self.list_task_count is not None
                or self.list_response_sha256 is not None
            ):
                raise ValueError("TASK_STATUS observation violates ck_noca_observations_state_by_kind")
        elif self.observation_kind == ObservationKind.DEFENSIVE_ABSENCE:
            if (
                self.status_exit_code not in (1, 4)
                or self.status_error_code != "task_not_found"
                or self.reported_state is not None
                or self.noca_revision is not None
                or self.list_corroborated
                or self.list_complete
                or self.list_task_count is not None
                or self.list_response_sha256 is not None
            ):
                raise ValueError(
                    "DEFENSIVE_ABSENCE observation violates ck_noca_observations_state_by_kind"
                )
        elif self.observation_kind == ObservationKind.CORROBORATED_ABSENCE:
            if (
                self.status_exit_code not in (1, 4)
                or self.status_error_code != "task_not_found"
                or self.reported_state is not None
                or self.noca_revision is not None
                or not self.list_corroborated
                or not self.list_complete
                or self.list_task_count is None
                or self.list_response_sha256 is None
            ):
                raise ValueError(
                    "CORROBORATED_ABSENCE observation violates ck_noca_observations_state_by_kind"
                )
        else:
            raise ValueError(f"Unsupported observation_kind: {self.observation_kind!r}")


@dataclass(frozen=True, slots=True)
class NocaHilRecord:
    """PostgreSQL row representation of ``orbi_app.noca_hil_requests``."""

    hil_record_id: UUID
    execution_id: UUID
    tenant_id: UUID
    noca_request_id: str
    request_kind: NocaHilRequestKind
    question: str
    approvals_payload: list[dict[str, Any]]
    noca_status: NocaRequestStatus
    orbi_dispatch_status: OrbiDispatchStatus
    dispatched_response: dict[str, Any] | None
    idempotency_key: str | None
    response_recorded_seq: int | None
    response_consumed_seq: int | None
    superseded_seq: int | None
    expires_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class NocaPositiveEvidence:
    """Positive evidence resolving an ambiguous or completed HIL dispatch (ADR-015 §4)."""

    request_id: str
    noca_status: NocaRequestStatus
    recorded_response: dict[str, Any] | None
    response_matches_expected: bool | None
    response_recorded_seq: int | None
    request_consumed_seq: int | None
    request_superseded_seq: int | None
    resolved_dispatch_status: OrbiDispatchStatus


@dataclass(frozen=True, slots=True)
class NocaStaleRunnerAssessment:
    """Independent stale-runner assessment compensating for NOCA's dead-runner status lag."""

    execution_id: UUID
    noca_reported_state: str | None
    stale_suspected: bool
    seconds_since_last_event: float | None
    threshold_seconds: float
    reason: str


@dataclass(frozen=True, slots=True)
class NocaPollOutcome:
    """Structured result returned by ``NocaExecutionBridge.poll_execution``."""

    execution: NocaExecutionRecord
    status: NocaTaskStatus
    new_events: tuple[NocaTaskEvent, ...]
    pending_hil_records: tuple[NocaHilRecord, ...]
    superseded_request_ids: tuple[str, ...]
    drift_detected: bool
    recovery_required: bool
    stale_assessment: NocaStaleRunnerAssessment


@dataclass(frozen=True, slots=True)
class NocaKillSwitchReport:
    """Explicit 3-tier kill-switch report (ADR-015 §1)."""

    execution_id: UUID
    tier: KillSwitchTier
    desktop_isolation_verified: bool
    evidence: dict[str, Any]
    warning: str | None = None
