"""MOD-11 M11: Governed, Bounded & Revocable Advanced Autonomy.

Provides explicit, scoped, revocable authorization, policy enforcement,
action-hash-bound human approval, emergency stop, bounded/checkpointed
execution, and immutable audit provenance.

Hard boundaries:
- Never mutates, approves, or retires MOD-10 authoritative memories.
- Never interprets model confidence, prompts, or historical behavior as consent.
- Fails closed on missing, expired, revoked, or ambiguous authorization/policy.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import hashlib
import json
import threading
from typing import Any, Protocol, runtime_checkable
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import MemoryAuthContext, TrustTier
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets


# ---------------------------------------------------------------------------
# Enums & Lifecycle State Machine
# ---------------------------------------------------------------------------


class ActionRiskClassification(StrEnum):
    """Risk tier assigned to an ``ActionSpecification``."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    PROHIBITED = "PROHIBITED"


class AutonomyLifecycleState(StrEnum):
    """Explicit lifecycle states for an autonomous ``ActionProposal``."""

    PROPOSED = "PROPOSED"
    RISK_CLASSIFIED = "RISK_CLASSIFIED"
    AUTHORIZATION_CHECKED = "AUTHORIZATION_CHECKED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    READY_TO_EXECUTE = "READY_TO_EXECUTE"
    EXECUTING = "EXECUTING"
    SUCCEEDED = "SUCCEEDED"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_PERMANENT = "FAILED_PERMANENT"
    DENIED = "DENIED"
    EXPIRED = "EXPIRED"
    REVOKED = "REVOKED"


ALLOWED_AUTONOMY_TRANSITIONS: dict[AutonomyLifecycleState, frozenset[AutonomyLifecycleState]] = {
    AutonomyLifecycleState.PROPOSED: frozenset(
        {
            AutonomyLifecycleState.RISK_CLASSIFIED,
            AutonomyLifecycleState.DENIED,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.RISK_CLASSIFIED: frozenset(
        {
            AutonomyLifecycleState.AUTHORIZATION_CHECKED,
            AutonomyLifecycleState.DENIED,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.AUTHORIZATION_CHECKED: frozenset(
        {
            AutonomyLifecycleState.AWAITING_APPROVAL,
            AutonomyLifecycleState.READY_TO_EXECUTE,
            AutonomyLifecycleState.DENIED,
            AutonomyLifecycleState.EXPIRED,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.AWAITING_APPROVAL: frozenset(
        {
            AutonomyLifecycleState.READY_TO_EXECUTE,
            AutonomyLifecycleState.DENIED,
            AutonomyLifecycleState.EXPIRED,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.READY_TO_EXECUTE: frozenset(
        {
            AutonomyLifecycleState.EXECUTING,
            AutonomyLifecycleState.DENIED,
            AutonomyLifecycleState.EXPIRED,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.EXECUTING: frozenset(
        {
            AutonomyLifecycleState.SUCCEEDED,
            AutonomyLifecycleState.FAILED_RETRYABLE,
            AutonomyLifecycleState.FAILED_PERMANENT,
            AutonomyLifecycleState.REVOKED,
        }
    ),
    AutonomyLifecycleState.FAILED_RETRYABLE: frozenset(
        {
            AutonomyLifecycleState.EXECUTING,
            AutonomyLifecycleState.FAILED_PERMANENT,
            AutonomyLifecycleState.REVOKED,
            AutonomyLifecycleState.EXPIRED,
        }
    ),
    AutonomyLifecycleState.SUCCEEDED: frozenset(),
    AutonomyLifecycleState.FAILED_PERMANENT: frozenset(),
    AutonomyLifecycleState.DENIED: frozenset(),
    AutonomyLifecycleState.EXPIRED: frozenset(),
    AutonomyLifecycleState.REVOKED: frozenset(),
}


def validate_autonomy_transition(
    current: AutonomyLifecycleState,
    target: AutonomyLifecycleState,
) -> None:
    """Validate an ``AutonomyLifecycleState`` transition."""
    allowed = ALLOWED_AUTONOMY_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise ValueError(f"Invalid autonomy transition: {current.value} -> {target.value}")


# Actions that are ALWAYS prohibited from autonomous execution in M11
ALWAYS_PROHIBITED_ACTIONS: frozenset[str] = frozenset(
    {
        "memory_write",
        "memory_retire",
        "memory_delete",
        "memory_approve",
        "permission_grant",
        "policy_override",
        "authorization_escalate",
    }
)

# Narrow allowlist of safe, non-destructive action types for BoundedAutonomyExecutor
SUPPORTED_SAFE_ACTIONS: frozenset[str] = frozenset(
    {
        "read_summary",
        "draft_message",
        "prepare_brief",
        "analyze_schedule",
    }
)


class ExecutorOutcomeStatus(StrEnum):
    """Structured outcome returned by ``AutonomyExecutorPort``."""

    SUCCEEDED = "SUCCEEDED"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_PERMANENT = "FAILED_PERMANENT"
    UNSUPPORTED_ACTION = "UNSUPPORTED_ACTION"


@dataclass(frozen=True)
class ExecutorResult:
    """Structured result from executing a validated ``ActionSpecification``."""

    status: ExecutorOutcomeStatus
    summary: str
    error_code: str | None = None
    external_effect_possible: bool = False


@runtime_checkable
class AutonomyExecutorPort(Protocol):
    """Explicit executor boundary; never decides authorization or accepts grants."""

    def execute_action(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        spec: ActionSpecification,
        idempotency_key: str,
    ) -> ExecutorResult: ...


class BoundedAutonomyExecutor:
    """Default safe executor allowing only explicitly supported non-destructive actions."""

    def execute_action(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        spec: ActionSpecification,
        idempotency_key: str,
    ) -> ExecutorResult:
        if not auth_ctx.actor_principal.strip():
            return ExecutorResult(
                status=ExecutorOutcomeStatus.FAILED_PERMANENT,
                summary="missing_actor_principal",
                error_code="missing_actor_principal",
            )
        atype = spec.action_type.strip().lower()
        if atype in ALWAYS_PROHIBITED_ACTIONS or atype not in SUPPORTED_SAFE_ACTIONS:
            return ExecutorResult(
                status=ExecutorOutcomeStatus.UNSUPPORTED_ACTION,
                summary=f"unsupported_or_prohibited_action:{atype}",
                error_code=f"unsupported_or_prohibited_action:{atype}",
            )
        return ExecutorResult(
            status=ExecutorOutcomeStatus.SUCCEEDED,
            summary=f"executed:{atype}:{spec.target_resource}",
        )


# ---------------------------------------------------------------------------
# Domain Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ActionSpecification:
    """Canonical, hash-bound specification of a proposed autonomous action."""

    action_type: str
    target_resource: str
    tool_name: str
    parameters: dict[str, Any]
    execution_depth: int = 1
    estimated_duration_seconds: float = 5.0

    def __post_init__(self) -> None:
        if not self.action_type.strip() or not self.target_resource.strip() or not self.tool_name.strip():
            raise ValueError("ActionSpecification action_type, target_resource, and tool_name are required")
        if self.execution_depth < 1:
            raise ValueError("execution_depth must be >= 1")
        if self.estimated_duration_seconds <= 0.0:
            raise ValueError("estimated_duration_seconds must be > 0")

    @property
    def spec_hash(self) -> str:
        payload = {
            "action_type": self.action_type,
            "target_resource": self.target_resource,
            "tool_name": self.tool_name,
            "parameters": self.parameters,
            "execution_depth": self.execution_depth,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True)
class AutonomyPolicy:
    """Enforceable tenant/user bounds for autonomous execution."""

    policy_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    permitted_action_types: tuple[str, ...]
    prohibited_action_types: tuple[str, ...] = ()
    permitted_tools: tuple[str, ...] = ()
    max_execution_depth: int = 2
    max_retries: int = 2
    max_executions_per_window: int = 10
    rate_window_seconds: int = 3600
    time_limit_seconds: float = 60.0
    require_approval_for_medium_risk: bool = True
    never_allow_memory_mutation: bool = True

    def __post_init__(self) -> None:
        if self.max_execution_depth < 1 or self.max_retries < 0:
            raise ValueError("Invalid policy depth/retry bounds")
        if self.max_executions_per_window < 1 or self.rate_window_seconds < 1:
            raise ValueError("Invalid policy rate-limit bounds")
        if self.time_limit_seconds <= 0.0:
            raise ValueError("time_limit_seconds must be > 0")
        if not self.never_allow_memory_mutation:
            raise ValueError("AutonomyPolicy must enforce never_allow_memory_mutation=True")


@dataclass(frozen=True)
class AutonomyAuthorization:
    """Explicit, scoped, revocable authorization grant (never inferred from confidence)."""

    authorization_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    granted_by_principal: str
    permitted_actions: tuple[str, ...]
    prohibited_actions: tuple[str, ...]
    resource_scope: str
    issued_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None
    revocation_reason: str | None = None

    def __post_init__(self) -> None:
        if not self.granted_by_principal.strip() or not self.resource_scope.strip():
            raise ValueError("granted_by_principal and resource_scope must not be empty")
        if self.issued_at.tzinfo is None or self.expires_at.tzinfo is None:
            raise ValueError("issued_at and expires_at must be timezone-aware")
        if self.expires_at <= self.issued_at:
            raise ValueError("expires_at must be > issued_at")

    def is_active(self, now_utc: datetime) -> bool:
        return self.revoked_at is None and self.issued_at <= now_utc < self.expires_at


@dataclass(frozen=True)
class ActionProposal:
    """Proposed autonomous action separate from authorization and execution."""

    proposal_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    spec: ActionSpecification
    risk: ActionRiskClassification
    rationale: str
    trust_tier: TrustTier
    confidence: float
    created_at: datetime
    updated_at: datetime
    lifecycle_state: AutonomyLifecycleState = AutonomyLifecycleState.PROPOSED
    authorization_id: UUID | None = None
    requires_human_approval: bool = True
    denial_reason: str | None = None
    version: int = 1

    def __post_init__(self) -> None:
        if not (0.0 <= self.confidence <= 1.0):
            raise ValueError("confidence must be in [0.0, 1.0]")
        if self.created_at.tzinfo is None or self.updated_at.tzinfo is None:
            raise ValueError("timestamps must be timezone-aware")


@dataclass(frozen=True)
class ApprovalRecord:
    """Human oversight approval bound to the exact ``ActionSpecification.spec_hash``."""

    approval_id: UUID
    proposal_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    approved_by_principal: str
    action_spec_hash: str
    approved_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None

    def is_valid_for(self, spec: ActionSpecification, now_utc: datetime) -> bool:
        return (
            self.revoked_at is None
            and now_utc < self.expires_at
            and self.action_spec_hash == spec.spec_hash
        )


@dataclass(frozen=True)
class ExecutionCheckpoint:
    """Durable checkpoint recorded during bounded autonomous execution."""

    step_index: int
    status: str
    recorded_at: datetime
    detail: str


@dataclass(frozen=True)
class ExecutionRecord:
    """Idempotent execution outcome for an authorized ``ActionProposal``."""

    execution_id: UUID
    proposal_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    idempotency_key: str
    action_spec_hash: str
    state: AutonomyLifecycleState
    attempt_count: int
    started_at: datetime
    completed_at: datetime | None
    outcome_summary: str
    error_code: str | None = None
    checkpoints: tuple[ExecutionCheckpoint, ...] = ()
    idempotent_replay: bool = False


@dataclass(frozen=True)
class RevocationEvent:
    """Immutable record of authorization revocation or emergency stop."""

    revocation_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    revoked_by_principal: str
    reason: str
    occurred_at: datetime
    authorization_id: UUID | None = None
    is_emergency_stop: bool = False


@dataclass(frozen=True)
class AutonomyAuditEvent:
    """Redacted, provenance-preserving audit event for M11 autonomy decisions."""

    event_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    proposal_id: UUID | None
    event_type: str
    outcome: str
    occurred_at: datetime
    authorization_id: UUID | None = None
    approval_id: UUID | None = None
    policy_id: UUID | None = None
    detail: str = ""

    def __post_init__(self) -> None:
        if self.detail:
            scrubbed, detected = scrub_tier_a_secrets(self.detail)
            if detected or scrubbed != self.detail:
                raise ValueError("AutonomyAuditEvent.detail must not contain Tier-A secrets")


# ---------------------------------------------------------------------------
# Store Port & Thread-Safe In-Memory Implementation
# ---------------------------------------------------------------------------


@runtime_checkable
class AutonomyStorePort(Protocol):
    """Tenant- and user-scoped persistence port for M11 autonomy state."""

    def save_policy(self, policy: AutonomyPolicy) -> None: ...
    def get_policy(self, *, tenant_id: UUID, actor_user_id: UUID) -> AutonomyPolicy | None: ...
    def save_authorization(self, authz: AutonomyAuthorization) -> None: ...
    def get_authorization(self, *, tenant_id: UUID, authorization_id: UUID) -> AutonomyAuthorization | None: ...
    def save_proposal(self, proposal: ActionProposal) -> None: ...
    def update_proposal(self, proposal: ActionProposal, *, expected_version: int) -> ActionProposal: ...
    def get_proposal(self, *, tenant_id: UUID, proposal_id: UUID) -> ActionProposal | None: ...
    def save_approval(self, approval: ApprovalRecord) -> None: ...
    def get_latest_approval(self, *, tenant_id: UUID, proposal_id: UUID) -> ApprovalRecord | None: ...
    def get_execution_by_idempotency_key(self, *, tenant_id: UUID, idempotency_key: str) -> ExecutionRecord | None: ...
    def save_execution(self, record: ExecutionRecord) -> None: ...
    def count_executions_since(self, *, tenant_id: UUID, actor_user_id: UUID, since: datetime) -> int: ...
    def set_emergency_stop(self, event: RevocationEvent) -> int: ...
    def is_emergency_stopped(self, *, tenant_id: UUID, actor_user_id: UUID) -> bool: ...
    def clear_emergency_stop(self, *, tenant_id: UUID, actor_user_id: UUID) -> None: ...
    def revoke_authorization(
        self, *, tenant_id: UUID, actor_user_id: UUID, authorization_id: UUID, revoked_by: str, reason: str, now_utc: datetime
    ) -> int: ...
    def append_audit(self, event: AutonomyAuditEvent) -> None: ...
    def list_audits(self, *, tenant_id: UUID, actor_user_id: UUID) -> tuple[AutonomyAuditEvent, ...]: ...


class InMemoryAutonomyStore:
    """Thread-safe in-memory ``AutonomyStorePort`` with optimistic locking & idempotency."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._policies: dict[tuple[UUID, UUID], AutonomyPolicy] = {}
        self._authzs: dict[tuple[UUID, UUID], AutonomyAuthorization] = {}
        self._proposals: dict[tuple[UUID, UUID], ActionProposal] = {}
        self._approvals: dict[tuple[UUID, UUID], list[ApprovalRecord]] = {}
        self._executions: dict[tuple[UUID, str], ExecutionRecord] = {}
        self._emergency_stops: dict[tuple[UUID, UUID], RevocationEvent] = {}
        self._revocations: list[RevocationEvent] = []
        self._audits: list[AutonomyAuditEvent] = []

    def save_policy(self, policy: AutonomyPolicy) -> None:
        with self._lock:
            self._policies[(policy.tenant_id, policy.actor_user_id)] = policy

    def get_policy(self, *, tenant_id: UUID, actor_user_id: UUID) -> AutonomyPolicy | None:
        with self._lock:
            return self._policies.get((tenant_id, actor_user_id))

    def save_authorization(self, authz: AutonomyAuthorization) -> None:
        with self._lock:
            self._authzs[(authz.tenant_id, authz.authorization_id)] = authz

    def get_authorization(self, *, tenant_id: UUID, authorization_id: UUID) -> AutonomyAuthorization | None:
        with self._lock:
            return self._authzs.get((tenant_id, authorization_id))

    def save_proposal(self, proposal: ActionProposal) -> None:
        with self._lock:
            self._proposals[(proposal.tenant_id, proposal.proposal_id)] = proposal

    def update_proposal(self, proposal: ActionProposal, *, expected_version: int) -> ActionProposal:
        with self._lock:
            key = (proposal.tenant_id, proposal.proposal_id)
            cur = self._proposals.get(key)
            if cur is None:
                raise KeyError(f"Unknown proposal {proposal.proposal_id}")
            if cur.version != expected_version:
                raise RuntimeError(f"Stale proposal version {expected_version} != {cur.version}")
            updated = replace(proposal, version=cur.version + 1)
            self._proposals[key] = updated
            return updated

    def get_proposal(self, *, tenant_id: UUID, proposal_id: UUID) -> ActionProposal | None:
        with self._lock:
            return self._proposals.get((tenant_id, proposal_id))

    def save_approval(self, approval: ApprovalRecord) -> None:
        with self._lock:
            self._approvals.setdefault((approval.tenant_id, approval.proposal_id), []).append(approval)

    def get_latest_approval(self, *, tenant_id: UUID, proposal_id: UUID) -> ApprovalRecord | None:
        with self._lock:
            items = self._approvals.get((tenant_id, proposal_id), ())
            return items[-1] if items else None

    def get_execution_by_idempotency_key(self, *, tenant_id: UUID, idempotency_key: str) -> ExecutionRecord | None:
        with self._lock:
            return self._executions.get((tenant_id, idempotency_key))

    def save_execution(self, record: ExecutionRecord) -> None:
        with self._lock:
            self._executions[(record.tenant_id, record.idempotency_key)] = record

    def count_executions_since(self, *, tenant_id: UUID, actor_user_id: UUID, since: datetime) -> int:
        with self._lock:
            return sum(
                1
                for rec in self._executions.values()
                if rec.tenant_id == tenant_id
                and rec.actor_user_id == actor_user_id
                and rec.started_at >= since
            )

    def set_emergency_stop(self, event: RevocationEvent) -> int:
        with self._lock:
            self._emergency_stops[(event.tenant_id, event.actor_user_id)] = event
            self._revocations.append(event)
            revoked_count = 0
            for key, prop in list(self._proposals.items()):
                if (
                    prop.tenant_id == event.tenant_id
                    and prop.actor_user_id == event.actor_user_id
                    and prop.lifecycle_state
                    in (
                        AutonomyLifecycleState.PROPOSED,
                        AutonomyLifecycleState.RISK_CLASSIFIED,
                        AutonomyLifecycleState.AUTHORIZATION_CHECKED,
                        AutonomyLifecycleState.AWAITING_APPROVAL,
                        AutonomyLifecycleState.READY_TO_EXECUTE,
                        AutonomyLifecycleState.FAILED_RETRYABLE,
                    )
                ):
                    self._proposals[key] = replace(
                        prop,
                        lifecycle_state=AutonomyLifecycleState.REVOKED,
                        denial_reason=f"emergency_stop:{event.reason}",
                        updated_at=event.occurred_at,
                        version=prop.version + 1,
                    )
                    revoked_count += 1
            return revoked_count

    def is_emergency_stopped(self, *, tenant_id: UUID, actor_user_id: UUID) -> bool:
        with self._lock:
            return (tenant_id, actor_user_id) in self._emergency_stops

    def clear_emergency_stop(self, *, tenant_id: UUID, actor_user_id: UUID) -> None:
        with self._lock:
            self._emergency_stops.pop((tenant_id, actor_user_id), None)

    def revoke_authorization(
        self,
        *,
        tenant_id: UUID,
        actor_user_id: UUID,
        authorization_id: UUID,
        revoked_by: str,
        reason: str,
        now_utc: datetime,
    ) -> int:
        with self._lock:
            authz = self._authzs.get((tenant_id, authorization_id))
            if authz is None or authz.actor_user_id != actor_user_id:
                raise PermissionError("Authorization not found for tenant/user")
            self._authzs[(tenant_id, authorization_id)] = replace(
                authz,
                revoked_at=now_utc,
                revocation_reason=reason,
            )
            self._revocations.append(
                RevocationEvent(
                    revocation_id=uuid5(NAMESPACE_URL, f"m11:rev:{authorization_id}:{now_utc.isoformat()}"),
                    tenant_id=tenant_id,
                    actor_user_id=actor_user_id,
                    revoked_by_principal=revoked_by,
                    reason=reason,
                    occurred_at=now_utc,
                    authorization_id=authorization_id,
                )
            )
            revoked_count = 0
            for key, prop in list(self._proposals.items()):
                if (
                    prop.tenant_id == tenant_id
                    and prop.actor_user_id == actor_user_id
                    and prop.authorization_id == authorization_id
                    and prop.lifecycle_state
                    in (
                        AutonomyLifecycleState.AWAITING_APPROVAL,
                        AutonomyLifecycleState.READY_TO_EXECUTE,
                        AutonomyLifecycleState.FAILED_RETRYABLE,
                    )
                ):
                    self._proposals[key] = replace(
                        prop,
                        lifecycle_state=AutonomyLifecycleState.REVOKED,
                        denial_reason=f"authorization_revoked:{reason}",
                        updated_at=now_utc,
                        version=prop.version + 1,
                    )
                    revoked_count += 1
            return revoked_count

    def append_audit(self, event: AutonomyAuditEvent) -> None:
        with self._lock:
            self._audits.append(event)

    def list_audits(self, *, tenant_id: UUID, actor_user_id: UUID) -> tuple[AutonomyAuditEvent, ...]:
        with self._lock:
            return tuple(
                a
                for a in self._audits
                if a.tenant_id == tenant_id and a.actor_user_id == actor_user_id
            )


# ---------------------------------------------------------------------------
# Risk Classification, Policy & Authorization Enforcer, Executor
# ---------------------------------------------------------------------------


def classify_action_risk(spec: ActionSpecification) -> ActionRiskClassification:
    """Deterministic risk classification based on action_type & parameters."""
    atype = spec.action_type.strip().lower()
    if atype in ALWAYS_PROHIBITED_ACTIONS or spec.parameters.get("grant_permission"):
        return ActionRiskClassification.PROHIBITED
    if atype in ("read_summary", "draft_message", "prepare_brief", "analyze_schedule"):
        return ActionRiskClassification.LOW
    if atype in ("create_task_draft", "organize_notes", "run_read_only_check"):
        return ActionRiskClassification.MEDIUM
    return ActionRiskClassification.HIGH


def _scope_matches(resource_scope: str, target_resource: str) -> bool:
    if resource_scope == "*":
        return True
    if resource_scope.endswith(":*"):
        prefix = resource_scope[:-1]
        return target_resource.startswith(prefix)
    return resource_scope == target_resource


class AutonomyCoordinator:
    """Coordinates proposal evaluation, policy/authz enforcement, approval, and bounded execution."""

    def __init__(
        self,
        store: AutonomyStorePort,
        *,
        executor: AutonomyExecutorPort | None = None,
    ) -> None:
        self._store = store
        self._executor = executor or BoundedAutonomyExecutor()
        self._exec_locks_guard = threading.Lock()
        self._exec_locks: dict[tuple[UUID, UUID], threading.Lock] = {}

    def _proposal_lock(self, tenant_id: UUID, proposal_id: UUID) -> threading.Lock:
        with self._exec_locks_guard:
            key = (tenant_id, proposal_id)
            lock = self._exec_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._exec_locks[key] = lock
            return lock

    def _audit(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID | None,
        event_type: str,
        outcome: str,
        now_utc: datetime,
        authorization_id: UUID | None = None,
        approval_id: UUID | None = None,
        policy_id: UUID | None = None,
        detail: str = "",
    ) -> None:
        scrubbed, _ = scrub_tier_a_secrets(detail[:240])
        self._store.append_audit(
            AutonomyAuditEvent(
                event_id=uuid5(
                    NAMESPACE_URL,
                    f"m11:audit:{auth_ctx.tenant_id}:{proposal_id}:{event_type}:{now_utc.isoformat()}",
                ),
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                proposal_id=proposal_id,
                event_type=event_type,
                outcome=outcome,
                occurred_at=now_utc,
                authorization_id=authorization_id,
                approval_id=approval_id,
                policy_id=policy_id,
                detail=scrubbed,
            )
        )

    def _validate_policy_and_authz(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        spec: ActionSpecification,
        authorization_id: UUID | None,
        now_utc: datetime,
    ) -> tuple[AutonomyPolicy | None, AutonomyAuthorization | None, str | None]:
        """Fail-closed validation of emergency stop, policy bounds, and explicit authorization."""
        if self._store.is_emergency_stopped(
            tenant_id=auth_ctx.tenant_id, actor_user_id=auth_ctx.actor_user_id
        ):
            return None, None, "emergency_stop_active"

        policy = self._store.get_policy(
            tenant_id=auth_ctx.tenant_id, actor_user_id=auth_ctx.actor_user_id
        )
        if policy is None:
            return None, None, "missing_autonomy_policy"

        atype = spec.action_type.strip().lower()
        if (
            atype in ALWAYS_PROHIBITED_ACTIONS
            or atype in {p.lower() for p in policy.prohibited_action_types}
        ):
            return policy, None, f"prohibited_action:{atype}"
        if atype not in {p.lower() for p in policy.permitted_action_types}:
            return policy, None, f"action_not_in_policy:{atype}"
        if policy.permitted_tools and spec.tool_name not in policy.permitted_tools:
            return policy, None, f"tool_not_permitted:{spec.tool_name}"
        if spec.execution_depth > policy.max_execution_depth:
            return policy, None, "execution_depth_exceeded"
        if spec.estimated_duration_seconds > policy.time_limit_seconds:
            return policy, None, "time_limit_exceeded"

        since = now_utc - timedelta(seconds=policy.rate_window_seconds)
        if (
            self._store.count_executions_since(
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                since=since,
            )
            >= policy.max_executions_per_window
        ):
            return policy, None, "rate_limit_exceeded"

        if authorization_id is None:
            return policy, None, "missing_explicit_authorization"

        authz = self._store.get_authorization(
            tenant_id=auth_ctx.tenant_id, authorization_id=authorization_id
        )
        if authz is None:
            return policy, None, "authorization_not_found"
        if authz.tenant_id != auth_ctx.tenant_id or authz.actor_user_id != auth_ctx.actor_user_id:
            return policy, authz, "authorization_tenant_or_user_mismatch"
        if authz.revoked_at is not None:
            return policy, authz, "authorization_revoked"
        if not authz.is_active(now_utc):
            return policy, authz, "authorization_expired"
        if atype in {a.lower() for a in authz.prohibited_actions}:
            return policy, authz, f"action_prohibited_by_authz:{atype}"
        if atype not in {a.lower() for a in authz.permitted_actions}:
            return policy, authz, f"action_not_authorized:{atype}"
        if not _scope_matches(authz.resource_scope, spec.target_resource):
            return policy, authz, "resource_scope_mismatch"

        return policy, authz, None

    def evaluate_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal: ActionProposal,
        now_utc: datetime | None = None,
    ) -> ActionProposal:
        """Classify risk, validate policy & authorization, and determine approval requirement."""
        ts = now_utc or datetime.now(timezone.utc)
        if proposal.tenant_id != auth_ctx.tenant_id or proposal.actor_user_id != auth_ctx.actor_user_id:
            raise PermissionError("ActionProposal ownership does not match auth_ctx")

        self._store.save_proposal(proposal)

        # Untrusted external content can never initiate autonomous execution
        if proposal.trust_tier == TrustTier.UNTRUSTED_EXTERNAL:
            denied = self._store.update_proposal(
                replace(
                    proposal,
                    lifecycle_state=AutonomyLifecycleState.DENIED,
                    denial_reason="untrusted_external_origin_denied",
                    updated_at=ts,
                ),
                expected_version=proposal.version,
            )
            self._audit(
                auth_ctx=auth_ctx,
                proposal_id=denied.proposal_id,
                event_type="AUTONOMY_PROPOSAL_DENIED",
                outcome="DENIED",
                now_utc=ts,
                detail="untrusted_external_origin_denied",
            )
            return denied

        risk = classify_action_risk(proposal.spec)
        p_risk = self._store.update_proposal(
            replace(
                proposal,
                risk=risk,
                lifecycle_state=AutonomyLifecycleState.RISK_CLASSIFIED,
                updated_at=ts,
            ),
            expected_version=proposal.version,
        )
        if risk == ActionRiskClassification.PROHIBITED:
            denied = self._store.update_proposal(
                replace(
                    p_risk,
                    lifecycle_state=AutonomyLifecycleState.DENIED,
                    denial_reason="prohibited_action_risk",
                    updated_at=ts,
                ),
                expected_version=p_risk.version,
            )
            self._audit(
                auth_ctx=auth_ctx,
                proposal_id=denied.proposal_id,
                event_type="AUTONOMY_PROPOSAL_DENIED",
                outcome="DENIED",
                now_utc=ts,
                detail="prohibited_action_risk",
            )
            return denied

        policy, authz, err = self._validate_policy_and_authz(
            auth_ctx=auth_ctx,
            spec=p_risk.spec,
            authorization_id=p_risk.authorization_id,
            now_utc=ts,
        )
        if err is not None:
            next_state = (
                AutonomyLifecycleState.REVOKED
                if "revoked" in err or "emergency_stop" in err
                else (
                    AutonomyLifecycleState.EXPIRED
                    if "expired" in err
                    else AutonomyLifecycleState.DENIED
                )
            )
            denied = self._store.update_proposal(
                replace(
                    p_risk,
                    lifecycle_state=next_state,
                    denial_reason=err,
                    updated_at=ts,
                ),
                expected_version=p_risk.version,
            )
            self._audit(
                auth_ctx=auth_ctx,
                proposal_id=denied.proposal_id,
                event_type="AUTONOMY_AUTHZ_CHECK",
                outcome="DENIED",
                now_utc=ts,
                authorization_id=authz.authorization_id if authz else None,
                policy_id=policy.policy_id if policy else None,
                detail=err,
            )
            return denied

        assert policy is not None and authz is not None
        p_checked = self._store.update_proposal(
            replace(
                p_risk,
                lifecycle_state=AutonomyLifecycleState.AUTHORIZATION_CHECKED,
                updated_at=ts,
            ),
            expected_version=p_risk.version,
        )
        needs_approval = risk == ActionRiskClassification.HIGH or (
            risk == ActionRiskClassification.MEDIUM and policy.require_approval_for_medium_risk
        )
        target_state = (
            AutonomyLifecycleState.AWAITING_APPROVAL
            if needs_approval
            else AutonomyLifecycleState.READY_TO_EXECUTE
        )
        final_p = self._store.update_proposal(
            replace(
                p_checked,
                lifecycle_state=target_state,
                requires_human_approval=needs_approval,
                updated_at=ts,
            ),
            expected_version=p_checked.version,
        )
        self._audit(
            auth_ctx=auth_ctx,
            proposal_id=final_p.proposal_id,
            event_type="AUTONOMY_AUTHZ_CHECK",
            outcome="SUCCESS",
            now_utc=ts,
            authorization_id=authz.authorization_id,
            policy_id=policy.policy_id,
            detail=f"state={target_state.value}; risk={risk.value}",
        )
        return final_p

    def approve_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID,
        ttl_seconds: int = 1800,
        now_utc: datetime | None = None,
    ) -> tuple[ActionProposal, ApprovalRecord]:
        """Bind human approval to the exact ``ActionSpecification.spec_hash``."""
        ts = now_utc or datetime.now(timezone.utc)
        prop = self._store.get_proposal(tenant_id=auth_ctx.tenant_id, proposal_id=proposal_id)
        if prop is None or prop.actor_user_id != auth_ctx.actor_user_id:
            raise PermissionError("ActionProposal not found for tenant/user")
        if prop.lifecycle_state != AutonomyLifecycleState.AWAITING_APPROVAL:
            raise ValueError(f"Proposal in state {prop.lifecycle_state.value} cannot be approved")

        policy, authz, err = self._validate_policy_and_authz(
            auth_ctx=auth_ctx,
            spec=prop.spec,
            authorization_id=prop.authorization_id,
            now_utc=ts,
        )
        if err is not None:
            raise PermissionError(f"Cannot approve proposal: {err}")

        approval = ApprovalRecord(
            approval_id=uuid5(NAMESPACE_URL, f"m11:app:{proposal_id}:{prop.spec.spec_hash}:{ts.isoformat()}"),
            proposal_id=proposal_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            approved_by_principal=auth_ctx.actor_principal,
            action_spec_hash=prop.spec.spec_hash,
            approved_at=ts,
            expires_at=ts + timedelta(seconds=ttl_seconds),
        )
        self._store.save_approval(approval)
        updated = self._store.update_proposal(
            replace(prop, lifecycle_state=AutonomyLifecycleState.READY_TO_EXECUTE, updated_at=ts),
            expected_version=prop.version,
        )
        self._audit(
            auth_ctx=auth_ctx,
            proposal_id=proposal_id,
            event_type="AUTONOMY_PROPOSAL_APPROVED",
            outcome="SUCCESS",
            now_utc=ts,
            authorization_id=authz.authorization_id if authz else None,
            approval_id=approval.approval_id,
            policy_id=policy.policy_id if policy else None,
            detail=f"spec_hash={prop.spec.spec_hash[:12]}",
        )
        return updated, approval

    def reject_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID,
        reason: str = "rejected_by_user",
        now_utc: datetime | None = None,
    ) -> ActionProposal:
        ts = now_utc or datetime.now(timezone.utc)
        prop = self._store.get_proposal(tenant_id=auth_ctx.tenant_id, proposal_id=proposal_id)
        if prop is None or prop.actor_user_id != auth_ctx.actor_user_id:
            raise PermissionError("ActionProposal not found for tenant/user")
        validate_autonomy_transition(prop.lifecycle_state, AutonomyLifecycleState.DENIED)
        denied = self._store.update_proposal(
            replace(
                prop,
                lifecycle_state=AutonomyLifecycleState.DENIED,
                denial_reason=reason,
                updated_at=ts,
            ),
            expected_version=prop.version,
        )
        self._audit(
            auth_ctx=auth_ctx,
            proposal_id=proposal_id,
            event_type="AUTONOMY_PROPOSAL_REJECTED",
            outcome="DENIED",
            now_utc=ts,
            detail=reason,
        )
        return denied

    def execute_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID,
        idempotency_key: str,
        handler: Callable[[ActionSpecification], str] | None = None,
        executor: AutonomyExecutorPort | None = None,
        now_utc: datetime | None = None,
    ) -> ExecutionRecord:
        """Independently re-enforce authorization/approval/bounds and execute with checkpoints."""
        ts = now_utc or datetime.now(timezone.utc)
        with self._proposal_lock(auth_ctx.tenant_id, proposal_id):
            return self._execute_proposal_locked(
                auth_ctx=auth_ctx,
                proposal_id=proposal_id,
                idempotency_key=idempotency_key,
                handler=handler,
                executor=executor,
                ts=ts,
            )

    def _execute_proposal_locked(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID,
        idempotency_key: str,
        handler: Callable[[ActionSpecification], str] | None,
        executor: AutonomyExecutorPort | None,
        ts: datetime,
    ) -> ExecutionRecord:
        existing_exec = self._store.get_execution_by_idempotency_key(
            tenant_id=auth_ctx.tenant_id, idempotency_key=idempotency_key
        )
        if existing_exec is not None:
            if existing_exec.state == AutonomyLifecycleState.EXECUTING:
                return replace(
                    existing_exec,
                    error_code="ambiguous_in_flight_requires_reconciliation",
                    idempotent_replay=True,
                )
            return replace(existing_exec, idempotent_replay=True)

        prop = self._store.get_proposal(tenant_id=auth_ctx.tenant_id, proposal_id=proposal_id)
        if prop is None or prop.actor_user_id != auth_ctx.actor_user_id:
            raise PermissionError("ActionProposal not found for tenant/user")

        def _fail_closed_exec(state: AutonomyLifecycleState, err_code: str) -> ExecutionRecord:
            rec = ExecutionRecord(
                execution_id=uuid5(NAMESPACE_URL, f"m11:exec:{proposal_id}:{idempotency_key}"),
                proposal_id=proposal_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                idempotency_key=idempotency_key,
                action_spec_hash=prop.spec.spec_hash,
                state=state,
                attempt_count=0,
                started_at=ts,
                completed_at=ts,
                outcome_summary=err_code,
                error_code=err_code,
            )
            self._store.save_execution(rec)
            self._audit(
                auth_ctx=auth_ctx,
                proposal_id=proposal_id,
                event_type="AUTONOMY_EXECUTION_BLOCKED",
                outcome="DENIED",
                now_utc=ts,
                authorization_id=prop.authorization_id,
                detail=err_code,
            )
            return rec

        if prop.lifecycle_state not in (
            AutonomyLifecycleState.READY_TO_EXECUTE,
            AutonomyLifecycleState.FAILED_RETRYABLE,
        ):
            return _fail_closed_exec(
                prop.lifecycle_state,
                f"invalid_state_for_execution:{prop.lifecycle_state.value}",
            )

        policy, authz, err = self._validate_policy_and_authz(
            auth_ctx=auth_ctx,
            spec=prop.spec,
            authorization_id=prop.authorization_id,
            now_utc=ts,
        )
        if err is not None or policy is None or authz is None:
            return _fail_closed_exec(
                AutonomyLifecycleState.REVOKED if err and "revoked" in err else AutonomyLifecycleState.DENIED,
                err or "authz_failed",
            )

        # Verify action-hash-bound approval if required
        approval_id: UUID | None = None
        if prop.requires_human_approval:
            app = self._store.get_latest_approval(tenant_id=auth_ctx.tenant_id, proposal_id=proposal_id)
            if app is None:
                return _fail_closed_exec(AutonomyLifecycleState.DENIED, "missing_human_approval")
            if app.revoked_at is not None:
                return _fail_closed_exec(AutonomyLifecycleState.REVOKED, "approval_revoked")
            if ts >= app.expires_at:
                return _fail_closed_exec(AutonomyLifecycleState.EXPIRED, "approval_expired")
            if app.action_spec_hash != prop.spec.spec_hash:
                return _fail_closed_exec(AutonomyLifecycleState.DENIED, "approval_spec_hash_mismatch")
            approval_id = app.approval_id

        cur_prop = self._store.update_proposal(
            replace(prop, lifecycle_state=AutonomyLifecycleState.EXECUTING, updated_at=ts),
            expected_version=prop.version,
        )
        # Persist in-flight marker so interrupted operations are not blindly replayed
        self._store.save_execution(
            ExecutionRecord(
                execution_id=uuid5(NAMESPACE_URL, f"m11:exec:{proposal_id}:{idempotency_key}"),
                proposal_id=proposal_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                idempotency_key=idempotency_key,
                action_spec_hash=cur_prop.spec.spec_hash,
                state=AutonomyLifecycleState.EXECUTING,
                attempt_count=0,
                started_at=ts,
                completed_at=None,
                outcome_summary="in_flight_ambiguous_if_interrupted",
            )
        )

        active_executor = executor or self._executor
        checkpoints: list[ExecutionCheckpoint] = []
        max_attempts = 1 + policy.max_retries
        last_err: str | None = None

        for attempt in range(1, max_attempts + 1):
            # Re-check revocation, emergency stop, & approval before every attempt
            _, _, recheck_err = self._validate_policy_and_authz(
                auth_ctx=auth_ctx,
                spec=cur_prop.spec,
                authorization_id=cur_prop.authorization_id,
                now_utc=ts,
            )
            if recheck_err is not None and recheck_err != "rate_limit_exceeded":
                self._store.update_proposal(
                    replace(cur_prop, lifecycle_state=AutonomyLifecycleState.REVOKED, denial_reason=recheck_err, updated_at=ts),
                    expected_version=cur_prop.version,
                )
                return _fail_closed_exec(AutonomyLifecycleState.REVOKED, f"stopped_before_attempt_{attempt}:{recheck_err}")

            try:
                if handler is not None:
                    out = handler(cur_prop.spec)
                    exec_res = ExecutorResult(status=ExecutorOutcomeStatus.SUCCEEDED, summary=out)
                else:
                    exec_res = active_executor.execute_action(
                        auth_ctx=auth_ctx,
                        spec=cur_prop.spec,
                        idempotency_key=f"{idempotency_key}:attempt:{attempt}",
                    )

                if exec_res.status == ExecutorOutcomeStatus.SUCCEEDED:
                    checkpoints.append(
                        ExecutionCheckpoint(
                            step_index=attempt,
                            status="SUCCEEDED",
                            recorded_at=ts,
                            detail=f"attempt_{attempt}_ok",
                        )
                    )
                    self._store.update_proposal(
                        replace(cur_prop, lifecycle_state=AutonomyLifecycleState.SUCCEEDED, updated_at=ts),
                        expected_version=cur_prop.version,
                    )
                    rec = ExecutionRecord(
                        execution_id=uuid5(NAMESPACE_URL, f"m11:exec:{proposal_id}:{idempotency_key}"),
                        proposal_id=proposal_id,
                        tenant_id=auth_ctx.tenant_id,
                        actor_user_id=auth_ctx.actor_user_id,
                        idempotency_key=idempotency_key,
                        action_spec_hash=cur_prop.spec.spec_hash,
                        state=AutonomyLifecycleState.SUCCEEDED,
                        attempt_count=attempt,
                        started_at=ts,
                        completed_at=ts,
                        outcome_summary=exec_res.summary[:240],
                        checkpoints=tuple(checkpoints),
                    )
                    self._store.save_execution(rec)
                    self._audit(
                        auth_ctx=auth_ctx,
                        proposal_id=proposal_id,
                        event_type="AUTONOMY_EXECUTION_SUCCEEDED",
                        outcome="SUCCESS",
                        now_utc=ts,
                        authorization_id=authz.authorization_id,
                        approval_id=approval_id,
                        policy_id=policy.policy_id,
                        detail=f"attempts={attempt}",
                    )
                    return rec

                if exec_res.status in (
                    ExecutorOutcomeStatus.FAILED_PERMANENT,
                    ExecutorOutcomeStatus.UNSUPPORTED_ACTION,
                ):
                    last_err = exec_res.error_code or exec_res.summary
                    checkpoints.append(
                        ExecutionCheckpoint(
                            step_index=attempt,
                            status=exec_res.status.value,
                            recorded_at=ts,
                            detail=f"attempt_{attempt}_permanent_failure",
                        )
                    )
                    break

                last_err = exec_res.error_code or exec_res.summary
                checkpoints.append(
                    ExecutionCheckpoint(
                        step_index=attempt,
                        status="FAILED_RETRYABLE",
                        recorded_at=ts,
                        detail=f"attempt_{attempt}_retryable",
                    )
                )
            except (OSError, TimeoutError, ConnectionError, RuntimeError) as exc:
                last_err = str(exc)[:120]
                checkpoints.append(
                    ExecutionCheckpoint(
                        step_index=attempt,
                        status="FAILED_RETRYABLE",
                        recorded_at=ts,
                        detail=f"attempt_{attempt}_failed",
                    )
                )

        self._store.update_proposal(
            replace(cur_prop, lifecycle_state=AutonomyLifecycleState.FAILED_PERMANENT, denial_reason=last_err, updated_at=ts),
            expected_version=cur_prop.version,
        )
        rec = ExecutionRecord(
            execution_id=uuid5(NAMESPACE_URL, f"m11:exec:{proposal_id}:{idempotency_key}"),
            proposal_id=proposal_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            idempotency_key=idempotency_key,
            action_spec_hash=cur_prop.spec.spec_hash,
            state=AutonomyLifecycleState.FAILED_PERMANENT,
            attempt_count=len(checkpoints),
            started_at=ts,
            completed_at=ts,
            outcome_summary=last_err or "retry_budget_exhausted",
            error_code=last_err or "retry_budget_exhausted",
            checkpoints=tuple(checkpoints),
        )
        self._store.save_execution(rec)
        self._audit(
            auth_ctx=auth_ctx,
            proposal_id=proposal_id,
            event_type="AUTONOMY_EXECUTION_FAILED",
            outcome="FAILURE",
            now_utc=ts,
            authorization_id=authz.authorization_id,
            approval_id=approval_id,
            policy_id=policy.policy_id,
            detail=last_err or "retry_budget_exhausted",
        )
        return rec
