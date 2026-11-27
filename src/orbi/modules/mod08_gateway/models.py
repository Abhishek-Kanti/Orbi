"""MOD-08: Domain models, receipt statuses, and adapter contracts."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import UUID


class ReceiptStatus(StrEnum):
    """Durable write-ahead states in ``orbi_app.step_execution_receipts``."""

    PREPARED = "PREPARED"
    DISPATCHING = "DISPATCHING"
    CONFIRMED_SUCCESS = "CONFIRMED_SUCCESS"
    CONFIRMED_FAILURE_SAFE_TO_RETRY = "CONFIRMED_FAILURE_SAFE_TO_RETRY"
    CONFIRMED_FAILURE_TERMINAL = "CONFIRMED_FAILURE_TERMINAL"
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"


class ReceiptKind(StrEnum):
    """Distinguishes governed action receipts from READ_ONLY verification probe receipts."""

    ACTION = "ACTION"
    VERIFICATION_PROBE = "VERIFICATION_PROBE"


DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK = 6
HARD_MAX_VERIFICATION_PROBES_PER_TASK = 6


class OutputProvenance(StrEnum):
    """Trust provenance attached to sanitized observations leaving MOD-08."""

    INTERNAL_TRUSTED = "internal_trusted"
    UNTRUSTED_EXTERNAL = "untrusted_external"


@dataclass(frozen=True)
class ToolCallIntent:
    """Structured tool invocation intent submitted to MOD-08."""

    tenant_id: UUID
    actor_user_id: UUID
    agent_id: str
    instance_id: str
    task_id: UUID
    execution_id: UUID
    logical_step_id: str
    tool_id: str
    arguments: Mapping[str, Any]
    target_resource: str
    worker_id: str
    claim_epoch: int
    correlation_id: UUID | None = None
    tool_version: str | None = None
    expected_task_version: int | None = None
    resume_token_id: UUID | None = None
    approval_id: UUID | None = None


@dataclass(frozen=True)
class ToolExecutionContext:
    """Gateway-validated context passed strictly to registered adapters/probes."""

    tenant_id: UUID
    actor_user_id: UUID
    agent_id: str
    instance_id: str
    task_id: UUID
    execution_id: UUID
    logical_step_id: str
    tool_id: str
    tool_version: str
    target_resource: str
    action_idempotency_key: str
    correlation_id: UUID


@dataclass(frozen=True)
class VerificationProbeIntent:
    """Structured READ_ONLY verification probe intent submitted to MOD-08."""

    tenant_id: UUID
    actor_user_id: UUID
    agent_id: str
    instance_id: str
    task_id: UUID
    execution_id: UUID
    parent_action_receipt_id: UUID
    logical_step_id: str
    probe_tool_id: str
    arguments: Mapping[str, Any]
    target_resource: str
    worker_id: str
    claim_epoch: int
    correlation_id: UUID | None = None
    probe_tool_version: str | None = None
    expected_task_version: int | None = None
    resume_token_id: UUID | None = None
    max_verification_probes_per_task: int = DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK


@dataclass(frozen=True)
class VerificationProbeBudgetUsage:
    """Task-scoped verification probe budget accounting snapshot."""

    task_id: UUID
    probes_used: int
    max_probes: int
    remaining: int


@dataclass(frozen=True)
class ToolExecutionResult:
    """Normalized Gateway outcome returned cleanly to callers."""

    receipt_id: UUID
    action_idempotency_key: str
    tool_id: str
    tool_version: str
    policy_version: int
    status: ReceiptStatus
    provenance: OutputProvenance
    output: dict[str, Any]
    provider_reference_id: str | None = None
    replayed_from_receipt: bool = False
    reconciled_via_probe: bool = False
    cancelled_after_external_commit: bool = False
    receipt_kind: ReceiptKind = ReceiptKind.ACTION
    parent_action_receipt_id: UUID | None = None


ToolAdapter = Callable[[ToolExecutionContext, Mapping[str, Any]], Mapping[str, Any]]
ReconciliationProbe = Callable[[ToolExecutionContext, Mapping[str, Any]], Mapping[str, Any]]
