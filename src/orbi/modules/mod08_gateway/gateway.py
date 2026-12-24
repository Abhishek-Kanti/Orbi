"""MOD-08: Non-bypassable Tool Execution Gateway enforcing Gates 1-8."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import jsonschema
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_context, log_event
from orbi.modules.mod03_tasks import TaskExecutionSnapshot, TaskStatePort, TaskStatus
from orbi.modules.mod07_tool_registry import (
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    parse_semver,
)
from orbi.modules.mod08_gateway.errors import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
    GatewayError,
    ImmutableRetryIdentityError,
    InvalidToolArgumentsError,
    InvalidVerificationProbeError,
    SafeRetryableToolError,
    StaleClaimEpochFencedError,
    TaskCancelledOrNotRunnableError,
    TaskNotRunnableError,
    TerminalToolError,
    ToolAdapterNotRegisteredError,
    UncertainExecutionEscalationError,
    UnknownOrDisabledToolError,
    VerificationProbeBudgetExceededError,
    VerificationProbeNotReadOnlyError,
)
from orbi.modules.mod08_gateway.models import (
    DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK,
    HARD_MAX_VERIFICATION_PROBES_PER_TASK,
    OutputProvenance,
    ReceiptKind,
    ReceiptStatus,
    ReconciliationProbe,
    ToolAdapter,
    ToolCallIntent,
    ToolExecutionContext,
    ToolExecutionResult,
    VerificationProbeBudgetUsage,
    VerificationProbeIntent,
)
from orbi.modules.mod08_gateway.sanitization import (
    DEFAULT_TOOL_OUTPUT_MAX_BYTES,
    DEFAULT_TOOL_OUTPUT_MAX_STRING_CHARS,
    build_audit_output_preview,
    enforce_tool_output_byte_cap,
    provenance_for_adapter,
    sanitize_tool_output,
)
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod15_audit import AuditOutcome, AuditService, VerificationAuditEventType
from orbi.security import (
    compute_approval_binding_digest,
    compute_canonical_arguments_hash,
    compute_step_action_idempotency_key,
    verify_approval_hmac,
)

_LOGGER = logging.getLogger("orbi.mod08_gateway")

_RECEIPT_COLUMNS = """
    receipt_id,
    tenant_id,
    task_id,
    execution_id,
    logical_step_id,
    tool_id,
    tool_version,
    canonical_arguments_hash,
    target_resource,
    approval_id,
    action_idempotency_key,
    external_idempotency_mode,
    reconciliation_probe_tool_id,
    status,
    policy_version,
    dispatched_claim_epoch,
    dispatched_at,
    provider_reference_id,
    sanitized_output,
    output_provenance,
    output_bytes,
    output_pruned_at,
    error_code,
    receipt_kind,
    parent_action_receipt_id,
    created_at,
    updated_at
"""


def _default_clock() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _coerce_secret(secret: bytes | str | None) -> bytes | None:
    if secret is None:
        return None
    raw = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
    return raw if raw else None


class _ConsumeRollbackError(Exception):
    """Internal sentinel used to roll back DISPATCHING if approval CAS fails."""


class ToolExecutionGateway:
    """Mandatory governed execution chokepoint between cognitive agents and adapters (AP-01)."""

    def __init__(
        self,
        *,
        pools: DatabasePools,
        tool_registry: ToolRegistry,
        authz_service: AuthorizationService,
        task_state: TaskStatePort,
        audit_service: AuditService,
        clock: Callable[[], datetime] | None = None,
        approval_hmac_secret: bytes | str | None = None,
        allow_sensitive_tool_execution: bool = False,
        max_verification_probes_per_task: int = DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK,
        tool_output_max_string_chars: int = DEFAULT_TOOL_OUTPUT_MAX_STRING_CHARS,
        tool_output_max_bytes: int = DEFAULT_TOOL_OUTPUT_MAX_BYTES,
        _v02_approval_execution_unlock_token: str | None = None,
    ) -> None:
        self._approval_hmac_secret = _coerce_secret(approval_hmac_secret)
        if allow_sensitive_tool_execution and self._approval_hmac_secret is None:
            raise ValueError(
                "allow_sensitive_tool_execution=True requires a non-empty approval_hmac_secret"
            )
        if (
            isinstance(max_verification_probes_per_task, bool)
            or not isinstance(max_verification_probes_per_task, int)
            or max_verification_probes_per_task < 0
            or max_verification_probes_per_task > HARD_MAX_VERIFICATION_PROBES_PER_TASK
        ):
            raise ValueError(
                "max_verification_probes_per_task must be an integer between 0 and "
                f"{HARD_MAX_VERIFICATION_PROBES_PER_TASK}"
            )
        self._pools = pools
        self._tool_registry = tool_registry
        self._authz_service = authz_service
        self._task_state = task_state
        self._audit_service = audit_service
        self._clock = clock or _default_clock
        self._allow_sensitive_tool_execution = bool(allow_sensitive_tool_execution)
        self._max_verification_probes_per_task = int(max_verification_probes_per_task)
        self._tool_output_max_string_chars = max(4096, int(tool_output_max_string_chars))
        self._tool_output_max_bytes = max(16384, int(tool_output_max_bytes))
        self._adapters: dict[str, ToolAdapter] = {}
        self._reconciliation_probes: dict[str, ReconciliationProbe] = {}
        self._preview_providers: dict[str, ToolAdapter] = {}

    def register_adapter(self, tool_id: str, adapter: ToolAdapter) -> None:
        """Bind a concrete execution adapter for a registered ``tool_id``."""
        cleaned = tool_id.strip()
        if not cleaned:
            raise ValueError("tool_id must not be empty")
        self._adapters[cleaned] = adapter

    def register_preview_provider(self, tool_id: str, provider: ToolAdapter) -> None:
        """Bind a read-only preview provider used before ADR-004 approval prompts."""
        cleaned = tool_id.strip()
        if not cleaned:
            raise ValueError("tool_id must not be empty")
        self._preview_providers[cleaned] = provider

    def has_preview_provider(self, tool_id: str) -> bool:
        """Return True if ``tool_id`` has a registered preview-first approval provider."""
        return tool_id.strip() in self._preview_providers

    def prepare_approval_preview(self, intent: ToolCallIntent) -> dict[str, Any] | None:
        """Authorize and generate a zero-side-effect preview + target-bound arguments before approval."""
        provider = self._preview_providers.get(intent.tool_id)
        if provider is None:
            return None

        now = _as_utc(self._clock())
        correlation_id = intent.correlation_id or uuid4()
        tool = self._tool_registry.get_tool_definition(
            intent.tool_id,
            version=intent.tool_version,
            include_disabled=False,
        )
        if tool is None:
            raise UnknownOrDisabledToolError(
                f"Tool {intent.tool_id!r} (version={intent.tool_version!r}) is unknown or disabled"
            )
        try:
            canonical_target_resource = format_ref("resource", intent.target_resource)
            tool.validate_arguments(intent.arguments)
        except (ValueError, TypeError, jsonschema.ValidationError) as exc:
            raise InvalidToolArgumentsError(
                f"Invalid arguments or target_resource for {tool.tool_id}: {exc}"
            ) from exc

        pre_snapshot = self._task_state.get_task_snapshot(intent.task_id)
        self._validate_task_snapshot(
            intent=intent,
            correlation_id=correlation_id,
            snapshot=pre_snapshot,
            now=now,
        )

        authz_result = self._authz_service.authorize_tool_execution(
            tenant_id=intent.tenant_id,
            user_id=intent.actor_user_id,
            agent_id=intent.agent_id,
            instance_id=intent.instance_id,
            tool=tool,
            target_resource_id=canonical_target_resource,
            correlation_id=correlation_id,
        )
        if not authz_result.allowed:
            if authz_result.failed_closed:
                raise AuthorizationUnavailableError(
                    f"OpenFGA failed closed for preview of {tool.tool_id}: {authz_result.reason}"
                )
            raise AuthorizationDeniedError(
                f"OpenFGA denied preview of {tool.tool_id} on {canonical_target_resource}: "
                f"{authz_result.failed_checks}"
            )

        ctx = ToolExecutionContext(
            tenant_id=intent.tenant_id,
            actor_user_id=intent.actor_user_id,
            agent_id=intent.agent_id,
            instance_id=intent.instance_id,
            task_id=intent.task_id,
            execution_id=intent.execution_id,
            logical_step_id=f"{intent.logical_step_id}:preview",
            tool_id=tool.tool_id,
            tool_version=tool.tool_version,
            target_resource=canonical_target_resource,
            action_idempotency_key=f"preview:{intent.task_id}:{intent.execution_id}:{intent.logical_step_id}",
            correlation_id=correlation_id,
        )
        result = provider(ctx, dict(intent.arguments))
        if not isinstance(result, Mapping) or not isinstance(result.get("preview"), Mapping):
            raise TerminalToolError(
                f"Preview provider for {tool.tool_id} returned malformed preview payload",
                error_code="PREVIEW_INVALID_RESPONSE",
            )
        bound_args = dict(result.get("bound_arguments") or intent.arguments)
        try:
            tool.validate_arguments(bound_args)
        except (ValueError, TypeError, jsonschema.ValidationError) as exc:
            raise InvalidToolArgumentsError(
                f"Preview bound_arguments failed schema validation for {tool.tool_id}: {exc}"
            ) from exc

        preview_dict = dict(result["preview"])
        self._audit(
            intent=intent,
            correlation_id=correlation_id,
            event_type="gateway.tool.preview_prepared",
            outcome=AuditOutcome.SUCCESS,
            actor=intent.worker_id,
            details={
                "tool_id": tool.tool_id,
                "tool_version": tool.tool_version,
                "operation": preview_dict.get("operation"),
                "target_fingerprint": preview_dict.get("target_fingerprint"),
            },
        )
        return {"preview": preview_dict, "bound_arguments": bound_args}

    def register_reconciliation_probe(
        self,
        probe_tool_id: str,
        probe: ReconciliationProbe,
    ) -> None:
        """Bind a read-only reconciliation probe used for ``RECONCILABLE_READ_PROBE`` recovery."""
        cleaned = probe_tool_id.strip()
        if not cleaned:
            raise ValueError("probe_tool_id must not be empty")
        self._reconciliation_probes[cleaned] = probe

    def get_receipt(self, receipt_id: UUID) -> dict[str, Any] | None:
        """Fetch a single receipt record by primary key."""
        with self._pools.app_connection() as conn:
            return conn.execute(
                f"""
                SELECT {_RECEIPT_COLUMNS}
                FROM orbi_app.step_execution_receipts
                WHERE receipt_id = %s
                """,
                (receipt_id,),
            ).fetchone()

    def get_receipt_by_step(
        self,
        task_id: UUID,
        execution_id: UUID,
        logical_step_id: str,
    ) -> dict[str, Any] | None:
        """Fetch the durable receipt for ``(task_id, execution_id, logical_step_id)``."""
        with self._pools.app_connection() as conn:
            return conn.execute(
                f"""
                SELECT {_RECEIPT_COLUMNS}
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND execution_id = %s AND logical_step_id = %s
                """,
                (task_id, execution_id, logical_step_id),
            ).fetchone()

    def get_task_verification_probe_usage(
        self,
        task_id: UUID,
        *,
        max_probes_override: int | None = None,
    ) -> VerificationProbeBudgetUsage:
        """Return persisted task-scoped verification probe budget usage across all executions."""
        effective_max = self._max_verification_probes_per_task
        if max_probes_override is not None:
            if (
                isinstance(max_probes_override, bool)
                or not isinstance(max_probes_override, int)
                or max_probes_override < 0
                or max_probes_override > HARD_MAX_VERIFICATION_PROBES_PER_TASK
            ):
                raise ValueError(
                    "max_probes_override must be an integer between 0 and "
                    f"{HARD_MAX_VERIFICATION_PROBES_PER_TASK}"
                )
            effective_max = min(effective_max, max_probes_override)
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS probe_count
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND receipt_kind = 'VERIFICATION_PROBE'
                """,
                (task_id,),
            ).fetchone()
        used = int(row["probe_count"]) if row is not None else 0
        return VerificationProbeBudgetUsage(
            task_id=task_id,
            probes_used=used,
            max_probes=effective_max,
            remaining=max(0, effective_max - used),
        )

    def _audit(
        self,
        *,
        intent: ToolCallIntent,
        correlation_id: UUID,
        event_type: str,
        outcome: AuditOutcome,
        actor: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        self._audit_service.record_event(
            correlation_id=correlation_id,
            tenant_id=intent.tenant_id,
            task_id=intent.task_id,
            event_type=event_type,
            actor=actor or f"user:{intent.actor_user_id}",
            outcome=outcome,
            details=details or {},
        )

    def _validate_task_snapshot(
        self,
        *,
        intent: ToolCallIntent,
        correlation_id: UUID,
        snapshot: TaskExecutionSnapshot | None,
        now: datetime,
    ) -> TaskExecutionSnapshot:
        if snapshot is None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.task.not_found",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={"tool_id": intent.tool_id},
            )
            raise TaskNotRunnableError(f"Task {intent.task_id} not found")

        if snapshot.tenant_id != intent.tenant_id or snapshot.execution_id != intent.execution_id:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.task.identity_mismatch",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "expected_tenant_id": str(snapshot.tenant_id),
                    "expected_execution_id": str(snapshot.execution_id),
                    "intent_tenant_id": str(intent.tenant_id),
                    "intent_execution_id": str(intent.execution_id),
                },
            )
            raise TaskNotRunnableError("Task tenant_id or execution_id mismatch")

        lease_valid = (
            snapshot.lease_expires_at is not None
            and _as_utc(snapshot.lease_expires_at) > now
        )
        if (
            snapshot.claim_epoch != intent.claim_epoch
            or snapshot.claimed_by_worker_id != intent.worker_id
            or not lease_valid
        ):
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="STALE_CLAIM_EPOCH_FENCED",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "worker_claim_epoch": intent.claim_epoch,
                    "authoritative_claim_epoch": snapshot.claim_epoch,
                    "authoritative_worker": snapshot.claimed_by_worker_id,
                    "lease_valid": lease_valid,
                    "tool_id": intent.tool_id,
                },
            )
            raise StaleClaimEpochFencedError(
                f"Worker {intent.worker_id!r} (epoch={intent.claim_epoch}) fenced by "
                f"authoritative claim_epoch={snapshot.claim_epoch}, lease_valid={lease_valid}"
            )

        if (
            intent.resume_token_id is not None
            and snapshot.resume_token_id != intent.resume_token_id
        ):
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="STALE_CLAIM_EPOCH_FENCED",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={"reason": "resume_token_mismatch", "tool_id": intent.tool_id},
            )
            raise StaleClaimEpochFencedError("resume_token_id mismatch")

        if (
            intent.expected_task_version is not None
            and snapshot.task_version != intent.expected_task_version
        ):
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="PRE_DISPATCH_TASK_VERSION_MISMATCH",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "expected_task_version": intent.expected_task_version,
                    "authoritative_task_version": snapshot.task_version,
                },
            )
            raise TaskNotRunnableError(
                f"Task version mismatch: expected {intent.expected_task_version}, "
                f"actual {snapshot.task_version}"
            )

        if snapshot.cancellation_requested or snapshot.status != TaskStatus.RUNNING:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="PRE_DISPATCH_CANCELLED_ABORT",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "status": snapshot.status.value,
                    "cancellation_requested": snapshot.cancellation_requested,
                    "tool_id": intent.tool_id,
                },
            )
            raise TaskCancelledOrNotRunnableError(
                f"Pre-dispatch abort: status={snapshot.status.value}, "
                f"cancellation_requested={snapshot.cancellation_requested}"
            )

        if snapshot.expires_at is not None and _as_utc(snapshot.expires_at) <= now:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="PRE_DISPATCH_TASK_EXPIRED",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={"tool_id": intent.tool_id},
            )
            raise TaskNotRunnableError("Task deadline expires_at has elapsed")

        return snapshot

    def _update_receipt_status(
        self,
        receipt_id: UUID,
        status: ReceiptStatus,
        *,
        error_code: str | None = None,
        provider_reference_id: str | None = None,
        sanitized_output: dict[str, Any] | None = None,
        output_provenance: OutputProvenance | None = None,
        output_bytes: int | None = None,
    ) -> None:
        with self._pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.step_execution_receipts
                SET status = %(status)s,
                    error_code = %(error_code)s,
                    provider_reference_id = COALESCE(%(provider_reference_id)s, provider_reference_id),
                    sanitized_output = COALESCE(%(sanitized_output)s, sanitized_output),
                    output_provenance = COALESCE(%(output_provenance)s, output_provenance),
                    output_bytes = COALESCE(%(output_bytes)s, output_bytes),
                    updated_at = now()
                WHERE receipt_id = %(receipt_id)s
                """,
                {
                    "receipt_id": receipt_id,
                    "status": status.value,
                    "error_code": error_code,
                    "provider_reference_id": provider_reference_id,
                    "sanitized_output": (
                        Jsonb(sanitized_output) if sanitized_output is not None else None
                    ),
                    "output_provenance": (
                        output_provenance.value if output_provenance is not None else None
                    ),
                    "output_bytes": output_bytes,
                },
            )

    def prune_expired_tool_outputs(
        self,
        *,
        retention_days: int,
        batch_size: int = 200,
        now: datetime | None = None,
        tenant_id: UUID | None = None,
    ) -> int:
        """Prune aged ``sanitized_output`` payloads for terminal tasks while preserving receipts.

        Never deletes receipt rows and never modifies ``action_idempotency_key``, ``status``,
        ``tool_id``, ``logical_step_id``, or ``output_provenance``. Active/non-terminal tasks
        are never pruned.
        """
        if retention_days <= 0 or batch_size <= 0:
            return 0
        effective_now = _as_utc(now or self._clock())
        cutoff = effective_now - timedelta(days=int(retention_days))
        terminal_statuses = (
            TaskStatus.COMPLETED.value,
            TaskStatus.FAILED.value,
            TaskStatus.CANCELLED.value,
            TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT.value,
            TaskStatus.EXPIRED.value,
        )
        tenant_clause = "AND r.tenant_id = %(tenant_id)s" if tenant_id is not None else ""
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                WITH candidates AS (
                    SELECT
                        r.receipt_id,
                        COALESCE(r.output_bytes, octet_length(r.sanitized_output::text)) AS orig_bytes
                    FROM orbi_app.step_execution_receipts r
                    JOIN orbi_app.tasks t ON t.task_id = r.task_id
                    WHERE r.sanitized_output IS NOT NULL
                      AND r.output_pruned_at IS NULL
                      AND t.status = ANY(%(terminal_statuses)s)
                      AND LEAST(t.updated_at, r.created_at) <= %(cutoff)s
                      AND t.updated_at <= %(cutoff)s
                      {tenant_clause}
                    ORDER BY r.created_at ASC
                    LIMIT %(batch_size)s
                    FOR UPDATE OF r SKIP LOCKED
                )
                UPDATE orbi_app.step_execution_receipts r
                SET sanitized_output = jsonb_build_object(
                        '_pruned', true,
                        'pruned_at', %(pruned_at_iso)s::text,
                        'original_bytes', c.orig_bytes
                    ),
                    output_pruned_at = %(pruned_at)s,
                    updated_at = now()
                FROM candidates c
                WHERE r.receipt_id = c.receipt_id
                RETURNING r.receipt_id
                """,
                {
                    "terminal_statuses": list(terminal_statuses),
                    "cutoff": cutoff,
                    "batch_size": int(batch_size),
                    "pruned_at": effective_now,
                    "pruned_at_iso": effective_now.isoformat(),
                    "tenant_id": tenant_id,
                },
            ).fetchall()
        pruned_count = len(rows)
        if pruned_count > 0:
            log_event(
                _LOGGER,
                logging.INFO,
                "gateway.tool_outputs.pruned",
                f"Pruned {pruned_count} expired terminal receipt tool outputs",
                module="MOD-08",
                metadata={
                    "pruned_count": pruned_count,
                    "retention_days": int(retention_days),
                    "cutoff": cutoff.isoformat(),
                },
            )
        return pruned_count

    def execute_tool_intent(self, intent: ToolCallIntent) -> ToolExecutionResult:
        """Execute a tool call strictly through MOD-08 Gates 1-8 (fail closed)."""
        return self._execute_with_logging(
            intent,
            receipt_kind=ReceiptKind.ACTION,
            parent_action_receipt_id=None,
            max_verification_probes=None,
        )

    def execute_verification_probe(
        self,
        intent: VerificationProbeIntent,
    ) -> ToolExecutionResult:
        """Execute a READ_ONLY verification probe linked to an existing action receipt (fail closed).

        Reuses MOD-08's authorization, schema validation, sanitization, receipt, and claim-epoch
        enforcement while strictly prohibiting non-READ_ONLY tools, never modifying or replaying the
        parent action receipt, and enforcing the task-scoped verification probe cap.
        """
        if (
            isinstance(intent.max_verification_probes_per_task, bool)
            or not isinstance(intent.max_verification_probes_per_task, int)
            or intent.max_verification_probes_per_task < 0
            or intent.max_verification_probes_per_task > HARD_MAX_VERIFICATION_PROBES_PER_TASK
        ):
            raise InvalidToolArgumentsError(
                "max_verification_probes_per_task must be an integer between 0 and "
                f"{HARD_MAX_VERIFICATION_PROBES_PER_TASK}"
            )
        effective_probe_cap = min(
            self._max_verification_probes_per_task,
            intent.max_verification_probes_per_task,
        )
        wrapped_intent = ToolCallIntent(
            tenant_id=intent.tenant_id,
            actor_user_id=intent.actor_user_id,
            agent_id=intent.agent_id,
            instance_id=intent.instance_id,
            task_id=intent.task_id,
            execution_id=intent.execution_id,
            logical_step_id=intent.logical_step_id,
            tool_id=intent.probe_tool_id,
            arguments=intent.arguments,
            target_resource=intent.target_resource,
            worker_id=intent.worker_id,
            claim_epoch=intent.claim_epoch,
            correlation_id=intent.correlation_id,
            tool_version=intent.probe_tool_version,
            expected_task_version=intent.expected_task_version,
            resume_token_id=intent.resume_token_id,
            approval_id=None,
        )
        return self._execute_with_logging(
            wrapped_intent,
            receipt_kind=ReceiptKind.VERIFICATION_PROBE,
            parent_action_receipt_id=intent.parent_action_receipt_id,
            max_verification_probes=effective_probe_cap,
        )

    def _execute_with_logging(
        self,
        intent: ToolCallIntent,
        *,
        receipt_kind: ReceiptKind,
        parent_action_receipt_id: UUID | None,
        max_verification_probes: int | None,
    ) -> ToolExecutionResult:
        correlation_id = intent.correlation_id or uuid4()
        started = time.monotonic()
        log_meta: dict[str, Any] = {
            "tool_id": intent.tool_id,
            "logical_step_id": intent.logical_step_id,
            "receipt_kind": receipt_kind.value,
            "argument_keys": sorted(str(k) for k in intent.arguments.keys()),
        }
        if parent_action_receipt_id is not None:
            log_meta["parent_action_receipt_id"] = str(parent_action_receipt_id)
        with log_context(correlation_id=correlation_id, task_id=intent.task_id):
            try:
                result = self._execute_tool_intent_core(
                    intent,
                    correlation_id=correlation_id,
                    log_meta=log_meta,
                    receipt_kind=receipt_kind,
                    parent_action_receipt_id=parent_action_receipt_id,
                    max_verification_probes=max_verification_probes,
                )
            except (
                UnknownOrDisabledToolError,
                InvalidToolArgumentsError,
                AuthorizationDeniedError,
                AuthorizationUnavailableError,
                ApprovalRequiredError,
                ApprovalInvalidatedError,
                StaleClaimEpochFencedError,
                TaskCancelledOrNotRunnableError,
                TaskNotRunnableError,
                ImmutableRetryIdentityError,
                ToolAdapterNotRegisteredError,
                VerificationProbeNotReadOnlyError,
                InvalidVerificationProbeError,
                VerificationProbeBudgetExceededError,
            ) as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "gateway.tool.blocked",
                    f"Blocked tool call {intent.tool_id!r} ({type(exc).__name__})",
                    module="MOD-08",
                    task_id=intent.task_id,
                    correlation_id=correlation_id,
                    duration_ms=(time.monotonic() - started) * 1000.0,
                    metadata={**log_meta, "error_type": type(exc).__name__},
                )
                raise
            except SafeRetryableToolError as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "gateway.tool.failed",
                    f"Tool call {intent.tool_id!r} failed safe-to-retry ({exc.error_code})",
                    module="MOD-08",
                    task_id=intent.task_id,
                    correlation_id=correlation_id,
                    duration_ms=(time.monotonic() - started) * 1000.0,
                    metadata={
                        **log_meta,
                        "error_type": type(exc).__name__,
                        "error_code": exc.error_code,
                        "retryable": True,
                    },
                )
                raise
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "gateway.tool.failed",
                    f"Tool call {intent.tool_id!r} failed ({type(exc).__name__})",
                    module="MOD-08",
                    task_id=intent.task_id,
                    correlation_id=correlation_id,
                    duration_ms=(time.monotonic() - started) * 1000.0,
                    metadata={
                        **log_meta,
                        "error_type": type(exc).__name__,
                        "error_code": getattr(exc, "error_code", None),
                    },
                    exc_info=True,
                )
                raise

            executed_event = (
                "gateway.verification_probe.executed"
                if receipt_kind == ReceiptKind.VERIFICATION_PROBE
                else "gateway.tool.executed"
            )
            log_event(
                _LOGGER,
                logging.INFO,
                executed_event,
                f"Executed governed tool {result.tool_id}",
                module="MOD-08",
                task_id=intent.task_id,
                correlation_id=correlation_id,
                duration_ms=(time.monotonic() - started) * 1000.0,
                metadata={
                    **log_meta,
                    "receipt_id": str(result.receipt_id),
                    "tool_version": result.tool_version,
                    "status": result.status.value,
                    "policy_version": result.policy_version,
                    "replayed": result.replayed_from_receipt,
                    "reconciled": result.reconciled_via_probe,
                },
            )
            return result

    def _validate_parent_action_receipt(
        self,
        *,
        intent: ToolCallIntent,
        resolved_probe_tool: ToolDefinition,
        parent_action_receipt_id: UUID,
        correlation_id: UUID,
    ) -> dict[str, Any]:
        """Read-only validation of the parent ACTION receipt and its pinned probe contract."""
        parent = self.get_receipt(parent_action_receipt_id)
        failure_reason: str | None = None
        if parent is None:
            failure_reason = "PARENT_RECEIPT_NOT_FOUND"
        elif parent["receipt_kind"] != ReceiptKind.ACTION.value:
            failure_reason = "PARENT_RECEIPT_NOT_ACTION"
        elif (
            parent["tenant_id"] != intent.tenant_id
            or parent["task_id"] != intent.task_id
            or parent["execution_id"] != intent.execution_id
        ):
            failure_reason = "PARENT_RECEIPT_IDENTITY_MISMATCH"
        elif parent["status"] != ReceiptStatus.CONFIRMED_SUCCESS.value:
            failure_reason = f"PARENT_RECEIPT_STATUS_{parent['status']}"
        else:
            parent_tool = self._tool_registry.get_tool_definition(
                parent["tool_id"],
                version=parent["tool_version"],
                include_disabled=True,
            )
            if (
                parent_tool is not None
                and parent_tool.verification_spec is not None
                and parent_tool.verification_spec.probe_tool_id is not None
            ):
                spec = parent_tool.verification_spec
                if (
                    resolved_probe_tool.tool_id != spec.probe_tool_id
                    or resolved_probe_tool.tool_version != spec.probe_tool_version
                ):
                    failure_reason = "PARENT_VERIFICATION_SPEC_MISMATCH"

        if failure_reason is not None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.verification_probe.invalid_parent_receipt",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "parent_action_receipt_id": str(parent_action_receipt_id),
                    "probe_tool_id": intent.tool_id,
                    "probe_tool_version": resolved_probe_tool.tool_version,
                    "reason": failure_reason,
                },
            )
            raise InvalidVerificationProbeError(
                f"Invalid parent_action_receipt_id {parent_action_receipt_id}: {failure_reason}"
            )
        assert parent is not None
        return parent

    def _execute_tool_intent_core(
        self,
        intent: ToolCallIntent,
        *,
        correlation_id: UUID,
        log_meta: dict[str, Any],
        receipt_kind: ReceiptKind = ReceiptKind.ACTION,
        parent_action_receipt_id: UUID | None = None,
        max_verification_probes: int | None = None,
    ) -> ToolExecutionResult:
        now = _as_utc(self._clock())

        if not intent.logical_step_id or not intent.logical_step_id.strip():
            raise InvalidToolArgumentsError("logical_step_id must not be empty")
        if not intent.worker_id or not intent.worker_id.strip():
            raise InvalidToolArgumentsError("worker_id must not be empty")

        is_verification_probe = receipt_kind == ReceiptKind.VERIFICATION_PROBE
        pinned_probe_version: str | None = intent.tool_version
        if is_verification_probe:
            if pinned_probe_version is None or not pinned_probe_version.strip():
                self._audit(
                    intent=intent,
                    correlation_id=correlation_id,
                    event_type="gateway.verification_probe.missing_version",
                    outcome=AuditOutcome.DENIED,
                    actor=intent.worker_id,
                    details={
                        "probe_tool_id": intent.tool_id,
                        "parent_action_receipt_id": (
                            str(parent_action_receipt_id) if parent_action_receipt_id else None
                        ),
                    },
                )
                raise InvalidVerificationProbeError(
                    "Verification probe execution requires an explicit pinned probe_tool_version"
                )
            pinned_probe_version = pinned_probe_version.strip()
            try:
                parse_semver(pinned_probe_version)
            except ValueError as exc:
                self._audit(
                    intent=intent,
                    correlation_id=correlation_id,
                    event_type="gateway.verification_probe.invalid_version",
                    outcome=AuditOutcome.DENIED,
                    actor=intent.worker_id,
                    details={
                        "probe_tool_id": intent.tool_id,
                        "probe_tool_version": pinned_probe_version,
                    },
                )
                raise InvalidVerificationProbeError(
                    f"Invalid verification probe_tool_version {pinned_probe_version!r}: {exc}"
                ) from exc

        # Gate 1: Existence & Schema validation against MOD-07
        tool: ToolDefinition | None = self._tool_registry.get_tool_definition(
            intent.tool_id,
            version=pinned_probe_version if is_verification_probe else intent.tool_version,
            include_disabled=False,
        )
        if tool is None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.tool.unknown_or_disabled",
                outcome=AuditOutcome.DENIED,
                details={
                    "tool_id": intent.tool_id,
                    "tool_version": pinned_probe_version if is_verification_probe else intent.tool_version,
                },
            )
            raise UnknownOrDisabledToolError(
                f"Tool {intent.tool_id!r} (version={intent.tool_version!r}) is unknown or disabled"
            )
        log_meta["tool_version"] = tool.tool_version
        log_meta["sensitivity_tier"] = tool.sensitivity_tier.value

        if is_verification_probe and tool.sensitivity_tier != SensitivityTier.READ_ONLY:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.verification_probe.non_readonly_blocked",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "tool_id": tool.tool_id,
                    "tool_version": tool.tool_version,
                    "sensitivity_tier": tool.sensitivity_tier.value,
                    "parent_action_receipt_id": (
                        str(parent_action_receipt_id) if parent_action_receipt_id else None
                    ),
                },
            )
            raise VerificationProbeNotReadOnlyError(
                f"Verification probe path only permits READ_ONLY tools; "
                f"{tool.tool_id!r} has sensitivity_tier={tool.sensitivity_tier.value}"
            )

        try:
            canonical_target_resource = format_ref("resource", intent.target_resource)
            tool.validate_arguments(intent.arguments)
        except (ValueError, TypeError, jsonschema.ValidationError) as exc:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.tool.invalid_arguments",
                outcome=AuditOutcome.DENIED,
                details={
                    "tool_id": tool.tool_id,
                    "tool_version": tool.tool_version,
                    "error": str(exc),
                },
            )
            raise InvalidToolArgumentsError(
                f"Invalid arguments or target_resource for {tool.tool_id}: {exc}"
            ) from exc

        # Gate 1.5: Pre-receipt task state, cancellation, and claim_epoch fence
        pre_snapshot = self._task_state.get_task_snapshot(intent.task_id)
        self._validate_task_snapshot(
            intent=intent,
            correlation_id=correlation_id,
            snapshot=pre_snapshot,
            now=now,
        )

        if is_verification_probe:
            if parent_action_receipt_id is None:
                raise InvalidVerificationProbeError(
                    "Verification probe requires a parent_action_receipt_id"
                )
            self._validate_parent_action_receipt(
                intent=intent,
                resolved_probe_tool=tool,
                parent_action_receipt_id=parent_action_receipt_id,
                correlation_id=correlation_id,
            )

        # Gate 3: Stage-2 OpenFGA Authorization (fail closed on deny or unavailability)
        authz_result = self._authz_service.authorize_tool_execution(
            tenant_id=intent.tenant_id,
            user_id=intent.actor_user_id,
            agent_id=intent.agent_id,
            instance_id=intent.instance_id,
            tool=tool,
            target_resource_id=canonical_target_resource,
            correlation_id=correlation_id,
        )
        if not authz_result.allowed:
            if authz_result.failed_closed:
                raise AuthorizationUnavailableError(
                    f"OpenFGA failed closed for {tool.tool_id}: {authz_result.reason}"
                )
            raise AuthorizationDeniedError(
                f"OpenFGA denied {tool.tool_id} on {canonical_target_resource}: "
                f"{authz_result.failed_checks}"
            )

        assert authz_result.policy_version is not None
        effective_policy_version = authz_result.policy_version

        # Gate 4: Sensitivity Gate & ADR-004 Cryptographic Approval Validation
        requires_approval = tool.sensitivity_tier in (
            SensitivityTier.SENSITIVE_WRITE,
            SensitivityTier.IRREVERSIBLE,
        )
        if requires_approval and (
            not self._allow_sensitive_tool_execution
            or intent.approval_id is None
            or self._approval_hmac_secret is None
        ):
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.sensitivity.approval_required_blocked",
                outcome=AuditOutcome.DENIED,
                details={
                    "tool_id": tool.tool_id,
                    "tool_version": tool.tool_version,
                    "sensitivity_tier": tool.sensitivity_tier.value,
                    "target_resource": canonical_target_resource,
                    "approval_id": str(intent.approval_id) if intent.approval_id else None,
                    "hmac_configured": self._approval_hmac_secret is not None,
                    "sensitive_execution_enabled": self._allow_sensitive_tool_execution,
                },
            )
            raise ApprovalRequiredError(
                f"Tool {tool.tool_id} ({tool.sensitivity_tier.value}) is blocked: "
                "sensitive/irreversible tool execution is disabled or lacks valid approval"
            )

        # Gate 2: Immutable Action Identity & Write-Ahead Receipt Lookup/Insert
        canonical_args_hash = compute_canonical_arguments_hash(
            intent.arguments,
            semantic_fields=tool.semantic_argument_fields,
            volatile_fields=tool.volatile_argument_fields,
        )
        action_key = compute_step_action_idempotency_key(
            tenant_id=intent.tenant_id,
            task_id=intent.task_id,
            execution_id=intent.execution_id,
            logical_step_id=intent.logical_step_id,
            tool_id=tool.tool_id,
            tool_version=tool.tool_version,
            canonical_arguments_hash=canonical_args_hash,
            target_resource=canonical_target_resource,
            approval_id=intent.approval_id,
        )

        with self._pools.app_connection() as conn:
            preview_receipt = conn.execute(
                f"""
                SELECT {_RECEIPT_COLUMNS}
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND execution_id = %s AND logical_step_id = %s
                """,
                (intent.task_id, intent.execution_id, intent.logical_step_id),
            ).fetchone()

        if requires_approval:
            preview_mismatch = preview_receipt is not None and (
                preview_receipt["tenant_id"] != intent.tenant_id
                or preview_receipt["tool_id"] != tool.tool_id
                or preview_receipt["tool_version"] != tool.tool_version
                or preview_receipt["canonical_arguments_hash"] != canonical_args_hash
                or preview_receipt["target_resource"] != canonical_target_resource
                or preview_receipt["approval_id"] != intent.approval_id
                or preview_receipt["action_idempotency_key"] != action_key
            )
            skip_approval_check = preview_mismatch or (
                preview_receipt is not None
                and preview_receipt["status"]
                in (
                    ReceiptStatus.CONFIRMED_SUCCESS.value,
                    ReceiptStatus.CONFIRMED_FAILURE_TERMINAL.value,
                )
            )
            if not skip_approval_check:
                self._verify_approval_binding(
                    intent=intent,
                    tool=tool,
                    canonical_args_hash=canonical_args_hash,
                    canonical_target_resource=canonical_target_resource,
                    effective_policy_version=effective_policy_version,
                    existing_receipt_id=(
                        preview_receipt["receipt_id"] if preview_receipt is not None else None
                    ),
                    now=now,
                    correlation_id=correlation_id,
                )

        provenance = provenance_for_adapter(tool.adapter_type)
        identity_violation_details: dict[str, Any] | None = None
        probe_budget_exceeded: tuple[int, int] | None = None
        existing_receipt: dict[str, Any] | None = None

        with self._pools.app_connection() as conn:
            existing_receipt = conn.execute(
                f"""
                SELECT {_RECEIPT_COLUMNS}
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND execution_id = %s AND logical_step_id = %s
                FOR UPDATE
                """,
                (intent.task_id, intent.execution_id, intent.logical_step_id),
            ).fetchone()

            if existing_receipt is not None:
                mismatch = (
                    existing_receipt["tenant_id"] != intent.tenant_id
                    or existing_receipt["tool_id"] != tool.tool_id
                    or existing_receipt["tool_version"] != tool.tool_version
                    or existing_receipt["canonical_arguments_hash"] != canonical_args_hash
                    or existing_receipt["target_resource"] != canonical_target_resource
                    or existing_receipt["approval_id"] != intent.approval_id
                    or existing_receipt["action_idempotency_key"] != action_key
                    or existing_receipt["receipt_kind"] != receipt_kind.value
                    or existing_receipt["parent_action_receipt_id"] != parent_action_receipt_id
                )
                if mismatch:
                    identity_violation_details = {
                        "receipt_id": str(existing_receipt["receipt_id"]),
                        "persisted_key": existing_receipt["action_idempotency_key"],
                        "attempted_key": action_key,
                        "persisted_tool": f"{existing_receipt['tool_id']}@{existing_receipt['tool_version']}",
                        "attempted_tool": f"{tool.tool_id}@{tool.tool_version}",
                        "persisted_receipt_kind": existing_receipt["receipt_kind"],
                        "attempted_receipt_kind": receipt_kind.value,
                    }
                elif existing_receipt["status"] == ReceiptStatus.DISPATCHING.value:
                    conn.execute(
                        """
                        UPDATE orbi_app.step_execution_receipts
                        SET status = %s, updated_at = now()
                        WHERE receipt_id = %s
                        """,
                        (ReceiptStatus.UNKNOWN_OUTCOME.value, existing_receipt["receipt_id"]),
                    )
                    existing_receipt["status"] = ReceiptStatus.UNKNOWN_OUTCOME.value
            else:
                if is_verification_probe:
                    effective_cap = (
                        self._max_verification_probes_per_task
                        if max_verification_probes is None
                        else min(self._max_verification_probes_per_task, max_verification_probes)
                    )
                    conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtext('orbi:probe_budget:' || %s))",
                        (str(intent.task_id),),
                    )
                    count_row = conn.execute(
                        """
                        SELECT COUNT(*) AS probe_count
                        FROM orbi_app.step_execution_receipts
                        WHERE task_id = %s AND receipt_kind = 'VERIFICATION_PROBE'
                        """,
                        (intent.task_id,),
                    ).fetchone()
                    probes_used = int(count_row["probe_count"]) if count_row is not None else 0
                    if probes_used >= effective_cap:
                        probe_budget_exceeded = (probes_used, effective_cap)

                if probe_budget_exceeded is None:
                    new_receipt_id = uuid4()
                    existing_receipt = conn.execute(
                        f"""
                        INSERT INTO orbi_app.step_execution_receipts (
                            receipt_id,
                            tenant_id,
                            task_id,
                            execution_id,
                            logical_step_id,
                            tool_id,
                            tool_version,
                            canonical_arguments_hash,
                            target_resource,
                            approval_id,
                            action_idempotency_key,
                            external_idempotency_mode,
                            reconciliation_probe_tool_id,
                            status,
                            policy_version,
                            receipt_kind,
                            parent_action_receipt_id
                        )
                        VALUES (
                            %(receipt_id)s,
                            %(tenant_id)s,
                            %(task_id)s,
                            %(execution_id)s,
                            %(logical_step_id)s,
                            %(tool_id)s,
                            %(tool_version)s,
                            %(canonical_arguments_hash)s,
                            %(target_resource)s,
                            %(approval_id)s,
                            %(action_idempotency_key)s,
                            %(external_idempotency_mode)s,
                            %(reconciliation_probe_tool_id)s,
                            %(status)s,
                            %(policy_version)s,
                            %(receipt_kind)s,
                            %(parent_action_receipt_id)s
                        )
                        RETURNING {_RECEIPT_COLUMNS}
                        """,
                        {
                            "receipt_id": new_receipt_id,
                            "tenant_id": intent.tenant_id,
                            "task_id": intent.task_id,
                            "execution_id": intent.execution_id,
                            "logical_step_id": intent.logical_step_id,
                            "tool_id": tool.tool_id,
                            "tool_version": tool.tool_version,
                            "canonical_arguments_hash": canonical_args_hash,
                            "target_resource": canonical_target_resource,
                            "approval_id": intent.approval_id,
                            "action_idempotency_key": action_key,
                            "external_idempotency_mode": tool.external_idempotency_mode.value,
                            "reconciliation_probe_tool_id": tool.reconciliation_probe_tool_id,
                            "status": ReceiptStatus.PREPARED.value,
                            "policy_version": effective_policy_version,
                            "receipt_kind": receipt_kind.value,
                            "parent_action_receipt_id": parent_action_receipt_id,
                        },
                    ).fetchone()

        if probe_budget_exceeded is not None:
            probes_used, effective_cap = probe_budget_exceeded
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="VERIFICATION_PROBE_BUDGET_EXCEEDED",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "tool_id": tool.tool_id,
                    "parent_action_receipt_id": (
                        str(parent_action_receipt_id) if parent_action_receipt_id else None
                    ),
                    "probes_used": probes_used,
                    "max_probes": effective_cap,
                },
            )
            raise VerificationProbeBudgetExceededError(
                f"Task {intent.task_id} exhausted verification probe budget "
                f"({probes_used}/{effective_cap})",
                task_id=intent.task_id,
                probes_used=probes_used,
                max_probes=effective_cap,
            )

        if identity_violation_details is not None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="IMMUTABLE_RETRY_IDENTITY_VIOLATION",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details=identity_violation_details,
            )
            raise ImmutableRetryIdentityError(
                "Retry attempted to mutate immutable tool, semantic args, target_resource, or identity"
            )

        assert existing_receipt is not None
        receipt_id = existing_receipt["receipt_id"]
        log_meta["receipt_id"] = str(receipt_id)
        receipt_status = ReceiptStatus(existing_receipt["status"])

        if receipt_status == ReceiptStatus.CONFIRMED_SUCCESS:
            replayed_output = dict(existing_receipt["sanitized_output"] or {})
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_REPLAYED_FROM_RECEIPT",
                outcome=AuditOutcome.SUCCESS,
                actor=intent.worker_id,
                details={
                    "receipt_id": str(receipt_id),
                    "receipt_kind": receipt_kind.value,
                    "parent_action_receipt_id": (
                        str(parent_action_receipt_id) if parent_action_receipt_id else None
                    ),
                    "action_idempotency_key": action_key,
                    "tool_id": tool.tool_id,
                    "tool_version": tool.tool_version,
                    "policy_version": effective_policy_version,
                },
            )
            return ToolExecutionResult(
                receipt_id=receipt_id,
                action_idempotency_key=action_key,
                tool_id=tool.tool_id,
                tool_version=tool.tool_version,
                policy_version=effective_policy_version,
                status=ReceiptStatus.CONFIRMED_SUCCESS,
                provenance=provenance,
                output=replayed_output,
                provider_reference_id=existing_receipt["provider_reference_id"],
                replayed_from_receipt=True,
                receipt_kind=receipt_kind,
                parent_action_receipt_id=parent_action_receipt_id,
            )

        if receipt_status == ReceiptStatus.CONFIRMED_FAILURE_TERMINAL:
            err_code = existing_receipt.get("error_code") or "TERMINAL_TOOL_ERROR"
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_TERMINAL_FAILURE_REPLAYED",
                outcome=AuditOutcome.FAILURE,
                actor=intent.worker_id,
                details={
                    "receipt_id": str(receipt_id),
                    "action_idempotency_key": action_key,
                    "error_code": err_code,
                },
            )
            raise TerminalToolError(
                f"Logical step already failed terminally ({err_code})",
                error_code=err_code,
            )

        exec_ctx = ToolExecutionContext(
            tenant_id=intent.tenant_id,
            actor_user_id=intent.actor_user_id,
            agent_id=intent.agent_id,
            instance_id=intent.instance_id,
            task_id=intent.task_id,
            execution_id=intent.execution_id,
            logical_step_id=intent.logical_step_id,
            tool_id=tool.tool_id,
            tool_version=tool.tool_version,
            target_resource=canonical_target_resource,
            action_idempotency_key=action_key,
            correlation_id=correlation_id,
        )

        # Uncertain-Outcome Reconciliation Protocol
        if receipt_status == ReceiptStatus.UNKNOWN_OUTCOME:
            mode = tool.external_idempotency_mode.value
            if mode == "NON_IDEMPOTENT_NO_RECONCILE":
                self._audit(
                    intent=intent,
                    correlation_id=correlation_id,
                    event_type="EXTERNAL_ACTION_OUTCOME_UNKNOWN",
                    outcome=AuditOutcome.FAILURE,
                    actor=intent.worker_id,
                    details={
                        "receipt_id": str(receipt_id),
                        "action_idempotency_key": action_key,
                        "tool_id": tool.tool_id,
                        "mode": mode,
                    },
                )
                raise UncertainExecutionEscalationError(
                    "Blind automatic retry prohibited for NON_IDEMPOTENT_NO_RECONCILE action in UNKNOWN_OUTCOME",
                    receipt_id=receipt_id,
                    action_idempotency_key=action_key,
                    tool_id=tool.tool_id,
                    target_resource=canonical_target_resource,
                )

            if mode == "PROVIDER_IDEMPOTENCY_KEY":
                window = tool.idempotency_window_seconds
                dispatched_at = existing_receipt.get("dispatched_at")
                if window is not None and dispatched_at is not None:
                    age_seconds = (now - _as_utc(dispatched_at)).total_seconds()
                    if age_seconds > window:
                        self._audit(
                            intent=intent,
                            correlation_id=correlation_id,
                            event_type="EXTERNAL_ACTION_OUTCOME_UNKNOWN",
                            outcome=AuditOutcome.FAILURE,
                            actor=intent.worker_id,
                            details={
                                "receipt_id": str(receipt_id),
                                "action_idempotency_key": action_key,
                                "reason": "idempotency_window_expired",
                            },
                        )
                        raise UncertainExecutionEscalationError(
                            "Provider idempotency window expired while receipt was UNKNOWN_OUTCOME",
                            receipt_id=receipt_id,
                            action_idempotency_key=action_key,
                            tool_id=tool.tool_id,
                            target_resource=canonical_target_resource,
                        )

            elif mode == "RECONCILABLE_READ_PROBE":
                probe_id = tool.reconciliation_probe_tool_id
                probe = self._reconciliation_probes.get(probe_id or "")
                if probe is None:
                    self._audit(
                        intent=intent,
                        correlation_id=correlation_id,
                        event_type="EXTERNAL_ACTION_OUTCOME_UNKNOWN",
                        outcome=AuditOutcome.FAILURE,
                        actor=intent.worker_id,
                        details={
                            "receipt_id": str(receipt_id),
                            "action_idempotency_key": action_key,
                            "reason": "missing_reconciliation_probe",
                            "probe_tool_id": probe_id,
                        },
                    )
                    raise UncertainExecutionEscalationError(
                        f"Missing reconciliation probe {probe_id!r} for RECONCILABLE_READ_PROBE",
                        receipt_id=receipt_id,
                        action_idempotency_key=action_key,
                        tool_id=tool.tool_id,
                        target_resource=canonical_target_resource,
                    )

                try:
                    probe_res = probe(exec_ctx, dict(intent.arguments))
                except Exception as exc:
                    self._audit(
                        intent=intent,
                        correlation_id=correlation_id,
                        event_type="EXTERNAL_ACTION_OUTCOME_UNKNOWN",
                        outcome=AuditOutcome.FAILURE,
                        actor=intent.worker_id,
                        details={
                            "receipt_id": str(receipt_id),
                            "action_idempotency_key": action_key,
                            "reason": "probe_exception",
                            "error": str(exc),
                        },
                    )
                    raise UncertainExecutionEscalationError(
                        f"Reconciliation probe raised {exc}",
                        receipt_id=receipt_id,
                        action_idempotency_key=action_key,
                        tool_id=tool.tool_id,
                        target_resource=canonical_target_resource,
                    ) from exc

                if probe_res.get("executed") is True:
                    sanitized_probe_out = sanitize_tool_output(
                        probe_res.get("output", {"reconciled": True}),
                        max_string_len=self._tool_output_max_string_chars,
                    )
                    sanitized_probe_out, probe_bytes, _ = enforce_tool_output_byte_cap(
                        sanitized_probe_out,
                        max_bytes=self._tool_output_max_bytes,
                    )
                    jsonschema.Draft202012Validator(tool.output_schema).validate(
                        sanitized_probe_out
                    )
                    provider_ref = str(
                        probe_res.get("provider_reference_id") or f"reconciled-{receipt_id.hex[:8]}"
                    )
                    self._update_receipt_status(
                        receipt_id,
                        ReceiptStatus.CONFIRMED_SUCCESS,
                        provider_reference_id=provider_ref,
                        sanitized_output=sanitized_probe_out,
                        output_provenance=provenance,
                        output_bytes=probe_bytes,
                    )
                    self._audit(
                        intent=intent,
                        correlation_id=correlation_id,
                        event_type="EXTERNAL_OUTCOME_RECONCILED_SUCCESS",
                        outcome=AuditOutcome.SUCCESS,
                        actor=intent.worker_id,
                        details={
                            "receipt_id": str(receipt_id),
                            "action_idempotency_key": action_key,
                            "probe_tool_id": probe_id,
                            "provider_reference_id": provider_ref,
                        },
                    )
                    return ToolExecutionResult(
                        receipt_id=receipt_id,
                        action_idempotency_key=action_key,
                        tool_id=tool.tool_id,
                        tool_version=tool.tool_version,
                        policy_version=effective_policy_version,
                        status=ReceiptStatus.CONFIRMED_SUCCESS,
                        provenance=provenance,
                        output=sanitized_probe_out,
                        provider_reference_id=provider_ref,
                        reconciled_via_probe=True,
                    )

                if probe_res.get("executed") is False:
                    self._update_receipt_status(
                        receipt_id,
                        ReceiptStatus.CONFIRMED_FAILURE_SAFE_TO_RETRY,
                    )
                else:
                    self._audit(
                        intent=intent,
                        correlation_id=correlation_id,
                        event_type="EXTERNAL_ACTION_OUTCOME_UNKNOWN",
                        outcome=AuditOutcome.FAILURE,
                        actor=intent.worker_id,
                        details={
                            "receipt_id": str(receipt_id),
                            "action_idempotency_key": action_key,
                            "reason": "inconclusive_probe",
                        },
                    )
                    raise UncertainExecutionEscalationError(
                        "Inconclusive reconciliation probe result for UNKNOWN_OUTCOME",
                        receipt_id=receipt_id,
                        action_idempotency_key=action_key,
                        tool_id=tool.tool_id,
                        target_resource=canonical_target_resource,
                    )

        # Ensure adapter exists before committing write-ahead DISPATCHING
        adapter = self._adapters.get(tool.tool_id)
        if adapter is None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="gateway.adapter.missing",
                outcome=AuditOutcome.FAILURE,
                details={"tool_id": tool.tool_id, "tool_version": tool.tool_version},
            )
            raise ToolAdapterNotRegisteredError(
                f"No execution adapter registered in MOD-08 for tool_id={tool.tool_id!r}"
            )

        # Gate 5: Pre-dispatch OpenFGA policy_version revalidation + task state + write-ahead DISPATCHING
        live_policy_state = self._authz_service.get_policy_state()
        if live_policy_state is None:
            raise AuthorizationUnavailableError("Authorization store is no longer bootstrapped")
        if live_policy_state.policy_version != effective_policy_version:
            if requires_approval and intent.approval_id is not None:
                self._invalidate_approval_due_to_drift(
                    intent=intent,
                    approval_id=intent.approval_id,
                    bound_policy_version=effective_policy_version,
                    live_policy_version=live_policy_state.policy_version,
                    correlation_id=correlation_id,
                )
            recheck = self._authz_service.authorize_tool_execution(
                tenant_id=intent.tenant_id,
                user_id=intent.actor_user_id,
                agent_id=intent.agent_id,
                instance_id=intent.instance_id,
                tool=tool,
                target_resource_id=canonical_target_resource,
                correlation_id=correlation_id,
            )
            if not recheck.allowed:
                if recheck.failed_closed:
                    raise AuthorizationUnavailableError(
                        f"Pre-dispatch OpenFGA check failed closed: {recheck.reason}"
                    )
                raise AuthorizationDeniedError(
                    f"Pre-dispatch OpenFGA denied after policy drift: {recheck.failed_checks}"
                )
            assert recheck.policy_version is not None
            effective_policy_version = recheck.policy_version

        try:
            with self._pools.app_connection() as conn:
                gate5_snapshot = self._task_state.get_task_snapshot(intent.task_id, conn=conn)
                self._validate_task_snapshot(
                    intent=intent,
                    correlation_id=correlation_id,
                    snapshot=gate5_snapshot,
                    now=_as_utc(self._clock()),
                )
                conn.execute(
                    """
                    UPDATE orbi_app.step_execution_receipts
                    SET status = %s,
                        policy_version = %s,
                        dispatched_claim_epoch = %s,
                        dispatched_at = now(),
                        updated_at = now()
                    WHERE receipt_id = %s
                    """,
                    (
                        ReceiptStatus.DISPATCHING.value,
                        effective_policy_version,
                        intent.claim_epoch,
                        receipt_id,
                    ),
                )
                if requires_approval:
                    consumed_row = conn.execute(
                        """
                        UPDATE orbi_app.approval_requests
                        SET status = 'CONSUMED',
                            consumed_at = COALESCE(consumed_at, now()),
                            consumed_receipt_id = %s,
                            updated_at = now()
                        WHERE approval_id = %s
                          AND policy_version = %s
                          AND expires_at > now()
                          AND (
                              status = 'APPROVED'
                              OR (status = 'CONSUMED' AND consumed_receipt_id = %s)
                          )
                        RETURNING approval_id
                        """,
                        (
                            receipt_id,
                            intent.approval_id,
                            effective_policy_version,
                            receipt_id,
                        ),
                    ).fetchone()
                    if consumed_row is None:
                        raise _ConsumeRollbackError()
        except _ConsumeRollbackError as exc:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="APPROVAL_INVALIDATED",
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "approval_id": str(intent.approval_id),
                    "receipt_id": str(receipt_id),
                    "reason": "CONCURRENT_OR_EXPIRED_CONSUMPTION",
                },
            )
            raise ApprovalInvalidatedError(
                f"Approval {intent.approval_id} failed atomic single-use consumption at Gate 5",
                reason="CONCURRENT_OR_EXPIRED_CONSUMPTION",
            ) from exc

        # Gate 6 & 7: Governed Adapter Dispatch
        if is_verification_probe:
            self._audit_service.record_verification_event(
                event_type=VerificationAuditEventType.VERIFICATION_STARTED,
                correlation_id=correlation_id,
                tenant_id=intent.tenant_id,
                task_id=intent.task_id,
                actor=intent.worker_id,
                execution_id=intent.execution_id,
                action_receipt_id=parent_action_receipt_id,
                probe_receipt_id=receipt_id,
                scope="STEP",
                probe_tool_id=tool.tool_id,
                verification_method="READ_BACK_PROBE",
                details={"probe_tool_version": tool.tool_version},
            )
        try:
            raw_output = adapter(exec_ctx, dict(intent.arguments))
        except SafeRetryableToolError as exc:
            self._update_receipt_status(
                receipt_id,
                ReceiptStatus.CONFIRMED_FAILURE_SAFE_TO_RETRY,
                error_code=exc.error_code,
            )
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_FAILED_SAFE_TO_RETRY",
                outcome=AuditOutcome.FAILURE,
                actor=intent.worker_id,
                details={
                    "receipt_id": str(receipt_id),
                    "action_idempotency_key": action_key,
                    "tool_id": tool.tool_id,
                    "error_code": exc.error_code,
                    "error": str(exc),
                },
            )
            raise
        except TerminalToolError as exc:
            self._update_receipt_status(
                receipt_id,
                ReceiptStatus.CONFIRMED_FAILURE_TERMINAL,
                error_code=exc.error_code,
            )
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_FAILED_TERMINAL",
                outcome=AuditOutcome.FAILURE,
                actor=intent.worker_id,
                details={
                    "receipt_id": str(receipt_id),
                    "action_idempotency_key": action_key,
                    "tool_id": tool.tool_id,
                    "error_code": exc.error_code,
                    "error": str(exc),
                },
            )
            raise
        except Exception as exc:
            if tool.sensitivity_tier.value == "READ_ONLY":
                self._update_receipt_status(
                    receipt_id,
                    ReceiptStatus.CONFIRMED_FAILURE_SAFE_TO_RETRY,
                    error_code="ADAPTER_EXCEPTION",
                )
                self._audit(
                    intent=intent,
                    correlation_id=correlation_id,
                    event_type="TOOL_DISPATCH_EXCEPTION",
                    outcome=AuditOutcome.FAILURE,
                    actor=intent.worker_id,
                    details={
                        "receipt_id": str(receipt_id),
                        "action_idempotency_key": action_key,
                        "tool_id": tool.tool_id,
                        "error": str(exc),
                    },
                )
                raise SafeRetryableToolError(
                    f"Read-only adapter error: {exc}",
                    error_code="ADAPTER_EXCEPTION",
                ) from exc

            self._update_receipt_status(
                receipt_id,
                ReceiptStatus.UNKNOWN_OUTCOME,
                error_code="ADAPTER_EXCEPTION",
            )
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_DISPATCH_EXCEPTION",
                outcome=AuditOutcome.FAILURE,
                actor=intent.worker_id,
                details={
                    "receipt_id": str(receipt_id),
                    "action_idempotency_key": action_key,
                    "tool_id": tool.tool_id,
                    "error": str(exc),
                },
            )
            raise UncertainExecutionEscalationError(
                f"Write adapter failed with uncertain external state: {exc}",
                receipt_id=receipt_id,
                action_idempotency_key=action_key,
                tool_id=tool.tool_id,
                target_resource=canonical_target_resource,
            ) from exc

        # Gate 8: Output Sanitization, Output Schema Validation & Receipt Commit
        output_bytes = 0
        output_storage_capped = False
        try:
            sanitized_output = sanitize_tool_output(
                raw_output,
                max_string_len=self._tool_output_max_string_chars,
            )
            sanitized_output, output_bytes, output_storage_capped = (
                enforce_tool_output_byte_cap(
                    sanitized_output,
                    max_bytes=self._tool_output_max_bytes,
                )
            )
            jsonschema.Draft202012Validator(tool.output_schema).validate(sanitized_output)
        except (TypeError, jsonschema.ValidationError) as exc:
            if tool.sensitivity_tier.value == "READ_ONLY":
                self._update_receipt_status(
                    receipt_id,
                    ReceiptStatus.CONFIRMED_FAILURE_TERMINAL,
                    error_code="INVALID_TOOL_OUTPUT",
                )
                self._audit(
                    intent=intent,
                    correlation_id=correlation_id,
                    event_type="TOOL_INVALID_OUTPUT",
                    outcome=AuditOutcome.FAILURE,
                    actor=intent.worker_id,
                    details={"receipt_id": str(receipt_id), "error": str(exc)},
                )
                raise TerminalToolError(
                    f"Tool adapter returned output violating output_schema: {exc}",
                    error_code="INVALID_TOOL_OUTPUT",
                ) from exc

            self._update_receipt_status(
                receipt_id,
                ReceiptStatus.UNKNOWN_OUTCOME,
                error_code="INVALID_TOOL_OUTPUT",
            )
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type="TOOL_INVALID_OUTPUT",
                outcome=AuditOutcome.FAILURE,
                actor=intent.worker_id,
                details={"receipt_id": str(receipt_id), "error": str(exc)},
            )
            raise GatewayError(
                f"Write tool adapter returned output violating output_schema: {exc}"
            ) from exc

        provider_ref = (
            str(sanitized_output["provider_reference_id"])
            if "provider_reference_id" in sanitized_output
            else f"ref-{receipt_id.hex[:12]}"
        )

        cancelled_race = False
        with self._pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.step_execution_receipts
                SET status = %s,
                    provider_reference_id = %s,
                    sanitized_output = %s,
                    output_provenance = %s,
                    output_bytes = %s,
                    updated_at = now()
                WHERE receipt_id = %s
                """,
                (
                    ReceiptStatus.CONFIRMED_SUCCESS.value,
                    provider_ref,
                    Jsonb(sanitized_output),
                    provenance.value,
                    output_bytes,
                    receipt_id,
                ),
            )
            post_snapshot = self._task_state.get_task_snapshot(intent.task_id, conn=conn)
            if post_snapshot is not None and post_snapshot.cancellation_requested:
                self._task_state.mark_cancelled_after_external_commit(
                    intent.task_id, conn=conn
                )
                cancelled_race = True

        self._audit(
            intent=intent,
            correlation_id=correlation_id,
            event_type=(
                "TOOL_COMPLETED_DURING_CANCELLATION_RACE"
                if cancelled_race
                else "TOOL_EXECUTED"
            ),
            outcome=AuditOutcome.INFO if cancelled_race else AuditOutcome.SUCCESS,
            actor=intent.worker_id,
            details={
                "receipt_id": str(receipt_id),
                "receipt_kind": receipt_kind.value,
                "parent_action_receipt_id": (
                    str(parent_action_receipt_id) if parent_action_receipt_id else None
                ),
                "action_idempotency_key": action_key,
                "tool_id": tool.tool_id,
                "tool_version": tool.tool_version,
                "policy_version": effective_policy_version,
                "provenance": provenance.value,
                "provider_reference_id": provider_ref,
                "output_bytes": output_bytes,
                "output_storage_capped": output_storage_capped,
                "output_preview": build_audit_output_preview(sanitized_output),
            },
        )

        return ToolExecutionResult(
            receipt_id=receipt_id,
            action_idempotency_key=action_key,
            tool_id=tool.tool_id,
            tool_version=tool.tool_version,
            policy_version=effective_policy_version,
            status=ReceiptStatus.CONFIRMED_SUCCESS,
            provenance=provenance,
            output=sanitized_output,
            provider_reference_id=provider_ref,
            cancelled_after_external_commit=cancelled_race,
            receipt_kind=receipt_kind,
            parent_action_receipt_id=parent_action_receipt_id,
        )

    def _verify_approval_binding(
        self,
        *,
        intent: ToolCallIntent,
        tool: ToolDefinition,
        canonical_args_hash: str,
        canonical_target_resource: str,
        effective_policy_version: int,
        existing_receipt_id: UUID | None,
        now: datetime,
        correlation_id: UUID,
    ) -> None:
        assert intent.approval_id is not None
        assert self._approval_hmac_secret is not None
        expected_actor = format_ref("user", str(intent.actor_user_id))

        failure_reason: str | None = None
        failure_msg: str | None = None
        audit_event = "APPROVAL_INVALIDATED"

        with self._pools.app_connection() as conn:
            pg_now_row = conn.execute("SELECT now() AS ts").fetchone()
            assert pg_now_row is not None
            pg_now = _as_utc(pg_now_row["ts"])

            row = conn.execute(
                """
                SELECT
                    approval_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    user_id,
                    automation_generation,
                    tool_id,
                    tool_version,
                    canonical_arguments_hash,
                    target_resource,
                    policy_version,
                    binding_digest,
                    signature_hmac,
                    status,
                    consumed_receipt_id,
                    expires_at
                FROM orbi_app.approval_requests
                WHERE approval_id = %s
                FOR UPDATE
                """,
                (intent.approval_id,),
            ).fetchone()

            if row is None:
                failure_reason = "APPROVAL_NOT_FOUND"
                failure_msg = f"Approval {intent.approval_id} not found"
            elif (
                row["tenant_id"] != intent.tenant_id
                or row["task_id"] != intent.task_id
                or row["execution_id"] != intent.execution_id
                or row["user_id"] != expected_actor
            ):
                # Do NOT mutate row when called from mismatched actor/task/execution.
                failure_reason = "ACTOR_OR_TASK_MISMATCH"
                failure_msg = (
                    f"Approval {intent.approval_id} is not bound to this actor/task/execution"
                )
            else:
                status_val = str(row["status"])
                recovery_same_receipt = (
                    status_val == "CONSUMED"
                    and existing_receipt_id is not None
                    and row["consumed_receipt_id"] == existing_receipt_id
                )
                if status_val == "CONSUMED" and not recovery_same_receipt:
                    audit_event = "APPROVAL_REPLAY_BLOCKED"
                    failure_reason = "ALREADY_CONSUMED"
                    failure_msg = (
                        f"Approval {intent.approval_id} has already been consumed on another step"
                    )
                elif status_val != "APPROVED" and not recovery_same_receipt:
                    failure_reason = f"STATUS_{status_val}"
                    failure_msg = f"Approval {intent.approval_id} has status {status_val}"
                elif _as_utc(row["expires_at"]) <= now or _as_utc(row["expires_at"]) <= pg_now:
                    conn.execute(
                        """
                        UPDATE orbi_app.approval_requests
                        SET status = 'EXPIRED',
                            invalidation_reason = COALESCE(
                                invalidation_reason,
                                'APPROVAL_EXPIRED_AT_GATEWAY'
                            ),
                            updated_at = now()
                        WHERE approval_id = %s
                          AND status = 'APPROVED'
                        """,
                        (intent.approval_id,),
                    )
                    audit_event = "APPROVAL_EXPIRED"
                    failure_reason = "EXPIRED"
                    failure_msg = f"Approval {intent.approval_id} has expired"
                else:
                    expected_digest = compute_approval_binding_digest(
                        approval_id=row["approval_id"],
                        user_id=row["user_id"],
                        task_id=row["task_id"],
                        execution_id=row["execution_id"],
                        automation_generation=row["automation_generation"],
                        tool_id=row["tool_id"],
                        tool_version=row["tool_version"],
                        canonical_arguments_hash=row["canonical_arguments_hash"],
                        target_resource=row["target_resource"],
                        policy_version=int(row["policy_version"]),
                        expires_at=row["expires_at"],
                    )
                    hmac_ok = (
                        expected_digest == row["binding_digest"]
                        and verify_approval_hmac(
                            binding_digest=row["binding_digest"],
                            signature_hmac=row["signature_hmac"],
                            secret=self._approval_hmac_secret,
                        )
                    )
                    if not hmac_ok:
                        conn.execute(
                            """
                            UPDATE orbi_app.approval_requests
                            SET status = 'INVALIDATED',
                                invalidation_reason = 'TAMPERED_BINDING_OR_HMAC',
                                updated_at = now()
                            WHERE approval_id = %s
                            """,
                            (intent.approval_id,),
                        )
                        failure_reason = "TAMPERED_BINDING_OR_HMAC"
                        failure_msg = (
                            f"Approval {intent.approval_id} cryptographic binding/HMAC mismatch"
                        )
                    elif int(row["policy_version"]) != effective_policy_version:
                        conn.execute(
                            """
                            UPDATE orbi_app.approval_requests
                            SET status = 'INVALIDATED',
                                invalidation_reason = 'POLICY_VERSION_DRIFT',
                                updated_at = now()
                            WHERE approval_id = %s
                            """,
                            (intent.approval_id,),
                        )
                        failure_reason = "POLICY_VERSION_DRIFT"
                        failure_msg = (
                            f"Approval {intent.approval_id} invalidated by policy_version drift "
                            f"({row['policy_version']} != {effective_policy_version})"
                        )
                    elif (
                        row["tool_id"] != tool.tool_id
                        or row["tool_version"] != tool.tool_version
                        or row["canonical_arguments_hash"] != canonical_args_hash
                        or row["target_resource"] != canonical_target_resource
                    ):
                        conn.execute(
                            """
                            UPDATE orbi_app.approval_requests
                            SET status = 'INVALIDATED',
                                invalidation_reason = 'ACTION_BINDING_MISMATCH',
                                updated_at = now()
                            WHERE approval_id = %s
                            """,
                            (intent.approval_id,),
                        )
                        failure_reason = "ACTION_BINDING_MISMATCH"
                        failure_msg = (
                            f"Approval {intent.approval_id} action/argument/target binding mismatch"
                        )

        if failure_msg is not None:
            self._audit(
                intent=intent,
                correlation_id=correlation_id,
                event_type=audit_event,
                outcome=AuditOutcome.DENIED,
                actor=intent.worker_id,
                details={
                    "approval_id": str(intent.approval_id),
                    "tool_id": tool.tool_id,
                    "tool_version": tool.tool_version,
                    "target_resource": canonical_target_resource,
                    "reason": failure_reason,
                },
            )
            raise ApprovalInvalidatedError(failure_msg, reason=failure_reason)

    def _invalidate_approval_due_to_drift(
        self,
        *,
        intent: ToolCallIntent,
        approval_id: UUID,
        bound_policy_version: int,
        live_policy_version: int,
        correlation_id: UUID,
    ) -> None:
        with self._pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.approval_requests
                SET status = 'INVALIDATED',
                    invalidation_reason = 'POLICY_VERSION_DRIFT',
                    updated_at = now()
                WHERE approval_id = %s
                  AND status = 'APPROVED'
                """,
                (approval_id,),
            )
        self._audit(
            intent=intent,
            correlation_id=correlation_id,
            event_type="APPROVAL_INVALIDATED",
            outcome=AuditOutcome.DENIED,
            actor=intent.worker_id,
            details={
                "approval_id": str(approval_id),
                "bound_policy_version": bound_policy_version,
                "live_policy_version": live_policy_version,
                "reason": "POLICY_VERSION_DRIFT",
            },
        )
        raise ApprovalInvalidatedError(
            f"Approval {approval_id} invalidated by policy_version drift before Gate 5",
            reason="POLICY_VERSION_DRIFT",
        )
