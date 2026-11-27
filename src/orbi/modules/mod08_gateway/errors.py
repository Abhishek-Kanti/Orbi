"""MOD-08: Typed exceptions raised by the Tool Execution Gateway."""

from __future__ import annotations

from uuid import UUID


class GatewayError(RuntimeError):
    """Base error for all fail-closed MOD-08 Gateway rejections and execution errors."""


class UnknownOrDisabledToolError(GatewayError):
    """Raised when ``tool_id`` (or version) does not exist or is not ``ACTIVE`` in MOD-07."""


class InvalidToolArgumentsError(GatewayError):
    """Raised when call arguments or target resource fail schema/contract validation."""


class TaskNotRunnableError(GatewayError):
    """Raised when task is missing, expired, mismatched, or has a stale ``task_version``."""


class TaskCancelledOrNotRunnableError(TaskNotRunnableError):
    """Raised when task cancellation was requested or status is not ``RUNNING``."""


class StaleClaimEpochFencedError(TaskNotRunnableError):
    """Raised when caller holds a stale ``claim_epoch``, wrong worker ID, or expired lease."""


class AuthorizationDeniedError(GatewayError):
    """Raised when Stage-2 OpenFGA explicitly denies execution."""


class AuthorizationUnavailableError(GatewayError):
    """Raised when OpenFGA is unreachable, timed out, unbootstrapped, or returns error."""


class ApprovalRequiredError(GatewayError):
    """Raised by the Gate 4 sensitivity gate for ``SENSITIVE_WRITE`` or ``IRREVERSIBLE`` tools."""


class ApprovalInvalidatedError(ApprovalRequiredError):
    """Raised when an ADR-004 approval is missing, tampered, drifted, expired, or already consumed."""

    def __init__(self, message: str, *, reason: str | None = None) -> None:
        super().__init__(message)
        self.reason = reason


class ImmutableRetryIdentityError(GatewayError):
    """Raised when a retry mutates semantic args, target, tool version, or idempotency key."""


class ToolAdapterNotRegisteredError(GatewayError):
    """Raised when an active MOD-07 tool has no adapter wired into MOD-08."""


class SafeRetryableToolError(GatewayError):
    """Raised by an adapter when no external side effect occurred and retry is safe."""

    def __init__(self, message: str, *, error_code: str = "SAFE_RETRYABLE_ERROR") -> None:
        super().__init__(message)
        self.error_code = error_code


class TerminalToolError(GatewayError):
    """Raised when tool arguments/state trigger a non-retryable deterministic error."""

    def __init__(self, message: str, *, error_code: str = "TERMINAL_TOOL_ERROR") -> None:
        super().__init__(message)
        self.error_code = error_code


class UncertainExecutionEscalationError(GatewayError):
    """Raised when an unfinalized ``DISPATCHING`` / ``UNKNOWN_OUTCOME`` cannot safely retry."""

    def __init__(
        self,
        message: str,
        *,
        receipt_id: UUID,
        action_idempotency_key: str,
        tool_id: str,
        target_resource: str,
    ) -> None:
        super().__init__(message)
        self.receipt_id = receipt_id
        self.action_idempotency_key = action_idempotency_key
        self.tool_id = tool_id
        self.target_resource = target_resource


class VerificationProbeNotReadOnlyError(GatewayError):
    """Raised when a non-``READ_ONLY`` tool is submitted to ``execute_verification_probe``."""


class InvalidVerificationProbeError(GatewayError):
    """Raised when a verification probe references a missing, mismatched, or invalid parent receipt."""


class VerificationProbeBudgetExceededError(GatewayError):
    """Raised when a task exhausts its bounded, task-scoped verification probe budget."""

    def __init__(
        self,
        message: str,
        *,
        task_id: UUID,
        probes_used: int,
        max_probes: int,
    ) -> None:
        super().__init__(message)
        self.task_id = task_id
        self.probes_used = probes_used
        self.max_probes = max_probes
