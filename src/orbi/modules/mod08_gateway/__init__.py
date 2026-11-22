"""MOD-08: Non-bypassable Tool Execution Gateway."""

from orbi.modules.mod08_gateway.errors import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
    GatewayError,
    ImmutableRetryIdentityError,
    InvalidToolArgumentsError,
    SafeRetryableToolError,
    StaleClaimEpochFencedError,
    TaskCancelledOrNotRunnableError,
    TaskNotRunnableError,
    TerminalToolError,
    ToolAdapterNotRegisteredError,
    UncertainExecutionEscalationError,
    UnknownOrDisabledToolError,
)
from orbi.modules.mod08_gateway.gateway import ToolExecutionGateway
from orbi.modules.mod08_gateway.models import (
    OutputProvenance,
    ReceiptStatus,
    ReconciliationProbe,
    ToolAdapter,
    ToolCallIntent,
    ToolExecutionContext,
    ToolExecutionResult,
)
from orbi.modules.mod08_gateway.sanitization import (
    provenance_for_adapter,
    sanitize_tool_output,
)

__all__ = [
    "ApprovalInvalidatedError",
    "ApprovalRequiredError",
    "AuthorizationDeniedError",
    "AuthorizationUnavailableError",
    "GatewayError",
    "ImmutableRetryIdentityError",
    "InvalidToolArgumentsError",
    "OutputProvenance",
    "ReceiptStatus",
    "ReconciliationProbe",
    "SafeRetryableToolError",
    "StaleClaimEpochFencedError",
    "TaskCancelledOrNotRunnableError",
    "TaskNotRunnableError",
    "TerminalToolError",
    "ToolAdapter",
    "ToolAdapterNotRegisteredError",
    "ToolCallIntent",
    "ToolExecutionContext",
    "ToolExecutionGateway",
    "ToolExecutionResult",
    "UncertainExecutionEscalationError",
    "UnknownOrDisabledToolError",
    "provenance_for_adapter",
    "sanitize_tool_output",
]
