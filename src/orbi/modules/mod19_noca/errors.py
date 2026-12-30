"""MOD-19: Typed exception hierarchy for the NVIDIA NOCA execution bridge."""

from __future__ import annotations


class NocaError(Exception):
    """Base error for all MOD-19 NOCA execution bridge failures."""

    def __init__(self, message: str, *, code: str = "noca_error", retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class NocaDisabledError(NocaError):
    """Raised when live or governed NOCA execution is attempted while disabled."""

    def __init__(self, message: str = "NOCA execution bridge is disabled (ORBI_NOCA_ENABLED=false)") -> None:
        super().__init__(message, code="noca_disabled", retryable=False)


class NocaAuthorizationRequiredError(NocaError):
    """Raised when an operation lacks the required Orbi authorization reference."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="authorization_required", retryable=False)


class NocaConcurrencyConflictError(NocaError):
    """Raised when a PostgreSQL concurrency constraint rejects a competing execution."""

    def __init__(self, message: str, *, code: str = "concurrency_conflict") -> None:
        super().__init__(message, code=code, retryable=True)


class NocaSandboxBusyError(NocaConcurrencyConflictError):
    """Raised when uq_noca_executions_one_active_per_sandbox rejects a second active task."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="sandbox_busy")


class NocaDesktopTargetBusyError(NocaConcurrencyConflictError):
    """Raised when uq_noca_executions_one_active_per_desktop_target rejects a competing sandbox."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="desktop_target_busy")


class NocaNotFoundError(NocaError):
    """Raised when a target, sandbox, execution, or HIL record is not found."""

    def __init__(self, message: str, *, code: str = "not_found") -> None:
        super().__init__(message, code=code, retryable=False)


class NocaTransportError(NocaError):
    """Base error for NOCA CLI subprocess / transport failures."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "transport_error",
        retryable: bool = True,
        exit_code: int | None = None,
        stderr: str = "",
    ) -> None:
        super().__init__(message, code=code, retryable=retryable)
        self.exit_code = exit_code
        self.stderr = stderr


class NocaTimeoutError(NocaTransportError):
    """Raised when a NOCA CLI command exceeds its bounded timeout."""

    def __init__(self, message: str, *, timeout_seconds: float) -> None:
        super().__init__(message, code="cli_timeout", retryable=True)
        self.timeout_seconds = timeout_seconds


class NocaCancelledError(NocaTransportError):
    """Raised when a NOCA CLI command is cooperatively cancelled mid-flight."""

    def __init__(self, message: str = "NOCA CLI command cancelled") -> None:
        super().__init__(message, code="cli_cancelled", retryable=False)


class NocaProcessError(NocaTransportError):
    """Raised when a NOCA CLI subprocess fails unexpectedly without a structured error envelope."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: int | None = None,
        stderr: str = "",
        retryable: bool = False,
    ) -> None:
        super().__init__(
            message,
            code="cli_process_error",
            retryable=retryable,
            exit_code=exit_code,
            stderr=stderr,
        )


class NocaProtocolError(NocaError):
    """Raised when NOCA CLI output violates the verified Phase 0 protocol schema."""

    def __init__(self, message: str, *, code: str = "protocol_error") -> None:
        super().__init__(message, code=code, retryable=False)


class NocaUnsupportedCommandError(NocaProtocolError):
    """Raised when caller attempts an operation unsupported on native NOCA sandboxes."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="unsupported_command")


class NocaAgentError(NocaError):
    """Structured error returned by noca-agent or noca Go CLI."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        exit_code: int | None = None,
    ) -> None:
        super().__init__(message, code=code, retryable=retryable)
        self.exit_code = exit_code


class NocaResponseConflictError(NocaAgentError):
    """Raised on conflicting duplicate response for an already-answered request_id."""

    def __init__(self, message: str, *, exit_code: int | None = 4) -> None:
        super().__init__("response_conflict", message, retryable=False, exit_code=exit_code)


class NocaResponseTypeMismatchError(NocaAgentError):
    """Raised when --decision is sent to a clarification/recovery prompt or --message to an approval."""

    def __init__(self, message: str, *, exit_code: int | None = 4) -> None:
        super().__init__("response_type_mismatch", message, retryable=False, exit_code=exit_code)


class NocaAmbiguousDispatchError(NocaError):
    """Raised when a mutating dispatch outcome is uncertain and requires positive-evidence reconciliation."""

    def __init__(self, message: str, *, request_id: str | None = None) -> None:
        super().__init__(message, code="ambiguous_dispatch_outcome", retryable=True)
        self.request_id = request_id


class NocaKillSwitchInvariantError(NocaError):
    """Raised when a caller attempts to violate ADR-015's 3-tier kill-switch verification rules."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="kill_switch_invariant_violation", retryable=False)


class NocaPortConflictError(NocaError):
    """Raised when co-hosted NOCA computer_controller port 8000 collides with Orbi api_port."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="noca_port_conflict", retryable=False)


# ---------------------------------------------------------------------------
# Phase 2 Additive Errors (v7.2)
# ---------------------------------------------------------------------------


class NocaStaleLeaseError(NocaConcurrencyConflictError):
    """Raised when a lease/version-fenced SQL mutation affects zero rows (F-01)."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="stale_lease")


class NocaEvidenceValidationError(NocaError):
    """Raised when observation capture, completeness verification, or consumption fails closed."""

    def __init__(self, message: str, *, code: str = "evidence_validation_failed") -> None:
        super().__init__(message, code=code, retryable=False)


class NocaGrantValidationError(NocaError):
    """Raised when a MOD-19 single-use authorization grant is missing, invalid, expired, or replayed."""

    def __init__(self, message: str, *, code: str = "grant_validation_failed") -> None:
        super().__init__(message, code=code, retryable=False)


class NocaDrainGateError(NocaError):
    """Raised at startup when active/STOPPING executions exist without live emergency-stop transport."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="drain_gate_blocked", retryable=False)


class NocaEmergencyArgvRejectedError(NocaTransportError):
    """Raised before subprocess launch when argv violates the closed emergency-control grammar."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="emergency_argv_rejected", retryable=False)


class NocaIdempotencyConflictError(NocaError):
    """Raised when an idempotency key is reused with a mismatched request fingerprint."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="idempotency_conflict", retryable=False)


# ---------------------------------------------------------------------------
# Phase 3 P3-0B Additive Errors (Shared Desktop Ownership, External CLI, Break-Glass)
# ---------------------------------------------------------------------------


class DesktopOwnershipError(NocaError):
    """Base error for shared MOD-14 / MOD-19 desktop ownership enforcement."""

    def __init__(self, message: str, *, code: str = "desktop_ownership_error", retryable: bool = False) -> None:
        super().__init__(message, code=code, retryable=retryable)


class DesktopOwnershipConflictError(DesktopOwnershipError):
    """Raised when another backend, tenant, sandbox, or worker actively owns the desktop."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="desktop_ownership_conflict", retryable=True)


class DesktopOwnershipUncertainError(DesktopOwnershipError):
    """Raised when desktop ownership is durably held in UNCERTAIN_HELD pending verified cessation."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="desktop_ownership_uncertain", retryable=False)


class DesktopOwnershipFencedError(DesktopOwnershipError):
    """Raised when a stale worker/generation/token attempts a fenced desktop operation."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="desktop_ownership_fenced", retryable=False)


class NocaExternalCliConflictError(NocaConcurrencyConflictError):
    """Raised when an externally launched standalone NOCA CLI task conflicts or probe fails closed."""

    def __init__(self, message: str, *, code: str = "external_cli_conflict") -> None:
        super().__init__(message, code=code)


class NocaBreakGlassError(NocaError):
    """Raised when authorized break-glass force_close_destroyed fails validation, authz, or evidence."""

    def __init__(self, message: str, *, code: str = "break_glass_rejected") -> None:
        super().__init__(message, code=code, retryable=False)
