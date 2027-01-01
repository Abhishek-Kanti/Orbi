"""Standalone Desktop Companion error hierarchy (zero Orbi/Membri dependencies)."""

from __future__ import annotations


class CompanionError(Exception):
    """Base error for the standalone Phabric Desktop Companion service."""

    def __init__(self, code: str, message: str, *, retryable: bool = False, uncertain: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.uncertain = uncertain


class CompanionRouteError(CompanionError):
    """Raised when a service route is unknown, malformed, or traverses paths."""


class CompanionReadOnlyPolicyError(CompanionError):
    """Raised when a mutating route or action is attempted while read-only mode is active."""


class CompanionOwnershipConflictError(CompanionError):
    """Raised when another active execution or uncertain hold owns the canonical desktop."""


class CompanionOwnershipFencedError(CompanionError):
    """Raised when a lease token is missing, expired, or superseded."""


class CompanionExternalCliConflictError(CompanionError):
    """Raised when standalone native `noca` CLI holds an active task or unexpected link."""


class CompanionShutdownError(CompanionError):
    """Raised when operations are attempted after RuntimeShutdownFence invalidation."""


class CompanionTransportError(CompanionError):
    """Raised on OpenShell worker spawn, IPC, TLS/auth, timeout, or controller transport errors."""


class CompanionControllerError(CompanionError):
    """Raised when a Windows NOCA controller returns a non-2xx or ok=False response."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        uncertain: bool = False,
    ) -> None:
        super().__init__(code, message, retryable=retryable, uncertain=uncertain)
        self.status_code = status_code
