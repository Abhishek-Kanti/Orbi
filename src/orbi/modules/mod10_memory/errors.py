"""MOD-10: Memory Manager domain exceptions."""

from __future__ import annotations


class MemoryError(RuntimeError):
    """Base error for MOD-10 Memory Manager operations."""


class MemoryNotFoundError(MemoryError):
    """Raised when a requested memory_unit_id or entity does not exist."""


class MemoryTenantMismatchError(MemoryError):
    """Raised when a memory operation attempts to cross tenant boundaries."""


class MemoryAuthorizationError(MemoryError):
    """Raised when OpenFGA denies a memory read, share, curate, or delete operation."""


class MemoryAuthorizationUnavailableError(MemoryAuthorizationError):
    """Raised fail-closed when OpenFGA is unavailable or not bootstrapped."""


class MemorySharingConfirmationRequiredError(MemoryError):
    """Raised when SHARED_TENANT visibility is requested without confirmation or an approved rule."""


class MemoryResolutionError(MemoryError):
    """Raised when a memory resolution transition violates governance or bitemporal invariants."""


class MemoryClarificationBindingError(MemoryError):
    """Raised when a clarification decision does not match the bound user, task, interaction, or operation."""


class MemoryDeletionError(MemoryError):
    """Raised when a memory deletion request cannot proceed or fails verification."""


class MemoryDeletionDerivedTargetPendingError(MemoryDeletionError):
    """Raised fail-closed when a derived graph target/generation blocks deletion completion."""


class LeaseBudgetExceededError(MemoryError):
    """Raised when remaining monotonic lease budget is insufficient to begin an external write."""


class EmbeddingError(MemoryError):
    """Base error for MOD-10 memory embedding adapters and persistence."""


class EmbeddingUnavailableError(EmbeddingError):
    """Raised when an embedding provider is unreachable, times out, or returns transient HTTP errors."""


class EmbeddingValidationError(EmbeddingError):
    """Raised when an embedding vector fails strict dimensionality, finiteness, or space validation."""


class GraphProjectionError(MemoryError):
    """Base error for derived graph projection synchronization and recovery."""


class GraphProjectionAdapterError(GraphProjectionError):
    """Base error raised by a ``DerivedGraphProjectionSyncPort`` implementation."""

    def __init__(self, message: str, *, category: str | None = None) -> None:
        super().__init__(message)
        self.category = category


class GraphProjectionAdapterUnavailableError(GraphProjectionAdapterError):
    """Raised when a derived graph projection backend is unreachable, degraded, or times out."""


class GraphProjectionAdapterConflictError(GraphProjectionAdapterError):
    """Raised when a derived graph projection backend reports an invalid generation or conflict."""


class MemoryProjectionRepairError(MemoryDeletionError):
    """Raised fail-closed when a NULL-generation GRAPH_DELETE row cannot be deterministically repaired."""


class MemoryProjectionDecommissionError(GraphProjectionError):
    """Raised fail-closed when a derived graph projection generation cannot be safely decommissioned."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "DECOMMISSION_FAILED",
        retryable: bool = False,
        decommission_op_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = bool(retryable)
        self.decommission_op_id = decommission_op_id


class MemoryProjectionLiveVerificationMismatchError(MemoryDeletionError):
    """Raised fail-closed when independent live adapter verification contradicts a VERIFIED_ABSENT receipt."""


class MemoryProjectionLifecycleError(GraphProjectionError):
    """Raised fail-closed when a projection target registration or lifecycle transition is invalid."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "PROJECTION_LIFECYCLE_ERROR",
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = bool(retryable)


class MemoryProjectionRebuildError(GraphProjectionError):
    """Raised fail-closed when a projection rebuild or cutover fails or is blocked."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "PROJECTION_REBUILD_ERROR",
        retryable: bool = False,
        build_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = bool(retryable)
        self.build_id = build_id
