"""MOD-03: Task Manager domain exceptions."""

from __future__ import annotations


class TaskManagerError(RuntimeError):
    """Base error for MOD-03 task lifecycle, lease, and interaction operations."""


class TaskNotFoundError(TaskManagerError):
    """Raised when a target ``task_id`` does not exist."""


class InteractionNotFoundError(TaskManagerError):
    """Raised when a target ``interaction_id`` does not exist."""


class ApprovalNotFoundError(TaskManagerError):
    """Raised when a target ``approval_id`` does not exist."""


class OptimisticLockError(TaskManagerError):
    """Raised on ``task_version`` or ``interaction_version`` compare-and-swap mismatch."""


class InvalidTaskStateTransitionError(TaskManagerError):
    """Raised when an operation violates allowed MOD-03 lifecycle transitions."""


class StaleWorkerClaimError(TaskManagerError):
    """Raised when a worker holds an expired lease, wrong worker_id, or stale claim_epoch."""


class InteractionAuthorizationError(TaskManagerError):
    """Raised fail-closed when an actor is unauthorized to respond or approve."""


class ConversationNotFoundError(TaskManagerError):
    """Raised when a target ``conversation_id`` does not exist."""


class ConversationAccessError(TaskManagerError):
    """Raised fail-closed when a caller cannot access or attach to a conversation."""
