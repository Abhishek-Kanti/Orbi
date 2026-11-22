"""MOD-03: Durable task worker harness built on PostgreSQL leases."""

from __future__ import annotations

from collections.abc import Callable
from uuid import UUID

from orbi.modules.mod03_tasks.contracts import ClaimedTaskWork, TaskRecord
from orbi.modules.mod03_tasks.manager import TaskManager


class DurableTaskWorker:
    """Single-worker polling/heartbeat harness over ``TaskManager``."""

    def __init__(
        self,
        worker_id: str,
        *,
        task_manager: TaskManager,
        lease_ttl_seconds: float | None = None,
    ) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        self._worker_id = worker_id
        self._task_manager = task_manager
        self._lease_ttl_seconds = lease_ttl_seconds

    @property
    def worker_id(self) -> str:
        """Stable identifier for this worker process."""
        return self._worker_id

    def poll_once(
        self,
        handler: Callable[[ClaimedTaskWork], None],
        *,
        lease_ttl_seconds: float | None = None,
        correlation_id: UUID | None = None,
    ) -> ClaimedTaskWork | None:
        """Claim one available task or resume work unit and invoke ``handler``."""
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else lease_ttl_seconds
        claimed = self._task_manager.claim_next_task(
            worker_id=self._worker_id,
            lease_ttl_seconds=ttl,
            correlation_id=correlation_id,
        )
        if claimed is None:
            return None
        handler(claimed)
        return claimed

    def heartbeat(
        self,
        claimed: ClaimedTaskWork,
        *,
        lease_ttl_seconds: float | None = None,
    ) -> TaskRecord:
        """Extend the lease held for ``claimed`` without changing its ``claim_epoch``."""
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else lease_ttl_seconds
        return self._task_manager.heartbeat_lease(
            claimed.task.task_id,
            worker_id=self._worker_id,
            claim_epoch=claimed.claim_epoch,
            lease_ttl_seconds=ttl,
        )
