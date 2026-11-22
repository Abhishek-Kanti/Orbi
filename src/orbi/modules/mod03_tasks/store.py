"""MOD-03: PostgreSQL-backed ``TaskStatePort`` implementation."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

import psycopg

from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks.contracts import TaskExecutionSnapshot, TaskStatus
from orbi.modules.mod03_tasks.errors import TaskNotFoundError
from orbi.modules.mod15_audit import AuditOutcome, AuditService


class PostgresTaskStateStore:
    """Authoritative PostgreSQL implementation of ``TaskStatePort`` for MOD-08."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        audit_service: AuditService | None = None,
    ) -> None:
        self._pools = pools
        self._audit_service = audit_service

    def get_task_snapshot(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> TaskExecutionSnapshot | None:
        """Fetch current task execution snapshot (within ``conn`` if supplied)."""
        if conn is not None:
            return self._select_snapshot(conn, task_id)
        with self._pools.app_connection() as owned_conn:
            return self._select_snapshot(owned_conn, task_id)

    def mark_cancelled_after_external_commit(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> None:
        """Transition task to ``CANCELLED_AFTER_EXTERNAL_COMMIT`` after post-dispatch race."""
        if conn is not None:
            self._apply_cancelled_after_commit(conn, task_id)
            return
        with self._pools.app_connection() as owned_conn:
            self._apply_cancelled_after_commit(owned_conn, task_id)

    def _select_snapshot(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        task_id: UUID,
    ) -> TaskExecutionSnapshot | None:
        row = conn.execute(
            """
            SELECT
                task_id,
                tenant_id,
                owner_principal,
                execution_id,
                status,
                task_version,
                claim_epoch,
                claimed_by_worker_id,
                lease_expires_at,
                cancellation_requested,
                resume_token_id,
                expires_at
            FROM orbi_app.tasks
            WHERE task_id = %s
            """,
            (task_id,),
        ).fetchone()
        if row is None:
            return None
        return TaskExecutionSnapshot(
            task_id=row["task_id"],
            tenant_id=row["tenant_id"],
            owner_principal=row["owner_principal"],
            execution_id=row["execution_id"],
            status=TaskStatus(row["status"]),
            task_version=int(row["task_version"]),
            claim_epoch=int(row["claim_epoch"]),
            claimed_by_worker_id=row["claimed_by_worker_id"],
            lease_expires_at=row["lease_expires_at"],
            cancellation_requested=bool(row["cancellation_requested"]),
            resume_token_id=row["resume_token_id"],
            expires_at=row["expires_at"],
        )

    def _apply_cancelled_after_commit(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        task_id: UUID,
    ) -> None:
        row = conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = %s,
                task_version = task_version + 1,
                cancellation_requested = TRUE,
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                active_interaction_id = NULL,
                resume_token_id = NULL,
                updated_at = now()
            WHERE task_id = %s
            RETURNING tenant_id, task_version
            """,
            (TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT.value, task_id),
        ).fetchone()
        if row is None:
            raise TaskNotFoundError(f"Unknown task_id: {task_id}")

        conn.execute(
            """
            UPDATE orbi_app.interaction_requests
            SET status = 'CANCELLED',
                interaction_version = interaction_version + 1,
                updated_at = now()
            WHERE task_id = %s
              AND status = 'PENDING'
            """,
            (task_id,),
        )
        conn.execute(
            """
            UPDATE orbi_app.approval_requests
            SET status = 'INVALIDATED',
                invalidation_reason = 'TASK_CANCELLED_AFTER_EXTERNAL_COMMIT',
                updated_at = now()
            WHERE task_id = %s
              AND status IN ('PENDING', 'APPROVED')
            """,
            (task_id,),
        )
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'SUPERSEDED',
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE task_id = %s
              AND event_type IN ('RESUME_TASK', 'SUSPENDED_WAITING_FOR_USER')
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (task_id,),
        )

        if self._audit_service is not None:
            self._audit_service.record_event(
                correlation_id=uuid4(),
                tenant_id=row["tenant_id"],
                task_id=task_id,
                event_type="task.cancelled_after_external_commit",
                actor="system:mod03_store",
                outcome=AuditOutcome.SUCCESS,
                details={"task_version": int(row["task_version"])},
                conn=conn,
            )
