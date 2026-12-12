"""MOD-15 Audit & Event Ledger service backed by ``orbi_app.audit_events``."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod15_audit.redaction import redact_audit_details


class AuditOutcome(StrEnum):
    """Allowed audit event outcomes enforced at both service and database layers."""

    INFO = "INFO"
    SUCCESS = "SUCCESS"
    DENIED = "DENIED"
    FAILURE = "FAILURE"


class VerificationAuditEventType(StrEnum):
    """Canonical MOD-15 audit event types for Verification Loop V1."""

    VERIFICATION_STARTED = "VERIFICATION_STARTED"
    VERIFICATION_PASSED = "VERIFICATION_PASSED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    VERIFICATION_UNVERIFIED = "VERIFICATION_UNVERIFIED"


_VERIFICATION_EVENT_OUTCOMES: dict[VerificationAuditEventType, AuditOutcome] = {
    VerificationAuditEventType.VERIFICATION_STARTED: AuditOutcome.INFO,
    VerificationAuditEventType.VERIFICATION_PASSED: AuditOutcome.SUCCESS,
    VerificationAuditEventType.VERIFICATION_FAILED: AuditOutcome.FAILURE,
    VerificationAuditEventType.VERIFICATION_UNVERIFIED: AuditOutcome.INFO,
}


class AuditService:
    """Append-only audit writer and reader for ``orbi_app.audit_events``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def record_event(
        self,
        *,
        correlation_id: UUID,
        event_type: str,
        actor: str,
        outcome: AuditOutcome | str = AuditOutcome.INFO,
        tenant_id: UUID | None = None,
        task_id: UUID | None = None,
        interaction_id: UUID | None = None,
        details: Mapping[str, Any] | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
        created_at: datetime | None = None,
    ) -> UUID:
        """Persist an immutable audit event, redacting sensitive details beforehand.

        If ``conn`` is supplied, the insert executes inside the caller's active
        transaction. Otherwise a connection is borrowed from ``app_pool``.
        When ``created_at`` is provided, it must be a timezone-aware ``datetime``
        (sourced from PostgreSQL wall-clock queries such as ``clock_timestamp()``)
        and is inserted explicitly instead of relying on transaction-start ``now()``.
        """
        if not event_type or not event_type.strip():
            raise ValueError("event_type must be a non-empty string")
        if not actor or not actor.strip():
            raise ValueError("actor must be a non-empty string")
        if created_at is not None and (
            not isinstance(created_at, datetime) or created_at.tzinfo is None
        ):
            raise ValueError("created_at must be a timezone-aware datetime when provided")

        normalized_outcome = AuditOutcome(outcome)
        audit_event_id = uuid4()
        redacted_details = redact_audit_details(dict(details) if details is not None else {})
        if not isinstance(redacted_details, dict):
            redacted_details = {"value": redacted_details}

        if created_at is not None:
            sql = """
                INSERT INTO orbi_app.audit_events (
                    audit_event_id,
                    tenant_id,
                    correlation_id,
                    task_id,
                    interaction_id,
                    event_type,
                    actor,
                    outcome,
                    details,
                    created_at
                )
                VALUES (
                    %(audit_event_id)s,
                    %(tenant_id)s,
                    %(correlation_id)s,
                    %(task_id)s,
                    %(interaction_id)s,
                    %(event_type)s,
                    %(actor)s,
                    %(outcome)s,
                    %(details)s,
                    %(created_at)s
                )
            """
        else:
            sql = """
                INSERT INTO orbi_app.audit_events (
                    audit_event_id,
                    tenant_id,
                    correlation_id,
                    task_id,
                    interaction_id,
                    event_type,
                    actor,
                    outcome,
                    details
                )
                VALUES (
                    %(audit_event_id)s,
                    %(tenant_id)s,
                    %(correlation_id)s,
                    %(task_id)s,
                    %(interaction_id)s,
                    %(event_type)s,
                    %(actor)s,
                    %(outcome)s,
                    %(details)s
                )
            """
        params: dict[str, Any] = {
            "audit_event_id": audit_event_id,
            "tenant_id": tenant_id,
            "correlation_id": correlation_id,
            "task_id": task_id,
            "interaction_id": interaction_id,
            "event_type": event_type.strip(),
            "actor": actor.strip(),
            "outcome": normalized_outcome.value,
            "details": Jsonb(redacted_details),
        }
        if created_at is not None:
            params["created_at"] = created_at

        if conn is not None:
            conn.execute(sql, params)
            return audit_event_id

        with self._pools.app_connection() as own_conn:
            own_conn.execute(sql, params)
        return audit_event_id

    def get_event(self, audit_event_id: UUID) -> dict[str, Any] | None:
        """Fetch a single audit event by primary key, or ``None`` if absent."""
        with self._pools.app_connection() as conn:
            return conn.execute(
                """
                SELECT
                    audit_event_id,
                    tenant_id,
                    correlation_id,
                    task_id,
                    interaction_id,
                    event_type,
                    actor,
                    outcome,
                    details,
                    created_at
                FROM orbi_app.audit_events
                WHERE audit_event_id = %s
                """,
                (audit_event_id,),
            ).fetchone()

    def record_verification_event(
        self,
        *,
        event_type: VerificationAuditEventType | str,
        correlation_id: UUID,
        tenant_id: UUID,
        task_id: UUID,
        actor: str,
        execution_id: UUID | None = None,
        verification_id: UUID | None = None,
        action_receipt_id: UUID | None = None,
        probe_receipt_id: UUID | None = None,
        scope: str | None = None,
        tool_id: str | None = None,
        probe_tool_id: str | None = None,
        verification_method: str | None = None,
        status: str | None = None,
        recoverable: bool | None = None,
        mismatch_reason: str | None = None,
        details: Mapping[str, Any] | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> UUID:
        """Persist a redacted verification audit event with standardized task/receipt linkage."""
        normalized_event = VerificationAuditEventType(event_type)
        outcome = _VERIFICATION_EVENT_OUTCOMES[normalized_event]
        payload: dict[str, Any] = dict(details or {})
        if execution_id is not None:
            payload["execution_id"] = str(execution_id)
        if verification_id is not None:
            payload["verification_id"] = str(verification_id)
        if action_receipt_id is not None:
            payload["action_receipt_id"] = str(action_receipt_id)
        if probe_receipt_id is not None:
            payload["probe_receipt_id"] = str(probe_receipt_id)
        if scope is not None:
            payload["scope"] = str(scope)
        if tool_id is not None:
            payload["tool_id"] = str(tool_id)
        if probe_tool_id is not None:
            payload["probe_tool_id"] = str(probe_tool_id)
        if verification_method is not None:
            payload["verification_method"] = str(verification_method)
        if status is not None:
            payload["status"] = str(status)
        if recoverable is not None:
            payload["recoverable"] = bool(recoverable)
        if mismatch_reason is not None:
            payload["mismatch_reason"] = str(mismatch_reason)
        return self.record_event(
            correlation_id=correlation_id,
            tenant_id=tenant_id,
            task_id=task_id,
            event_type=normalized_event.value,
            actor=actor,
            outcome=outcome,
            details=payload,
            conn=conn,
        )

    def list_by_correlation(self, correlation_id: UUID) -> list[dict[str, Any]]:
        """List audit events for a correlation ID in chronological order."""
        with self._pools.app_connection() as conn:
            return conn.execute(
                """
                SELECT
                    audit_event_id,
                    tenant_id,
                    correlation_id,
                    task_id,
                    interaction_id,
                    event_type,
                    actor,
                    outcome,
                    details,
                    created_at
                FROM orbi_app.audit_events
                WHERE correlation_id = %s
                ORDER BY created_at ASC, audit_event_id ASC
                """,
                (correlation_id,),
            ).fetchall()

    def list_by_task(
        self,
        task_id: UUID,
        *,
        event_types: tuple[str, ...] | None = None,
    ) -> list[dict[str, Any]]:
        """List audit events for a task ID in chronological order, optionally filtered by type."""
        with self._pools.app_connection() as conn:
            if event_types:
                return conn.execute(
                    """
                    SELECT
                        audit_event_id,
                        tenant_id,
                        correlation_id,
                        task_id,
                        interaction_id,
                        event_type,
                        actor,
                        outcome,
                        details,
                        created_at
                    FROM orbi_app.audit_events
                    WHERE task_id = %s AND event_type = ANY(%s)
                    ORDER BY created_at ASC, audit_event_id ASC
                    """,
                    (task_id, list(event_types)),
                ).fetchall()
            return conn.execute(
                """
                SELECT
                    audit_event_id,
                    tenant_id,
                    correlation_id,
                    task_id,
                    interaction_id,
                    event_type,
                    actor,
                    outcome,
                    details,
                    created_at
                FROM orbi_app.audit_events
                WHERE task_id = %s
                ORDER BY created_at ASC, audit_event_id ASC
                """,
                (task_id,),
            ).fetchall()
