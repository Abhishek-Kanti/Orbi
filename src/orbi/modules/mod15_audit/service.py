"""MOD-15 Audit & Event Ledger service backed by ``orbi_app.audit_events``."""

from __future__ import annotations

from collections.abc import Mapping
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
    ) -> UUID:
        """Persist an immutable audit event, redacting sensitive details beforehand.

        If ``conn`` is supplied, the insert executes inside the caller's active
        transaction. Otherwise a connection is borrowed from ``app_pool``.
        """
        if not event_type or not event_type.strip():
            raise ValueError("event_type must be a non-empty string")
        if not actor or not actor.strip():
            raise ValueError("actor must be a non-empty string")

        normalized_outcome = AuditOutcome(outcome)
        audit_event_id = uuid4()
        redacted_details = redact_audit_details(dict(details) if details is not None else {})
        if not isinstance(redacted_details, dict):
            redacted_details = {"value": redacted_details}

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
        params = {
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
