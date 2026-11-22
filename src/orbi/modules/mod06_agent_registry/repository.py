"""MOD-06: PostgreSQL-backed Central Agent Registry repository."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod06_agent_registry.models import (
    AgentDefinition,
    AgentKind,
    AgentStatus,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_AGENT_COLUMNS = """
    agent_id,
    display_name,
    role_description,
    agent_kind,
    status,
    model_profile,
    max_steps_per_turn,
    max_tokens_per_turn,
    configured_tool_ids,
    configured_skill_ids,
    capabilities,
    metadata,
    created_at,
    updated_at
"""


def _row_to_agent(row: dict[str, Any]) -> AgentDefinition:
    return AgentDefinition(
        agent_id=row["agent_id"],
        display_name=row["display_name"],
        role_description=row["role_description"],
        agent_kind=AgentKind(row["agent_kind"]),
        status=AgentStatus(row["status"]),
        model_profile=row["model_profile"],
        max_steps_per_turn=row["max_steps_per_turn"],
        max_tokens_per_turn=row["max_tokens_per_turn"],
        configured_tool_ids=tuple(row["configured_tool_ids"] or ()),
        configured_skill_ids=tuple(row["configured_skill_ids"] or ()),
        capabilities=tuple(row["capabilities"] or ()),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class AgentRegistry:
    """Authoritative PostgreSQL repository for ``orbi_app.agent_definitions``."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        audit_service: AuditService | None = None,
    ) -> None:
        self._pools = pools
        self._audit_service = audit_service

    def register_agent(
        self,
        definition: AgentDefinition,
        *,
        actor: str = "system:registry",
        correlation_id: UUID | None = None,
    ) -> AgentDefinition:
        """Create or update an agent persona definition in PostgreSQL and audit to MOD-15."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                INSERT INTO orbi_app.agent_definitions (
                    agent_id,
                    display_name,
                    role_description,
                    agent_kind,
                    status,
                    model_profile,
                    max_steps_per_turn,
                    max_tokens_per_turn,
                    configured_tool_ids,
                    configured_skill_ids,
                    capabilities,
                    metadata
                )
                VALUES (
                    %(agent_id)s,
                    %(display_name)s,
                    %(role_description)s,
                    %(agent_kind)s,
                    %(status)s,
                    %(model_profile)s,
                    %(max_steps_per_turn)s,
                    %(max_tokens_per_turn)s,
                    %(configured_tool_ids)s,
                    %(configured_skill_ids)s,
                    %(capabilities)s,
                    %(metadata)s
                )
                ON CONFLICT (agent_id) DO UPDATE SET
                    display_name = EXCLUDED.display_name,
                    role_description = EXCLUDED.role_description,
                    agent_kind = EXCLUDED.agent_kind,
                    status = EXCLUDED.status,
                    model_profile = EXCLUDED.model_profile,
                    max_steps_per_turn = EXCLUDED.max_steps_per_turn,
                    max_tokens_per_turn = EXCLUDED.max_tokens_per_turn,
                    configured_tool_ids = EXCLUDED.configured_tool_ids,
                    configured_skill_ids = EXCLUDED.configured_skill_ids,
                    capabilities = EXCLUDED.capabilities,
                    metadata = EXCLUDED.metadata,
                    updated_at = now()
                RETURNING {_AGENT_COLUMNS}
                """,
                {
                    "agent_id": definition.agent_id,
                    "display_name": definition.display_name,
                    "role_description": definition.role_description,
                    "agent_kind": definition.agent_kind.value,
                    "status": definition.status.value,
                    "model_profile": definition.model_profile,
                    "max_steps_per_turn": definition.max_steps_per_turn,
                    "max_tokens_per_turn": definition.max_tokens_per_turn,
                    "configured_tool_ids": Jsonb(list(definition.configured_tool_ids)),
                    "configured_skill_ids": Jsonb(list(definition.configured_skill_ids)),
                    "capabilities": Jsonb(list(definition.capabilities)),
                    "metadata": Jsonb(dict(definition.metadata)),
                },
            ).fetchone()
            assert row is not None

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type="registry.agent.registered",
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "agent_id": row["agent_id"],
                        "agent_kind": row["agent_kind"],
                        "status": row["status"],
                        "configured_tool_ids": row["configured_tool_ids"],
                        "capabilities": row["capabilities"],
                    },
                    conn=conn,
                )

        return _row_to_agent(row)

    def get_agent_definition(
        self,
        agent_id: str,
        *,
        include_disabled: bool = False,
    ) -> AgentDefinition | None:
        """Fetch an agent definition by ``agent_id``, hiding disabled rows by default."""
        status_clause = "" if include_disabled else "AND status = 'ACTIVE'"
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_AGENT_COLUMNS}
                FROM orbi_app.agent_definitions
                WHERE agent_id = %(agent_id)s {status_clause}
                """,
                {"agent_id": agent_id.strip()},
            ).fetchone()
        return _row_to_agent(row) if row is not None else None

    def select_agent_candidates(
        self,
        *,
        agent_kind: AgentKind | str | None = None,
        capability: str | None = None,
        include_disabled: bool = False,
    ) -> list[AgentDefinition]:
        """List matching agent definitions filtered by status, kind, or capability."""
        clauses: list[str] = []
        params: dict[str, Any] = {}

        if not include_disabled:
            clauses.append("status = 'ACTIVE'")
        if agent_kind is not None:
            clauses.append("agent_kind = %(agent_kind)s")
            params["agent_kind"] = AgentKind(agent_kind).value
        if capability is not None:
            stripped_cap = capability.strip()
            if not stripped_cap:
                raise ValueError("capability filter must not be empty")
            clauses.append("capabilities @> %(capability_json)s")
            params["capability_json"] = Jsonb([stripped_cap])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_AGENT_COLUMNS}
                FROM orbi_app.agent_definitions
                {where_sql}
                ORDER BY agent_id ASC
                """,
                params,
            ).fetchall()
        return [_row_to_agent(row) for row in rows]

    def set_agent_status(
        self,
        agent_id: str,
        status: AgentStatus | str,
        *,
        actor: str = "system:registry",
        correlation_id: UUID | None = None,
    ) -> AgentDefinition:
        """Transition an agent persona between ``ACTIVE`` and ``DISABLED``."""
        normalized_status = AgentStatus(status)
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.agent_definitions
                SET status = %(status)s,
                    updated_at = now()
                WHERE agent_id = %(agent_id)s
                RETURNING {_AGENT_COLUMNS}
                """,
                {"agent_id": agent_id.strip(), "status": normalized_status.value},
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown agent_id: {agent_id!r}")

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type="registry.agent.status_changed",
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={"agent_id": row["agent_id"], "status": row["status"]},
                    conn=conn,
                )

        return _row_to_agent(row)
