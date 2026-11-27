"""MOD-07: PostgreSQL-backed Central Tool Registry repository."""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod07_tool_registry.models import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolStatus,
    ToolVerificationSpec,
    parse_semver,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod07_tool_registry")

_TOOL_COLUMNS = """
    tool_id,
    tool_version,
    status,
    display_name,
    description,
    adapter_type,
    isolation_zone,
    sensitivity_tier,
    input_schema,
    output_schema,
    semantic_argument_fields,
    volatile_argument_fields,
    idempotent,
    external_idempotency_mode,
    idempotency_window_seconds,
    reconciliation_probe_tool_id,
    timeout_ms,
    rate_limit_bucket,
    required_resource_relation,
    verification_spec,
    metadata,
    created_at,
    updated_at
"""


def _row_to_tool(row: dict[str, Any]) -> ToolDefinition:
    raw_verification_spec = row.get("verification_spec")
    return ToolDefinition(
        tool_id=row["tool_id"],
        tool_version=row["tool_version"],
        status=ToolStatus(row["status"]),
        display_name=row["display_name"],
        description=row["description"],
        adapter_type=AdapterType(row["adapter_type"]),
        isolation_zone=IsolationZone(row["isolation_zone"]),
        sensitivity_tier=SensitivityTier(row["sensitivity_tier"]),
        input_schema=dict(row["input_schema"]),
        output_schema=dict(row["output_schema"]),
        semantic_argument_fields=tuple(row["semantic_argument_fields"] or ()),
        volatile_argument_fields=tuple(row["volatile_argument_fields"] or ()),
        idempotent=bool(row["idempotent"]),
        external_idempotency_mode=ExternalIdempotencyMode(row["external_idempotency_mode"]),
        idempotency_window_seconds=row["idempotency_window_seconds"],
        reconciliation_probe_tool_id=row["reconciliation_probe_tool_id"],
        timeout_ms=row["timeout_ms"],
        rate_limit_bucket=row["rate_limit_bucket"],
        required_resource_relation=ResourceRelation(row["required_resource_relation"]),
        verification_spec=(
            ToolVerificationSpec.model_validate(raw_verification_spec)
            if raw_verification_spec is not None
            else None
        ),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class ToolRegistry:
    """Authoritative PostgreSQL repository for ``orbi_app.tool_definitions``."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        audit_service: AuditService | None = None,
    ) -> None:
        self._pools = pools
        self._audit_service = audit_service

    def register_tool(
        self,
        definition: ToolDefinition,
        *,
        actor: str = "system:registry",
        correlation_id: UUID | None = None,
    ) -> ToolDefinition:
        """Persist an immutable ``(tool_id, tool_version)`` definition.

        If the exact same ``(tool_id, tool_version)`` already exists with an identical
        contract payload, this returns the stored record idempotently. If any contract
        field differs, a ``ValueError`` is raised so callers must bump ``tool_version``.
        """
        with self._pools.app_connection() as conn:
            existing_row = conn.execute(
                f"""
                SELECT {_TOOL_COLUMNS}
                FROM orbi_app.tool_definitions
                WHERE tool_id = %(tool_id)s AND tool_version = %(tool_version)s
                """,
                {"tool_id": definition.tool_id, "tool_version": definition.tool_version},
            ).fetchone()

            if existing_row is not None:
                existing = _row_to_tool(existing_row)
                if existing.immutable_contract_payload() != definition.immutable_contract_payload():
                    raise ValueError(
                        f"Immutable tool contract conflict for "
                        f"{definition.tool_id}@{definition.tool_version}; bump tool_version"
                    )
                log_event(
                    _LOGGER,
                    logging.DEBUG,
                    "tool_registry.registered",
                    "Tool contract already registered (idempotent hit)",
                    module="MOD-07",
                    correlation_id=correlation_id,
                    metadata={
                        "tool_id": existing.tool_id,
                        "tool_version": existing.tool_version,
                        "sensitivity_tier": existing.sensitivity_tier.value,
                        "adapter_type": existing.adapter_type.value,
                        "idempotent_hit": True,
                    },
                )
                return existing

            if (
                definition.verification_spec is not None
                and definition.verification_spec.probe_tool_id is not None
            ):
                probe_id = definition.verification_spec.probe_tool_id
                probe_version = definition.verification_spec.probe_tool_version
                if probe_version is None:
                    raise ValueError(
                        f"Invalid verification_spec.probe_tool_id {probe_id!r}: "
                        "probe_tool_version must be explicitly pinned"
                    )
                probe_row = conn.execute(
                    f"""
                    SELECT {_TOOL_COLUMNS}
                    FROM orbi_app.tool_definitions
                    WHERE tool_id = %(probe_tool_id)s
                      AND tool_version = %(probe_tool_version)s
                      AND status = 'ACTIVE'
                    """,
                    {
                        "probe_tool_id": probe_id,
                        "probe_tool_version": probe_version,
                    },
                ).fetchone()
                if probe_row is None:
                    raise ValueError(
                        f"Invalid verification_spec probe {probe_id!r}@{probe_version!r}: "
                        "pinned probe version does not exist or is not ACTIVE in MOD-07"
                    )
                resolved_probe = _row_to_tool(probe_row)
                if resolved_probe.sensitivity_tier != SensitivityTier.READ_ONLY:
                    raise ValueError(
                        f"Invalid verification_spec probe {probe_id!r}@{probe_version!r}: "
                        f"probe tool must be READ_ONLY, got {resolved_probe.sensitivity_tier.value}"
                    )

            row = conn.execute(
                f"""
                INSERT INTO orbi_app.tool_definitions (
                    tool_id,
                    tool_version,
                    status,
                    display_name,
                    description,
                    adapter_type,
                    isolation_zone,
                    sensitivity_tier,
                    input_schema,
                    output_schema,
                    semantic_argument_fields,
                    volatile_argument_fields,
                    idempotent,
                    external_idempotency_mode,
                    idempotency_window_seconds,
                    reconciliation_probe_tool_id,
                    timeout_ms,
                    rate_limit_bucket,
                    required_resource_relation,
                    verification_spec,
                    metadata
                )
                VALUES (
                    %(tool_id)s,
                    %(tool_version)s,
                    %(status)s,
                    %(display_name)s,
                    %(description)s,
                    %(adapter_type)s,
                    %(isolation_zone)s,
                    %(sensitivity_tier)s,
                    %(input_schema)s,
                    %(output_schema)s,
                    %(semantic_argument_fields)s,
                    %(volatile_argument_fields)s,
                    %(idempotent)s,
                    %(external_idempotency_mode)s,
                    %(idempotency_window_seconds)s,
                    %(reconciliation_probe_tool_id)s,
                    %(timeout_ms)s,
                    %(rate_limit_bucket)s,
                    %(required_resource_relation)s,
                    %(verification_spec)s,
                    %(metadata)s
                )
                RETURNING {_TOOL_COLUMNS}
                """,
                {
                    "tool_id": definition.tool_id,
                    "tool_version": definition.tool_version,
                    "status": definition.status.value,
                    "display_name": definition.display_name,
                    "description": definition.description,
                    "adapter_type": definition.adapter_type.value,
                    "isolation_zone": definition.isolation_zone.value,
                    "sensitivity_tier": definition.sensitivity_tier.value,
                    "input_schema": Jsonb(dict(definition.input_schema)),
                    "output_schema": Jsonb(dict(definition.output_schema)),
                    "semantic_argument_fields": Jsonb(list(definition.semantic_argument_fields)),
                    "volatile_argument_fields": Jsonb(list(definition.volatile_argument_fields)),
                    "idempotent": definition.idempotent,
                    "external_idempotency_mode": definition.external_idempotency_mode.value,
                    "idempotency_window_seconds": definition.idempotency_window_seconds,
                    "reconciliation_probe_tool_id": definition.reconciliation_probe_tool_id,
                    "timeout_ms": definition.timeout_ms,
                    "rate_limit_bucket": definition.rate_limit_bucket,
                    "required_resource_relation": definition.required_resource_relation.value,
                    "verification_spec": (
                        Jsonb(definition.verification_spec.model_dump(mode="json"))
                        if definition.verification_spec is not None
                        else None
                    ),
                    "metadata": Jsonb(dict(definition.metadata)),
                },
            ).fetchone()
            assert row is not None

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type="registry.tool.registered",
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "tool_id": row["tool_id"],
                        "tool_version": row["tool_version"],
                        "sensitivity_tier": row["sensitivity_tier"],
                        "isolation_zone": row["isolation_zone"],
                        "adapter_type": row["adapter_type"],
                        "external_idempotency_mode": row["external_idempotency_mode"],
                    },
                    conn=conn,
                )

        registered = _row_to_tool(row)
        log_event(
            _LOGGER,
            logging.INFO,
            "tool_registry.registered",
            "Registered tool contract in MOD-07",
            module="MOD-07",
            correlation_id=correlation_id,
            metadata={
                "tool_id": registered.tool_id,
                "tool_version": registered.tool_version,
                "sensitivity_tier": registered.sensitivity_tier.value,
                "adapter_type": registered.adapter_type.value,
                "idempotent_hit": False,
            },
        )
        return registered

    def get_tool_definition(
        self,
        tool_id: str,
        version: str | None = None,
        *,
        include_disabled: bool = False,
    ) -> ToolDefinition | None:
        """Fetch an exact version or resolve the highest active semantic version."""
        cleaned_id = tool_id.strip()
        status_clause = "" if include_disabled else "AND status = 'ACTIVE'"
        with self._pools.app_connection() as conn:
            if version is not None:
                row = conn.execute(
                    f"""
                    SELECT {_TOOL_COLUMNS}
                    FROM orbi_app.tool_definitions
                    WHERE tool_id = %(tool_id)s
                      AND tool_version = %(tool_version)s
                      {status_clause}
                    """,
                    {"tool_id": cleaned_id, "tool_version": version.strip()},
                ).fetchone()
                return _row_to_tool(row) if row is not None else None

            rows = conn.execute(
                f"""
                SELECT {_TOOL_COLUMNS}
                FROM orbi_app.tool_definitions
                WHERE tool_id = %(tool_id)s {status_clause}
                """,
                {"tool_id": cleaned_id},
            ).fetchall()

        if not rows:
            return None
        candidates = [_row_to_tool(row) for row in rows]
        return max(candidates, key=lambda t: parse_semver(t.tool_version))

    def list_tools(self, *, include_disabled: bool = False) -> list[ToolDefinition]:
        """List registered tool definitions ordered deterministically by ID and SemVer."""
        where_clause = "" if include_disabled else "WHERE status = 'ACTIVE'"
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_TOOL_COLUMNS}
                FROM orbi_app.tool_definitions
                {where_clause}
                """
            ).fetchall()
        tools = [_row_to_tool(row) for row in rows]
        tools.sort(key=lambda t: (t.tool_id, parse_semver(t.tool_version)))
        return tools

    def get_tools_for_agent_config(
        self,
        configured_tool_ids: Sequence[str],
        *,
        include_disabled: bool = False,
    ) -> list[ToolDefinition]:
        """Resolve latest active tool definitions for configured IDs in order.

        Unknown or disabled tool IDs are omitted rather than guessed or fabricated.
        """
        started = time.monotonic()
        seen: set[str] = set()
        resolved: list[ToolDefinition] = []
        for raw_id in configured_tool_ids:
            cleaned = raw_id.strip()
            if not cleaned or cleaned in seen:
                continue
            seen.add(cleaned)
            tool = self.get_tool_definition(
                cleaned,
                version=None,
                include_disabled=include_disabled,
            )
            if tool is not None:
                resolved.append(tool)
        log_event(
            _LOGGER,
            logging.INFO,
            "tool_registry.catalog_resolved",
            "Resolved agent tool definitions from MOD-07 registry",
            module="MOD-07",
            duration_ms=(time.monotonic() - started) * 1000.0,
            metadata={
                "requested_count": len(seen),
                "resolved_count": len(resolved),
                "resolved_tool_ids": [t.tool_id for t in resolved],
            },
        )
        return resolved

    def set_tool_status(
        self,
        tool_id: str,
        version: str,
        status: ToolStatus | str,
        *,
        actor: str = "system:registry",
        correlation_id: UUID | None = None,
    ) -> ToolDefinition:
        """Transition a specific pinned tool version between lifecycle statuses."""
        normalized_status = ToolStatus(status)
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.tool_definitions
                SET status = %(status)s,
                    updated_at = now()
                WHERE tool_id = %(tool_id)s AND tool_version = %(tool_version)s
                RETURNING {_TOOL_COLUMNS}
                """,
                {
                    "tool_id": tool_id.strip(),
                    "tool_version": version.strip(),
                    "status": normalized_status.value,
                },
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown tool_id@version: {tool_id!r}@{version!r}")

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type="registry.tool.status_changed",
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "tool_id": row["tool_id"],
                        "tool_version": row["tool_version"],
                        "status": row["status"],
                    },
                    conn=conn,
                )

        updated = _row_to_tool(row)
        log_event(
            _LOGGER,
            logging.INFO,
            "tool_registry.status_changed",
            "Updated tool status in MOD-07",
            module="MOD-07",
            correlation_id=correlation_id,
            metadata={
                "tool_id": updated.tool_id,
                "tool_version": updated.tool_version,
                "status": updated.status.value,
            },
        )
        return updated
