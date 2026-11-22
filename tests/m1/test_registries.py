"""Integration tests for M1 schemas, MOD-06 Agent Registry, and MOD-07 Tool Registry."""

from __future__ import annotations

from uuid import uuid4

import jsonschema
import pytest
from pydantic import ValidationError

from orbi.db.pool import DatabasePools
from orbi.modules.mod06_agent_registry import (
    AgentDefinition,
    AgentKind,
    AgentRegistry,
    AgentStatus,
)
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolStatus,
)
from orbi.modules.mod15_audit import AuditService

_LIST_NOTES_INPUT_SCHEMA = {
    "type": "object",
    "properties": {"query": {"type": "string"}, "limit": {"type": "integer", "minimum": 1}},
    "additionalProperties": False,
}
_LIST_NOTES_OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"notes": {"type": "array"}},
    "required": ["notes"],
}
_ADD_NOTE_INPUT_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {"type": "string", "minLength": 1},
        "body": {"type": "string"},
        "snapshot_epoch": {"type": "integer"},
    },
    "required": ["title", "body"],
    "additionalProperties": False,
}
_ADD_NOTE_OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"note_id": {"type": "string"}},
    "required": ["note_id"],
}


def test_m1_exact_schema_tables_without_m2_frontload(db_pools: DatabasePools) -> None:
    with db_pools.app_connection() as conn:
        rows = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'orbi_app' AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        ).fetchall()

    table_names = {row["table_name"] for row in rows}
    assert {
        "agent_definitions",
        "alembic_version",
        "audit_events",
        "authz_policy_state",
        "tenant_memberships",
        "tenants",
        "tool_definitions",
        "users",
    }.issubset(table_names)


def test_mod06_agent_registry_crud_filtering_and_audit(db_pools: DatabasePools) -> None:
    audit = AuditService(db_pools)
    registry = AgentRegistry(db_pools, audit_service=audit)
    suffix = uuid4().hex[:8]
    correlation_id = uuid4()
    cap_tag = f"cap_notes_{suffix}"

    manager_id = f"m1_mgr_{suffix}"
    notes_id = f"m1_notes_{suffix}"

    manager = AgentDefinition(
        agent_id=manager_id,
        display_name="Manager Agent",
        role_description="Coordinates multi-domain user tasks",
        agent_kind=AgentKind.MANAGER,
        capabilities=(f"planning_{suffix}",),
    )
    notes_agent = AgentDefinition(
        agent_id=notes_id,
        display_name="Personal Notes Agent",
        role_description="Reads and writes personal notes cleanly",
        agent_kind=AgentKind.SPECIALIST,
        configured_tool_ids=(f"m1_{suffix}.list_notes", f"m1_{suffix}.add_note"),
        capabilities=(cap_tag, f"list_{suffix}"),
        metadata={"owner_scope": "personal"},
    )

    saved_mgr = registry.register_agent(manager, actor="pytest:m1", correlation_id=correlation_id)
    saved_notes = registry.register_agent(
        notes_agent, actor="pytest:m1", correlation_id=correlation_id
    )

    assert saved_mgr.openfga_principal == f"agent:{manager_id}"
    assert saved_notes.configured_tool_ids == (
        f"m1_{suffix}.list_notes",
        f"m1_{suffix}.add_note",
    )

    updated_notes = registry.register_agent(
        AgentDefinition(
            agent_id=notes_id,
            display_name="Personal Notes Agent v2",
            role_description="Updated role description",
            agent_kind=AgentKind.SPECIALIST,
            configured_tool_ids=(f"m1_{suffix}.list_notes",),
            capabilities=(cap_tag,),
        ),
        actor="pytest:m1",
        correlation_id=correlation_id,
    )
    assert updated_notes.display_name == "Personal Notes Agent v2"
    assert updated_notes.configured_tool_ids == (f"m1_{suffix}.list_notes",)

    filtered_cap = registry.select_agent_candidates(capability=cap_tag)
    assert [a.agent_id for a in filtered_cap] == [notes_id]

    filtered_mgr = registry.select_agent_candidates(agent_kind=AgentKind.MANAGER)
    assert any(a.agent_id == manager_id for a in filtered_mgr)

    disabled = registry.set_agent_status(
        notes_id, AgentStatus.DISABLED, actor="pytest:m1", correlation_id=correlation_id
    )
    assert disabled.status == AgentStatus.DISABLED
    assert registry.get_agent_definition(notes_id) is None
    assert registry.get_agent_definition(notes_id, include_disabled=True) is not None

    with pytest.raises(KeyError):
        registry.set_agent_status(f"missing_{suffix}", AgentStatus.DISABLED)

    events = audit.list_by_correlation(correlation_id)
    assert [e["event_type"] for e in events] == [
        "registry.agent.registered",
        "registry.agent.registered",
        "registry.agent.registered",
        "registry.agent.status_changed",
    ]


def test_mod07_tool_definition_validation_rules() -> None:
    with pytest.raises(ValidationError, match="Invalid JSON Schema"):
        ToolDefinition(
            tool_id="notes.bad_schema",
            tool_version="1.0.0",
            display_name="Bad",
            description="Invalid JSON Schema type",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            input_schema={"type": "not_a_json_type"},
            output_schema=_LIST_NOTES_OUTPUT_SCHEMA,
        )

    with pytest.raises(ValidationError, match="overlap"):
        ToolDefinition(
            tool_id="notes.overlap_args",
            tool_version="1.0.0",
            display_name="Overlap",
            description="Semantic and volatile fields must stay disjoint",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            input_schema=_ADD_NOTE_INPUT_SCHEMA,
            output_schema=_ADD_NOTE_OUTPUT_SCHEMA,
            semantic_argument_fields=("title", "snapshot_epoch"),
            volatile_argument_fields=("snapshot_epoch",),
        )

    with pytest.raises(ValidationError, match="reconciliation_probe_tool_id"):
        ToolDefinition(
            tool_id="notes.missing_probe",
            tool_version="1.0.0",
            display_name="Probe Missing",
            description="Requires probe tool ID",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
            input_schema=_ADD_NOTE_INPUT_SCHEMA,
            output_schema=_ADD_NOTE_OUTPUT_SCHEMA,
            external_idempotency_mode=ExternalIdempotencyMode.RECONCILABLE_READ_PROBE,
        )


def test_mod07_tool_registry_versioning_immutability_and_config_resolution(
    db_pools: DatabasePools,
) -> None:
    audit = AuditService(db_pools)
    registry = ToolRegistry(db_pools, audit_service=audit)
    ns = f"m1_{uuid4().hex[:8]}"
    correlation_id = uuid4()

    list_id = f"{ns}.list_notes"
    add_id = f"{ns}.add_note"
    disabled_id = f"{ns}.disabled_tool"

    list_v1 = ToolDefinition(
        tool_id=list_id,
        tool_version="1.2.0",
        display_name="List Notes",
        description="Read personal notes",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema=_LIST_NOTES_INPUT_SCHEMA,
        output_schema=_LIST_NOTES_OUTPUT_SCHEMA,
        idempotent=True,
    )
    list_v10 = ToolDefinition(
        tool_id=list_id,
        tool_version="1.10.0",
        display_name="List Notes",
        description="Read personal notes v1.10",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema=_LIST_NOTES_INPUT_SCHEMA,
        output_schema=_LIST_NOTES_OUTPUT_SCHEMA,
        idempotent=True,
    )
    add_v1 = ToolDefinition(
        tool_id=add_id,
        tool_version="1.0.0",
        display_name="Add Note",
        description="Append a personal note",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_ADD_NOTE_INPUT_SCHEMA,
        output_schema=_ADD_NOTE_OUTPUT_SCHEMA,
        semantic_argument_fields=("title", "body"),
        volatile_argument_fields=("snapshot_epoch",),
        external_idempotency_mode=ExternalIdempotencyMode.RECONCILABLE_READ_PROBE,
        reconciliation_probe_tool_id=list_id,
    )
    disabled_v1 = ToolDefinition(
        tool_id=disabled_id,
        tool_version="1.0.0",
        status=ToolStatus.DISABLED,
        display_name="Disabled Tool",
        description="Should not be returned to active config resolution",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema=_LIST_NOTES_INPUT_SCHEMA,
        output_schema=_LIST_NOTES_OUTPUT_SCHEMA,
    )

    stored_list_v1 = registry.register_tool(
        list_v1, actor="pytest:m1", correlation_id=correlation_id
    )
    assert stored_list_v1.required_resource_relation == ResourceRelation.READER
    assert stored_list_v1.openfga_object == f"tool:{list_id}"

    # Idempotent identical re-registration succeeds cleanly
    assert registry.register_tool(list_v1).tool_version == "1.2.0"

    # Mutating contract without bumping tool_version fails closed
    with pytest.raises(ValueError, match="Immutable tool contract conflict"):
        registry.register_tool(
            ToolDefinition(
                tool_id=list_id,
                tool_version="1.2.0",
                display_name="List Notes Tampered",
                description="Read personal notes",
                adapter_type=AdapterType.NATIVE_PYTHON,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.READ_ONLY,
                input_schema=_LIST_NOTES_INPUT_SCHEMA,
                output_schema=_LIST_NOTES_OUTPUT_SCHEMA,
                idempotent=True,
            )
        )

    registry.register_tool(list_v10, actor="pytest:m1", correlation_id=correlation_id)
    stored_add = registry.register_tool(add_v1, actor="pytest:m1", correlation_id=correlation_id)
    registry.register_tool(disabled_v1, actor="pytest:m1", correlation_id=correlation_id)

    assert stored_add.required_resource_relation == ResourceRelation.WRITER
    stored_add.validate_arguments({"title": "Groceries", "body": "Milk"})
    with pytest.raises(jsonschema.ValidationError):
        stored_add.validate_arguments({"title": "", "body": "Milk", "unexpected": True})

    # SemVer comparison resolves 1.10.0 > 1.2.0
    latest_list = registry.get_tool_definition(list_id)
    assert latest_list is not None
    assert latest_list.tool_version == "1.10.0"

    # Agent config resolution strips disabled & nonexistent tools
    resolved = registry.get_tools_for_agent_config(
        [add_id, disabled_id, f"{ns}.invented_tool", list_id, add_id]
    )
    assert [(t.tool_id, t.tool_version) for t in resolved] == [
        (add_id, "1.0.0"),
        (list_id, "1.10.0"),
    ]

    updated_add = registry.set_tool_status(
        add_id, "1.0.0", ToolStatus.DISABLED, actor="pytest:m1", correlation_id=correlation_id
    )
    assert updated_add.status == ToolStatus.DISABLED
    assert registry.get_tool_definition(add_id) is None

    events = audit.list_by_correlation(correlation_id)
    assert [e["event_type"] for e in events] == [
        "registry.tool.registered",
        "registry.tool.registered",
        "registry.tool.registered",
        "registry.tool.registered",
        "registry.tool.status_changed",
    ]
