"""MOD-14: Desktop tool definitions (MOD-07) and governed MOD-08 adapters."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID

from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
)
from orbi.modules.mod08_gateway import (
    SafeRetryableToolError,
    TerminalToolError,
    ToolExecutionContext,
    ToolExecutionGateway,
)
from orbi.modules.mod14_windows.client import (
    CompanionUncertainOutcomeError,
    WindowsCompanionClient,
)
from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
)

DESKTOP_LIST_WINDOWS_ID = "desktop.list_windows"
DESKTOP_INSPECT_WINDOW_ID = "desktop.inspect_window"
DESKTOP_LAUNCH_APP_ID = "desktop.launch_app"
DESKTOP_ACTIVATE_WINDOW_ID = "desktop.activate_window"
DESKTOP_CLOSE_WINDOW_ID = "desktop.close_window"
DESKTOP_INSPECT_CONTROLS_ID = "desktop.inspect_controls"
DESKTOP_CLICK_CONTROL_ID = "desktop.click_control"
DESKTOP_FOCUS_CONTROL_ID = "desktop.focus_control"
DESKTOP_READ_CONTROL_ID = "desktop.read_control"
DESKTOP_SET_CONTROL_VALUE_ID = "desktop.set_control_value"
DESKTOP_SELECT_ITEM_ID = "desktop.select_item"
DESKTOP_INSPECT_VISUAL_TARGET_ID = "desktop.inspect_visual_target"
DESKTOP_CLICK_VISUAL_TARGET_ID = "desktop.click_visual_target"
DESKTOP_KILL_SWITCH_ID = "desktop.kill_switch"

FS_LIST_DIRECTORY_ID = "fs.list_directory"
FS_GET_FILE_METADATA_ID = "fs.get_file_metadata"
FS_GET_LATEST_FILE_ID = "fs.get_latest_file"

ALL_DESKTOP_TOOL_IDS: tuple[str, ...] = (
    DESKTOP_LIST_WINDOWS_ID,
    DESKTOP_INSPECT_WINDOW_ID,
    DESKTOP_LAUNCH_APP_ID,
    DESKTOP_ACTIVATE_WINDOW_ID,
    DESKTOP_CLOSE_WINDOW_ID,
    DESKTOP_INSPECT_CONTROLS_ID,
    DESKTOP_CLICK_CONTROL_ID,
    DESKTOP_FOCUS_CONTROL_ID,
    DESKTOP_READ_CONTROL_ID,
    DESKTOP_SET_CONTROL_VALUE_ID,
    DESKTOP_SELECT_ITEM_ID,
    DESKTOP_INSPECT_VISUAL_TARGET_ID,
    DESKTOP_CLICK_VISUAL_TARGET_ID,
    DESKTOP_KILL_SWITCH_ID,
)

ALL_FS_TOOL_IDS: tuple[str, ...] = (
    FS_LIST_DIRECTORY_ID,
    FS_GET_FILE_METADATA_ID,
    FS_GET_LATEST_FILE_ID,
)

ALL_COMPANION_TOOL_IDS: tuple[str, ...] = ALL_DESKTOP_TOOL_IDS + ALL_FS_TOOL_IDS


def default_desktop_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user desktop resource ID for MOD-08 / OpenFGA Stage-2 checks."""
    return f"desktop_user_{user_id.hex}"


def default_fs_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user governed filesystem resource ID for MOD-08 / OpenFGA checks."""
    return f"fs_user_{user_id.hex}"


_WINDOW_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "hwnd": {"type": "integer"},
        "pid": {"type": "integer"},
        "title": {"type": "string"},
        "class_name": {"type": "string"},
        "process_name": {"type": "string"},
        "rect": {"type": "object"},
        "is_foreground": {"type": "boolean"},
        "is_minimized": {"type": "boolean"},
        "is_enabled": {"type": "boolean"},
        "is_visible": {"type": "boolean"},
        "is_cloaked": {"type": "boolean"},
        "window_state": {"type": "string"},
        "accessible": {"type": "boolean"},
        "inaccessible_reason": {"type": "string"},
        "host_process_name": {"type": "string"},
        "automation_allowed": {"type": "boolean"},
    },
    "required": ["hwnd", "pid", "title", "process_name"],
}

_CONTROL_TARGET_PROPS: dict[str, Any] = {
    "hwnd": {"type": "integer", "minimum": 1},
    "snapshot_id": {
        "type": "string",
        "minLength": 1,
        "maxLength": 64,
        "description": "Snapshot ID returned by desktop.inspect_controls.",
    },
    "ref_id": {
        "type": "string",
        "minLength": 1,
        "maxLength": 64,
        "description": "Stable UIA control reference (e.g. ctrl_001) from snapshot_id.",
    },
    "control_name": {"type": "string", "minLength": 1, "maxLength": 200},
    "control_type": {"type": "string", "minLength": 1, "maxLength": 64},
    "automation_id": {"type": "string", "minLength": 1, "maxLength": 160},
}


def build_desktop_list_windows_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_LIST_WINDOWS_ID,
        tool_version="1.1.0",
        display_name="Desktop List Windows",
        description=(
            "Enumerate top-level running Windows applications with visibility state "
            "(visible/minimized/hidden), accessibility, and automation_allowed flags."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "app_name": {"type": "string", "minLength": 1, "maxLength": 128},
                "title_contains": {"type": "string", "minLength": 1, "maxLength": 200},
                "include_hidden": {"type": "boolean"},
                "include_minimized": {"type": "boolean"},
                "automation_only": {"type": "boolean"},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "windows": {"type": "array"},
                "count": {"type": "integer"},
                "visible_count": {"type": "integer"},
                "minimized_count": {"type": "integer"},
                "hidden_count": {"type": "integer"},
                "inaccessible_count": {"type": "integer"},
                "filtered_out_count": {"type": "integer"},
                "enumeration_complete": {"type": "boolean"},
                "allowed_apps": {"type": "array"},
            },
            "required": ["tier", "windows", "count"],
            "additionalProperties": False,
        },
    )


def build_desktop_inspect_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_INSPECT_WINDOW_ID,
        tool_version="1.1.0",
        display_name="Desktop Inspect Window",
        description="Inspect native metadata for an authorized window (or active foreground window).",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "hwnd": {"type": "integer", "minimum": 1},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_launch_app_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_LAUNCH_APP_ID,
        tool_version="1.1.0",
        display_name="Desktop Launch App",
        description=(
            "Launch an allowlisted Windows app (e.g. Notepad, Calculator, File Explorer, "
            "Task Manager, Microsoft Edge, VS Code) and wait until its window is ready. "
            "Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": {
                "app_name": {"type": "string", "minLength": 1, "maxLength": 128},
                "file_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "wait_timeout_seconds": {"type": "number", "minimum": 1.0, "maximum": 20.0},
            },
            "required": ["app_name"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "launched": {"type": "boolean"},
                "launched_pid": {"type": "integer"},
                "readiness_status": {"type": "string"},
                "reused_existing_window": {"type": "boolean"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "launched", "launched_pid", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_activate_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_ACTIVATE_WINDOW_ID,
        tool_version="1.1.0",
        display_name="Desktop Activate Window",
        description="Restore and bring an authorized running application window to the foreground.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "hwnd": {"type": "integer", "minimum": 1},
            },
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "activated": {"type": "boolean"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "activated", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_close_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_CLOSE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Close Window",
        description="Safely close an authorized application window via WM_CLOSE. Requires human approval under ADR-004.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": {
                "hwnd": {"type": "integer", "minimum": 1},
                "wait_timeout_seconds": {"type": "number", "minimum": 0.3, "maximum": 10.0},
            },
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "hwnd": {"type": "integer"},
                "title": {"type": "string"},
                "process_name": {"type": "string"},
                "close_requested": {"type": "boolean"},
                "closed": {"type": "boolean"},
            },
            "required": ["tier", "hwnd", "close_requested", "closed"],
            "additionalProperties": False,
        },
    )


def build_desktop_inspect_controls_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_INSPECT_CONTROLS_ID,
        tool_version="1.1.0",
        display_name="Desktop Inspect UIA Controls",
        description=(
            "Inspect accessible Windows UI Automation (UIA) controls in an authorized window and "
            "return a snapshot_id with stable control ref_ids."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "hwnd": {"type": "integer", "minimum": 1},
                "max_controls": {"type": "integer", "minimum": 1, "maximum": 120},
                "control_type": {"type": "string", "minLength": 1, "maxLength": 64},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "snapshot_id": {"type": "string"},
                "window": _WINDOW_SCHEMA,
                "controls": {"type": "array"},
                "count": {"type": "integer"},
            },
            "required": ["tier", "snapshot_id", "window", "controls", "count"],
            "additionalProperties": False,
        },
    )


def build_desktop_click_control_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_CLICK_CONTROL_ID,
        tool_version="1.0.0",
        display_name="Desktop Click UIA Control",
        description=(
            "Click/invoke a uniquely identified UIA control by snapshot_id+ref_id inside an authorized window. "
            "Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": dict(_CONTROL_TARGET_PROPS),
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "clicked": {"type": "boolean"},
                "method": {"type": "string"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "target_ref": {"type": "string"},
                "control_type": {"type": "string"},
                "control_name": {"type": "string"},
            },
            "required": ["tier", "clicked", "hwnd", "target_ref"],
            "additionalProperties": False,
        },
    )


def build_desktop_focus_control_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_FOCUS_CONTROL_ID,
        tool_version="1.1.0",
        display_name="Desktop Focus UIA Control",
        description="Set keyboard focus on a uniquely identified UIA control inside an authorized window.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": dict(_CONTROL_TARGET_PROPS),
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "focused": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "target_ref": {"type": "string"},
                "control_type": {"type": "string"},
                "control_name": {"type": "string"},
            },
            "required": ["tier", "focused", "hwnd", "target_ref"],
            "additionalProperties": False,
        },
    )


def build_desktop_read_control_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_READ_CONTROL_ID,
        tool_version="1.0.0",
        display_name="Desktop Read UIA Control",
        description="Read accessible text/value from a uniquely identified non-password UIA control.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": dict(_CONTROL_TARGET_PROPS),
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "target_ref": {"type": "string"},
                "control_type": {"type": "string"},
                "control_name": {"type": "string"},
                "value": {"type": "string"},
                "value_length": {"type": "integer"},
            },
            "required": ["tier", "hwnd", "target_ref", "value", "value_length"],
            "additionalProperties": False,
        },
    )


def build_desktop_set_control_value_definition() -> ToolDefinition:
    props = dict(_CONTROL_TARGET_PROPS)
    props["value"] = {"type": "string", "maxLength": 4000}
    return ToolDefinition(
        tool_id=DESKTOP_SET_CONTROL_VALUE_ID,
        tool_version="1.1.0",
        display_name="Desktop Set UIA Control Value",
        description=(
            "Set, replace, or clear text/value in a uniquely identified editable UIA control "
            "inside an authorized window and verify live read-back. Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": props,
            "required": ["hwnd", "value"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "updated": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "fallback_used": {"type": "boolean"},
                "method": {"type": "string"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "target_ref": {"type": "string"},
                "control_type": {"type": "string"},
                "value_length": {"type": "integer"},
                "read_back_length": {"type": "integer"},
            },
            "required": ["tier", "updated", "hwnd", "target_ref", "value_length"],
            "additionalProperties": False,
        },
    )


def build_desktop_select_item_definition() -> ToolDefinition:
    props = dict(_CONTROL_TARGET_PROPS)
    props["item_name"] = {"type": "string", "minLength": 1, "maxLength": 200}
    return ToolDefinition(
        tool_id=DESKTOP_SELECT_ITEM_ID,
        tool_version="1.0.0",
        display_name="Desktop Select UIA Item",
        description=(
            "Select a uniquely identified item in a menu, list, tab, or combo box inside an authorized window. "
            "Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": props,
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "selected": {"type": "boolean"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "target_ref": {"type": "string"},
                "selected_item": {"type": "string"},
            },
            "required": ["tier", "selected", "hwnd", "target_ref", "selected_item"],
            "additionalProperties": False,
        },
    )


def build_desktop_inspect_visual_target_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_INSPECT_VISUAL_TARGET_ID,
        tool_version="1.1.0",
        display_name="Desktop Inspect Visual Target (Vision Fallback)",
        description=(
            "Tier 3 Vision fallback ONLY when Native and UIA cannot locate a custom-rendered control. "
            "Captures the active authorized application window and returns a validated visual target_id, "
            "bounding box, and confidence score, or a structured safe-stop reason below threshold."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "target_description": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 200,
                    "description": "Natural-language description of the custom-rendered control inside the active window.",
                },
                "hwnd": {"type": "integer", "minimum": 1},
                "min_confidence": {"type": "number", "minimum": 0.5, "maximum": 0.99},
            },
            "required": ["target_description"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "provider": {"type": "string"},
                "snapshot_id": {"type": "string"},
                "captured_at": {"type": "string"},
                "expires_at": {"type": "string"},
                "target_description": {"type": "string"},
                "threshold": {"type": "number"},
                "matched": {"type": "boolean"},
                "actionable": {"type": "boolean"},
                "target_id": {"type": "string"},
                "confidence": {"type": "number"},
                "candidate_count": {"type": "integer"},
                "safe_stop_code": {"type": "string"},
                "safe_stop_reason": {"type": "string"},
                "window": _WINDOW_SCHEMA,
                "image": {"type": "object"},
                "target": {"type": "object"},
                "candidates": {"type": "array"},
            },
            "required": [
                "tier",
                "provider",
                "snapshot_id",
                "matched",
                "actionable",
                "threshold",
                "window",
                "image",
            ],
            "additionalProperties": False,
        },
    )


def build_desktop_click_visual_target_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_CLICK_VISUAL_TARGET_ID,
        tool_version="1.0.0",
        display_name="Desktop Click Visual Target (Vision Fallback)",
        description=(
            "Tier 3 Vision fallback: click a uniquely identified visual target returned by "
            "desktop.inspect_visual_target (by hwnd, snapshot_id, and target_id — never raw coordinates) "
            "and verify post-action visual state. Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": {
                "hwnd": {"type": "integer", "minimum": 1},
                "snapshot_id": {"type": "string", "minLength": 1, "maxLength": 64},
                "target_id": {"type": "string", "minLength": 1, "maxLength": 64},
            },
            "required": ["hwnd", "snapshot_id", "target_id"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "clicked": {"type": "boolean"},
                "hwnd": {"type": "integer"},
                "process_name": {"type": "string"},
                "snapshot_id": {"type": "string"},
                "target_id": {"type": "string"},
                "target_description": {"type": "string"},
                "confidence": {"type": "number"},
                "verification": {"type": "object"},
            },
            "required": [
                "tier",
                "clicked",
                "hwnd",
                "snapshot_id",
                "target_id",
                "confidence",
                "verification",
            ],
            "additionalProperties": False,
        },
    )


def build_fs_list_directory_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_LIST_DIRECTORY_ID,
        tool_version="1.0.0",
        display_name="Filesystem List Directory",
        description=(
            "List compact file and folder metadata inside an approved user directory "
            "(downloads, documents, desktop) sorted by modification time, name, or size."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "root": {
                    "type": "string",
                    "enum": ["downloads", "documents", "desktop"],
                    "description": "Approved user directory root.",
                },
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "sort_by": {
                    "type": "string",
                    "enum": ["modified_desc", "modified_asc", "name_asc", "name_desc", "size_desc"],
                },
                "entry_type": {"type": "string", "enum": ["all", "file", "directory"]},
                "extension": {"type": "string", "minLength": 1, "maxLength": 32},
                "name_contains": {"type": "string", "minLength": 1, "maxLength": 160},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "root": {"type": "string"},
                "relative_path": {"type": "string"},
                "sort_by": {"type": "string"},
                "entries": {"type": "array"},
                "count": {"type": "integer"},
                "total_matched": {"type": "integer"},
                "scanned_count": {"type": "integer"},
                "truncated": {"type": "boolean"},
                "inaccessible_count": {"type": "integer"},
                "skipped_unsafe_symlinks": {"type": "integer"},
                "approved_roots": {"type": "array"},
            },
            "required": ["tier", "root", "entries", "count"],
            "additionalProperties": False,
        },
    )


def build_fs_get_file_metadata_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_GET_FILE_METADATA_ID,
        tool_version="1.0.0",
        display_name="Filesystem Get File Metadata",
        description=(
            "Read compact metadata (name, size, timestamps, type; never file contents) for a "
            "file or folder inside an approved user root (downloads, documents, desktop)."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "root": {
                    "type": "string",
                    "enum": ["downloads", "documents", "desktop"],
                },
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
            },
            "required": ["root", "relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "root": {"type": "string"},
                "entry": {"type": "object"},
            },
            "required": ["tier", "root", "entry"],
            "additionalProperties": False,
        },
    )


def build_fs_get_latest_file_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_GET_LATEST_FILE_ID,
        tool_version="1.0.0",
        display_name="Filesystem Get Latest File",
        description=(
            "Return metadata for the most recently modified file(s) inside an approved user "
            "directory (downloads, documents, desktop)."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "root": {
                    "type": "string",
                    "enum": ["downloads", "documents", "desktop"],
                },
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "extension": {"type": "string", "minLength": 1, "maxLength": 32},
                "include_directories": {"type": "boolean"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "root": {"type": "string"},
                "relative_path": {"type": "string"},
                "found": {"type": "boolean"},
                "latest": {"type": ["object", "null"]},
                "entries": {"type": "array"},
                "count": {"type": "integer"},
                "total_matched": {"type": "integer"},
                "inaccessible_count": {"type": "integer"},
                "skipped_unsafe_symlinks": {"type": "integer"},
                "truncated": {"type": "boolean"},
                "approved_roots": {"type": "array"},
            },
            "required": ["tier", "root", "found", "entries", "count"],
            "additionalProperties": False,
        },
    )


def build_desktop_kill_switch_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_KILL_SWITCH_ID,
        tool_version="1.0.0",
        display_name="Desktop Emergency Kill-Switch",
        description="Immediately engage the Windows Companion kill-switch to halt all further desktop actions.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "reason": {"type": "string", "minLength": 1, "maxLength": 300},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "kill_switch": {"type": "object"},
            },
            "required": ["tier", "kill_switch"],
            "additionalProperties": False,
        },
    )


def _wrap_companion_call(
    fn: Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]],
    *,
    allow_retry: bool,
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _adapter(ctx: ToolExecutionContext, arguments: Mapping[str, Any]) -> dict[str, Any]:
        try:
            return fn(ctx, arguments)
        except CompanionSecurityError as exc:
            raise TerminalToolError(str(exc), error_code=exc.error_code) from exc
        except CompanionUncertainOutcomeError as exc:
            if allow_retry:
                raise SafeRetryableToolError(str(exc), error_code=exc.error_code) from exc
            # For non-idempotent desktop writes, propagate to MOD-08 so the receipt is marked
            # UNKNOWN_OUTCOME and escalates cleanly instead of falsely reporting terminal failure.
            raise
        except CompanionOperationError as exc:
            if allow_retry and exc.retryable:
                raise SafeRetryableToolError(str(exc), error_code=exc.error_code) from exc
            raise TerminalToolError(str(exc), error_code=exc.error_code) from exc

    return _adapter


def _target_kwargs(args: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "hwnd": int(args["hwnd"]),
        "snapshot_id": str(args["snapshot_id"]) if args.get("snapshot_id") else None,
        "ref_id": str(args["ref_id"]) if args.get("ref_id") else None,
        "control_name": str(args["control_name"]) if args.get("control_name") else None,
        "control_type": str(args["control_type"]) if args.get("control_type") else None,
        "automation_id": str(args["automation_id"]) if args.get("automation_id") else None,
    }


def register_windows_companion_tools(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    companion_client: WindowsCompanionClient,
    *,
    actor: str = "system:windows_companion_tools",
    correlation_id: UUID | None = None,
) -> dict[str, ToolDefinition]:
    """Register all 12 MOD-14 desktop tools in MOD-07 and bind their HTTP adapters into MOD-08."""
    definitions = (
        build_desktop_list_windows_definition(),
        build_desktop_inspect_window_definition(),
        build_desktop_launch_app_definition(),
        build_desktop_activate_window_definition(),
        build_desktop_close_window_definition(),
        build_desktop_inspect_controls_definition(),
        build_desktop_click_control_definition(),
        build_desktop_focus_control_definition(),
        build_desktop_read_control_definition(),
        build_desktop_set_control_value_definition(),
        build_desktop_select_item_definition(),
        build_desktop_inspect_visual_target_definition(),
        build_desktop_click_visual_target_definition(),
        build_desktop_kill_switch_definition(),
        build_fs_list_directory_definition(),
        build_fs_get_file_metadata_definition(),
        build_fs_get_latest_file_definition(),
    )
    registered: dict[str, ToolDefinition] = {}
    for definition in definitions:
        registered[definition.tool_id] = tool_registry.register_tool(
            definition,
            actor=actor,
            correlation_id=correlation_id,
        )

    gateway.register_adapter(
        DESKTOP_LIST_WINDOWS_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.list_windows(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                app_name=str(args["app_name"]) if args.get("app_name") else None,
                title_contains=str(args["title_contains"]) if args.get("title_contains") else None,
                include_hidden=bool(args.get("include_hidden", False)),
                include_minimized=bool(args.get("include_minimized", True)),
                automation_only=bool(args.get("automation_only", False)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_INSPECT_WINDOW_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.inspect_window(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]) if args.get("hwnd") is not None else None,
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_LAUNCH_APP_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.launch_app(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                app_name=str(args["app_name"]),
                file_path=str(args["file_path"]) if args.get("file_path") else None,
                wait_timeout_seconds=float(args.get("wait_timeout_seconds", 10.0)),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_ACTIVATE_WINDOW_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.activate_window(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_CLOSE_WINDOW_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.close_window(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]),
                wait_timeout_seconds=float(args.get("wait_timeout_seconds", 3.0)),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_INSPECT_CONTROLS_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.inspect_controls(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]) if args.get("hwnd") is not None else None,
                max_controls=int(args.get("max_controls", 80)),
                control_type=str(args["control_type"]) if args.get("control_type") else None,
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_CLICK_CONTROL_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.click_control(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                **_target_kwargs(args),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_FOCUS_CONTROL_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.focus_control(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                **_target_kwargs(args),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_READ_CONTROL_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.read_control(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                **_target_kwargs(args),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_SET_CONTROL_VALUE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.set_control_value(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                value=str(args["value"]),
                **_target_kwargs(args),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_SELECT_ITEM_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.select_item(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                item_name=str(args["item_name"]) if args.get("item_name") else None,
                **_target_kwargs(args),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_INSPECT_VISUAL_TARGET_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.inspect_visual_target(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                target_description=str(args["target_description"]),
                hwnd=int(args["hwnd"]) if args.get("hwnd") is not None else None,
                min_confidence=(
                    float(args["min_confidence"]) if args.get("min_confidence") is not None else None
                ),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        DESKTOP_CLICK_VISUAL_TARGET_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.click_visual_target(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]),
                snapshot_id=str(args["snapshot_id"]),
                target_id=str(args["target_id"]),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        DESKTOP_KILL_SWITCH_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.engage_kill_switch(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                reason=str(args.get("reason") or "Emergency kill-switch engaged"),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_LIST_DIRECTORY_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_list_directory(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args.get("root") or "downloads"),
                relative_path=str(args["relative_path"]) if args.get("relative_path") else None,
                sort_by=str(args.get("sort_by") or "modified_desc"),
                entry_type=str(args.get("entry_type") or "all"),
                extension=str(args["extension"]) if args.get("extension") else None,
                name_contains=str(args["name_contains"]) if args.get("name_contains") else None,
                limit=int(args.get("limit", 25)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_GET_FILE_METADATA_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_get_file_metadata(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_GET_LATEST_FILE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_get_latest_file(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args.get("root") or "downloads"),
                relative_path=str(args["relative_path"]) if args.get("relative_path") else None,
                extension=str(args["extension"]) if args.get("extension") else None,
                include_directories=bool(args.get("include_directories", False)),
                limit=int(args.get("limit", 1)),
            ),
            allow_retry=True,
        ),
    )
    return registered
