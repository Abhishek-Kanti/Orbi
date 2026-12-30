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
DESKTOP_MINIMIZE_WINDOW_ID = "desktop.minimize_window"
DESKTOP_MAXIMIZE_WINDOW_ID = "desktop.maximize_window"
DESKTOP_RESTORE_WINDOW_ID = "desktop.restore_window"
DESKTOP_MOVE_WINDOW_ID = "desktop.move_window"
DESKTOP_RESIZE_WINDOW_ID = "desktop.resize_window"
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
FS_SEARCH_ID = "fs.search"
FS_GET_FILE_METADATA_ID = "fs.get_file_metadata"
FS_GET_LATEST_FILE_ID = "fs.get_latest_file"
FS_READ_FILE_ID = "fs.read_file"
FS_READ_FILE_RANGE_ID = "fs.read_file_range"
FS_COPY_ID = "fs.copy"
FS_MOVE_ID = "fs.move"
FS_RENAME_ID = "fs.rename"
FS_DELETE_FILE_ID = "fs.delete_file"
FS_DELETE_DIRECTORY_ID = "fs.delete_directory"
FS_RESTORE_FROM_RECYCLE_BIN_ID = "fs.restore_from_recycle_bin"

PROCESS_LIST_ID = "process.list"
PROCESS_INSPECT_ID = "process.inspect"
PROCESS_FIND_BY_NAME_ID = "process.find_by_name"
PROCESS_GET_METRICS_ID = "process.get_metrics"
PROCESS_WAIT_ID = "process.wait"
PROCESS_TERMINATE_ID = "process.terminate"

SCREEN_GET_MONITORS_ID = "screen.get_monitors"
SCREEN_CAPTURE_ID = "screen.capture"
SCREEN_CAPTURE_WINDOW_ID = "screen.capture_window"
SCREEN_CAPTURE_REGION_ID = "screen.capture_region"

ALL_DESKTOP_TOOL_IDS: tuple[str, ...] = (
    DESKTOP_LIST_WINDOWS_ID,
    DESKTOP_INSPECT_WINDOW_ID,
    DESKTOP_LAUNCH_APP_ID,
    DESKTOP_ACTIVATE_WINDOW_ID,
    DESKTOP_MINIMIZE_WINDOW_ID,
    DESKTOP_MAXIMIZE_WINDOW_ID,
    DESKTOP_RESTORE_WINDOW_ID,
    DESKTOP_MOVE_WINDOW_ID,
    DESKTOP_RESIZE_WINDOW_ID,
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
    FS_SEARCH_ID,
    FS_GET_FILE_METADATA_ID,
    FS_GET_LATEST_FILE_ID,
    FS_READ_FILE_ID,
    FS_READ_FILE_RANGE_ID,
    FS_COPY_ID,
    FS_MOVE_ID,
    FS_RENAME_ID,
    FS_DELETE_FILE_ID,
    FS_DELETE_DIRECTORY_ID,
    FS_RESTORE_FROM_RECYCLE_BIN_ID,
)

ALL_PROCESS_TOOL_IDS: tuple[str, ...] = (
    PROCESS_LIST_ID,
    PROCESS_INSPECT_ID,
    PROCESS_FIND_BY_NAME_ID,
    PROCESS_GET_METRICS_ID,
    PROCESS_WAIT_ID,
    PROCESS_TERMINATE_ID,
)

ALL_SCREEN_TOOL_IDS: tuple[str, ...] = (
    SCREEN_GET_MONITORS_ID,
    SCREEN_CAPTURE_ID,
    SCREEN_CAPTURE_WINDOW_ID,
    SCREEN_CAPTURE_REGION_ID,
)

ALL_COMPANION_TOOL_IDS: tuple[str, ...] = (
    ALL_DESKTOP_TOOL_IDS + ALL_FS_TOOL_IDS + ALL_PROCESS_TOOL_IDS + ALL_SCREEN_TOOL_IDS
)


def default_desktop_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user desktop resource ID for MOD-08 / OpenFGA Stage-2 checks."""
    return f"desktop_user_{user_id.hex}"


def default_fs_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user governed filesystem resource ID for MOD-08 / OpenFGA checks."""
    return f"fs_user_{user_id.hex}"


def default_process_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user process management resource ID for MOD-08 / OpenFGA checks."""
    return f"process_user_{user_id.hex}"


def default_screen_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user screen capture resource ID for MOD-08 / OpenFGA checks."""
    return f"screen_user_{user_id.hex}"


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
        "is_maximized": {"type": "boolean"},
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

_ARTIFACT_REF_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "artifact_id": {"type": "string"},
        "retrieval_path": {"type": "string"},
        "capture_kind": {"type": "string"},
        "content_type": {"type": "string"},
        "width": {"type": "integer"},
        "height": {"type": "integer"},
        "bytes_size": {"type": "integer"},
        "sha256": {"type": "string"},
        "captured_at": {"type": "string"},
        "expires_at": {"type": "string"},
    },
    "required": ["artifact_id", "retrieval_path", "content_type", "width", "height", "bytes_size", "sha256"],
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
        tool_version="1.2.0",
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
        tool_version="1.2.0",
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
        tool_version="1.2.0",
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


def build_desktop_minimize_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_MINIMIZE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Minimize Window",
        description="Minimize an authorized visible application window and verify iconic state.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"hwnd": {"type": "integer", "minimum": 1}},
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "minimized": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "reason": {"type": "string"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "minimized", "verified", "verification_status", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_maximize_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_MAXIMIZE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Maximize Window",
        description="Maximize an authorized application window and verify zoomed state.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"hwnd": {"type": "integer", "minimum": 1}},
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "maximized": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "reason": {"type": "string"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "maximized", "verified", "verification_status", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_restore_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_RESTORE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Restore Window",
        description="Restore a minimized or maximized authorized window to normal bounds and verify.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"hwnd": {"type": "integer", "minimum": 1}},
            "required": ["hwnd"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "restored": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "reason": {"type": "string"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "restored", "verified", "verification_status", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_move_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_MOVE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Move Window",
        description="Move an authorized non-minimized window to validated screen coordinates and verify.",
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
                "x": {"type": "integer"},
                "y": {"type": "integer"},
            },
            "required": ["hwnd", "x", "y"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "moved": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "requested": {"type": "object"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "moved", "verified", "verification_status", "window"],
            "additionalProperties": False,
        },
    )


def build_desktop_resize_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=DESKTOP_RESIZE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Desktop Resize Window",
        description="Resize an authorized non-minimized window to validated dimensions and verify.",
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
                "width": {"type": "integer", "minimum": 100, "maximum": 7680},
                "height": {"type": "integer", "minimum": 100, "maximum": 4320},
            },
            "required": ["hwnd", "width", "height"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "resized": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "verification_status": {"type": "string"},
                "requested": {"type": "object"},
                "window": _WINDOW_SCHEMA,
            },
            "required": ["tier", "resized", "verified", "verification_status", "window"],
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
        tool_version="1.2.0",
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
        tool_version="1.2.0",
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
        tool_version="1.1.0",
        display_name="Filesystem List Directory",
        description=(
            "List compact, paginated file and folder metadata inside an approved user directory "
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
                "offset": {"type": "integer", "minimum": 0, "maximum": 10000},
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
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
                "has_more": {"type": "boolean"},
                "next_offset": {"type": ["integer", "null"]},
                "scanned_count": {"type": "integer"},
                "truncated": {"type": "boolean"},
                "partial_results": {"type": "boolean"},
                "inaccessible_count": {"type": "integer"},
                "skipped_unsafe_symlinks": {"type": "integer"},
                "approved_roots": {"type": "array"},
            },
            "required": ["tier", "root", "entries", "count"],
            "additionalProperties": False,
        },
    )


def build_fs_search_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_SEARCH_ID,
        tool_version="1.0.0",
        display_name="Filesystem Search",
        description=(
            "Bounded recursive search by filename/substring, extension, and modified-time range "
            "inside an approved user root (downloads, documents, desktop)."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "name_contains": {"type": "string", "minLength": 1, "maxLength": 160},
                "exact_name": {"type": "string", "minLength": 1, "maxLength": 255},
                "extension": {"type": "string", "minLength": 1, "maxLength": 32},
                "entry_type": {"type": "string", "enum": ["all", "file", "directory"]},
                "modified_after": {"type": "string", "minLength": 4, "maxLength": 64},
                "modified_before": {"type": "string", "minLength": 4, "maxLength": 64},
                "max_depth": {"type": "integer", "minimum": 0, "maximum": 8},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                "timeout_seconds": {"type": "number", "minimum": 0.2, "maximum": 10.0},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "root": {"type": "string"},
                "relative_path": {"type": "string"},
                "entries": {"type": "array"},
                "count": {"type": "integer"},
                "total_matched": {"type": "integer"},
                "max_depth": {"type": "integer"},
                "scanned_entries": {"type": "integer"},
                "scanned_dirs": {"type": "integer"},
                "timed_out": {"type": "boolean"},
                "truncated": {"type": "boolean"},
                "partial_results": {"type": "boolean"},
                "inaccessible_dirs": {"type": "integer"},
                "inaccessible_count": {"type": "integer"},
                "skipped_unsafe_symlinks": {"type": "integer"},
                "elapsed_ms": {"type": "number"},
            },
            "required": ["tier", "root", "entries", "count", "truncated"],
            "additionalProperties": False,
        },
    )


def build_fs_get_file_metadata_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_GET_FILE_METADATA_ID,
        tool_version="1.1.0",
        display_name="Filesystem Get File Metadata",
        description=(
            "Read compact metadata (name, size, timestamps, attributes, target fingerprint; never file contents) "
            "for a file or folder inside an approved user root (downloads, documents, desktop)."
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


def build_fs_read_file_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_READ_FILE_ID,
        tool_version="1.0.0",
        display_name="Filesystem Read Text File",
        description=(
            "Read a bounded text file (TXT, Markdown, JSON, CSV, source code) inside an approved root. "
            "Returns a compact preview and file_ref with target_fingerprint for large files; rejects binary files."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "max_bytes": {"type": "integer", "minimum": 256, "maximum": 32768},
                "max_chars": {"type": "integer", "minimum": 256, "maximum": 24000},
            },
            "required": ["root", "relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "file_ref": {"type": "object"},
                "encoding_used": {"type": "string"},
                "encoding_fallback_used": {"type": "boolean"},
                "content": {"type": "string"},
                "offset_bytes": {"type": "integer"},
                "returned_bytes": {"type": "integer"},
                "returned_chars": {"type": "integer"},
                "total_bytes": {"type": "integer"},
                "truncated": {"type": "boolean"},
                "is_preview": {"type": "boolean"},
                "next_offset_bytes": {"type": ["integer", "null"]},
            },
            "required": ["tier", "file_ref", "encoding_used", "content", "truncated"],
            "additionalProperties": False,
        },
    )


def build_fs_read_file_range_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_READ_FILE_RANGE_ID,
        tool_version="1.0.0",
        display_name="Filesystem Read Text File Range",
        description=(
            "Read a bounded byte or line chunk from a text file inside an approved root without loading "
            "the full file. Pass expected_target_fingerprint to detect file modifications since preview."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "offset_bytes": {"type": "integer", "minimum": 0},
                "max_bytes": {"type": "integer", "minimum": 256, "maximum": 65536},
                "start_line": {"type": "integer", "minimum": 1},
                "max_lines": {"type": "integer", "minimum": 1, "maximum": 400},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
                "expected_content_sha256": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["root", "relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "mode": {"type": "string"},
                "file_ref": {"type": "object"},
                "encoding_used": {"type": "string"},
                "encoding_fallback_used": {"type": "boolean"},
                "offset_bytes": {"type": "integer"},
                "returned_bytes": {"type": "integer"},
                "total_bytes": {"type": "integer"},
                "start_line": {"type": "integer"},
                "end_line": {"type": "integer"},
                "returned_lines": {"type": "integer"},
                "returned_chars": {"type": "integer"},
                "content": {"type": "string"},
                "has_more": {"type": "boolean"},
                "next_offset_bytes": {"type": ["integer", "null"]},
                "next_start_line": {"type": ["integer", "null"]},
            },
            "required": ["tier", "mode", "file_ref", "content", "has_more"],
            "additionalProperties": False,
        },
    )


def build_fs_copy_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_COPY_ID,
        tool_version="1.0.0",
        display_name="Filesystem Copy",
        description=(
            "Copy a file or directory inside approved roots without accidental overwrite by default. "
            "Requires preview-first ADR-004 human approval."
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
                "source_root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "source_relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "destination_root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "destination_relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "overwrite": {"type": "boolean"},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
                "expected_destination_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["source_root", "source_relative_path", "destination_relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "copied": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "overwrote_existing": {"type": "boolean"},
                "source_root": {"type": "string"},
                "source_relative_path": {"type": "string"},
                "source_fingerprint": {"type": "string"},
                "destination": {"type": "object"},
            },
            "required": ["tier", "operation", "copied", "verified", "destination"],
            "additionalProperties": False,
        },
    )


def build_fs_move_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_MOVE_ID,
        tool_version="1.0.0",
        display_name="Filesystem Move",
        description=(
            "Move a file or directory between approved roots safely (including cross-volume moves) "
            "without silent overwrite. Requires preview-first ADR-004 human approval."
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
                "source_root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "source_relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "destination_root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "destination_relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "overwrite": {"type": "boolean"},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
                "expected_destination_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["source_root", "source_relative_path", "destination_relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "moved": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "cross_volume": {"type": "boolean"},
                "overwrote_existing": {"type": "boolean"},
                "source_root": {"type": "string"},
                "source_relative_path": {"type": "string"},
                "source_fingerprint": {"type": "string"},
                "destination": {"type": "object"},
            },
            "required": ["tier", "operation", "moved", "verified", "destination"],
            "additionalProperties": False,
        },
    )


def build_fs_rename_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_RENAME_ID,
        tool_version="1.0.0",
        display_name="Filesystem Rename",
        description=(
            "Rename a file or directory in-place inside an approved root with strict Windows filename "
            "validation. Requires preview-first ADR-004 human approval."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "new_name": {"type": "string", "minLength": 1, "maxLength": 255},
                "overwrite": {"type": "boolean"},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
                "expected_destination_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["root", "relative_path", "new_name"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "renamed": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "overwrote_existing": {"type": "boolean"},
                "root": {"type": "string"},
                "previous_relative_path": {"type": "string"},
                "source_fingerprint": {"type": "string"},
                "destination": {"type": "object"},
            },
            "required": ["tier", "operation", "renamed", "verified", "destination"],
            "additionalProperties": False,
        },
    )


def build_fs_delete_file_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_DELETE_FILE_ID,
        tool_version="1.0.0",
        display_name="Filesystem Delete File (Recycle Bin)",
        description=(
            "Move a single file inside an approved root to the Windows Recycle Bin (never permanently "
            "erased). Requires preview-first ADR-004 human approval and live target fingerprint revalidation."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["root", "relative_path"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "deleted": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "recycled": {"type": "boolean"},
                "permanently_deleted": {"type": "boolean"},
                "root": {"type": "string"},
                "relative_path": {"type": "string"},
                "name": {"type": "string"},
                "size_bytes": {"type": "integer"},
                "recycle_record_id": {"type": "string"},
                "deleted_at": {"type": "string"},
                "verified_target_fingerprint": {"type": "string"},
            },
            "required": ["tier", "operation", "deleted", "verified", "recycled", "recycle_record_id"],
            "additionalProperties": False,
        },
    )


def build_fs_delete_directory_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_DELETE_DIRECTORY_ID,
        tool_version="1.0.0",
        display_name="Filesystem Delete Directory (Recycle Bin)",
        description=(
            "Recursively move a directory inside an approved root to the Windows Recycle Bin. "
            "Requires explicit recursive=True, preview-first ADR-004 human approval, and target revalidation."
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
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "recursive": {"type": "boolean"},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "required": ["root", "relative_path", "recursive"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "deleted": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "recycled": {"type": "boolean"},
                "permanently_deleted": {"type": "boolean"},
                "recursive": {"type": "boolean"},
                "root": {"type": "string"},
                "relative_path": {"type": "string"},
                "name": {"type": "string"},
                "deleted_item_count": {"type": "integer"},
                "deleted_total_bytes": {"type": "integer"},
                "recycle_record_id": {"type": "string"},
                "deleted_at": {"type": "string"},
                "verified_target_fingerprint": {"type": "string"},
            },
            "required": ["tier", "operation", "deleted", "verified", "recycled", "recycle_record_id"],
            "additionalProperties": False,
        },
    )


def build_fs_restore_from_recycle_bin_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=FS_RESTORE_FROM_RECYCLE_BIN_ID,
        tool_version="1.0.0",
        display_name="Filesystem Restore From Recycle Bin",
        description=(
            "Restore a previously deleted file or directory from the Windows Recycle Bin to its "
            "original approved-root path without overwriting existing files. Requires ADR-004 approval."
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
                "recycle_record_id": {"type": "string", "minLength": 1, "maxLength": 64},
                "root": {"type": "string", "enum": ["downloads", "documents", "desktop"]},
                "relative_path": {"type": "string", "minLength": 1, "maxLength": 512},
                "expected_target_fingerprint": {"type": "string", "minLength": 16, "maxLength": 128},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "operation": {"type": "string"},
                "restored": {"type": "boolean"},
                "verified": {"type": "boolean"},
                "recycle_record_id": {"type": "string"},
                "restored_entry": {"type": "object"},
            },
            "required": ["tier", "operation", "restored", "verified", "restored_entry"],
            "additionalProperties": False,
        },
    )


def build_process_list_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_LIST_ID,
        tool_version="1.0.0",
        display_name="Process List",
        description="Enumerate running Windows processes with bounded pagination, status, and accessibility metadata.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "name_contains": {"type": "string", "minLength": 1, "maxLength": 128},
                "status": {"type": "string", "enum": ["running", "exited"]},
                "offset": {"type": "integer", "minimum": 0, "maximum": 10000},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "processes": {"type": "array"},
                "count": {"type": "integer"},
                "total_matched": {"type": "integer"},
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
                "has_more": {"type": "boolean"},
                "next_offset": {"type": ["integer", "null"]},
                "accessible_count": {"type": "integer"},
                "inaccessible_count": {"type": "integer"},
                "enumeration_complete": {"type": "boolean"},
            },
            "required": ["tier", "processes", "count", "total_matched", "enumeration_complete"],
            "additionalProperties": False,
        },
    )


def build_process_inspect_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_INSPECT_ID,
        tool_version="1.0.0",
        display_name="Process Inspect",
        description="Inspect a specific Windows process by PID (executable, creation identity, memory, CPU, protection).",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"pid": {"type": "integer", "minimum": 1}},
            "required": ["pid"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {"tier": {"type": "string"}, "process": {"type": "object"}},
            "required": ["tier", "process"],
            "additionalProperties": False,
        },
    )


def build_process_find_by_name_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_FIND_BY_NAME_ID,
        tool_version="1.0.0",
        display_name="Process Find By Name",
        description="Find running Windows processes by executable name or common app alias (exact or substring).",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "name": {"type": "string", "minLength": 1, "maxLength": 128},
                "match_mode": {"type": "string", "enum": ["contains", "exact"]},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            },
            "required": ["name"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "query": {"type": "string"},
                "match_mode": {"type": "string"},
                "processes": {"type": "array"},
                "count": {"type": "integer"},
                "total_matched": {"type": "integer"},
                "truncated": {"type": "boolean"},
            },
            "required": ["tier", "query", "processes", "count"],
            "additionalProperties": False,
        },
    )


def build_process_get_metrics_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_GET_METRICS_ID,
        tool_version="1.0.0",
        display_name="Process Get Metrics",
        description="Retrieve memory and CPU metrics (instantaneous cumulative or interval-sampled) for a PID.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "pid": {"type": "integer", "minimum": 1},
                "sample_interval_ms": {"type": "integer", "minimum": 0, "maximum": 2000},
            },
            "required": ["pid"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "pid": {"type": "integer"},
                "process_name": {"type": "string"},
                "accessible": {"type": "boolean"},
                "inaccessible_reason": {"type": "string"},
                "status": {"type": "string"},
                "cpu_measurement_mode": {"type": "string"},
                "sample_interval_ms": {"type": "integer"},
                "logical_cpu_count": {"type": "integer"},
                "metrics": {"type": "object"},
            },
            "required": ["tier", "pid", "accessible", "cpu_measurement_mode", "metrics"],
            "additionalProperties": False,
        },
    )


def build_process_wait_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_WAIT_ID,
        tool_version="1.0.0",
        display_name="Process Wait",
        description="Bounded poll waiting for a process (by PID or name) to appear or exit.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "condition": {"type": "string", "enum": ["appear", "exit"]},
                "pid": {"type": "integer", "minimum": 1},
                "process_name": {"type": "string", "minLength": 1, "maxLength": 128},
                "expected_create_time_filetime": {"type": "string", "pattern": "^[0-9]{1,22}$"},
                "timeout_seconds": {"type": "number", "minimum": 0.2, "maximum": 20.0},
                "poll_interval_ms": {"type": "integer", "minimum": 50, "maximum": 1000},
            },
            "required": ["condition"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "condition": {"type": "string"},
                "satisfied": {"type": "boolean"},
                "timed_out": {"type": "boolean"},
                "elapsed_ms": {"type": "number"},
                "process": {"type": ["object", "null"]},
            },
            "required": ["tier", "condition", "satisfied", "timed_out", "elapsed_ms"],
            "additionalProperties": False,
        },
    )


def build_process_terminate_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=PROCESS_TERMINATE_ID,
        tool_version="1.0.0",
        display_name="Process Terminate",
        description=(
            "Gracefully terminate an authorized non-protected process bound by PID and exact "
            "expected_process_name (optional forced kill requires force=True, confirm_force=True, "
            "and expected_create_time_filetime). Requires ADR-004 human approval."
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
                "pid": {"type": "integer", "minimum": 1},
                "expected_process_name": {"type": "string", "minLength": 1, "maxLength": 128},
                "expected_create_time_filetime": {"type": "string", "pattern": "^[0-9]{1,22}$"},
                "force": {"type": "boolean"},
                "confirm_force": {"type": "boolean"},
                "graceful_timeout_seconds": {"type": "number", "minimum": 0.5, "maximum": 15.0},
            },
            "required": ["pid", "expected_process_name"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "pid": {"type": "integer"},
                "process_name": {"type": "string"},
                "create_time_filetime": {"type": ["string", "null"]},
                "terminated": {"type": "boolean"},
                "already_exited": {"type": "boolean"},
                "method": {"type": "string"},
                "force_used": {"type": "boolean"},
                "requires_force": {"type": "boolean"},
            },
            "required": ["tier", "pid", "process_name", "terminated", "method", "force_used"],
            "additionalProperties": False,
        },
    )


def build_screen_get_monitors_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=SCREEN_GET_MONITORS_ID,
        tool_version="1.0.0",
        display_name="Screen Get Monitors",
        description="Enumerate connected display monitors, primary display, and virtual desktop bounds.",
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={"type": "object", "properties": {}, "additionalProperties": False},
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "monitors": {"type": "array"},
                "monitor_count": {"type": "integer"},
                "virtual_screen": {"type": "object"},
            },
            "required": ["tier", "monitors", "monitor_count", "virtual_screen"],
            "additionalProperties": False,
        },
    )


def build_screen_capture_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=SCREEN_CAPTURE_ID,
        tool_version="1.0.0",
        display_name="Screen Capture Desktop",
        description=(
            "Capture a desktop monitor (1..N) or full virtual desktop (0) and return a secure "
            "owner-scoped artifact reference (never raw image bytes in LLM context)."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"monitor_index": {"type": "integer", "minimum": 0, "maximum": 32}},
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "capture_kind": {"type": "string"},
                "monitor": {"type": "object"},
                "artifact": _ARTIFACT_REF_SCHEMA,
            },
            "required": ["tier", "capture_kind", "monitor", "artifact"],
            "additionalProperties": False,
        },
    )


def build_screen_capture_window_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=SCREEN_CAPTURE_WINDOW_ID,
        tool_version="1.0.0",
        display_name="Screen Capture Window",
        description=(
            "Capture a specific authorized visible window and return a secure owner-scoped "
            "artifact reference. Rejects minimized, hidden, sensitive, or unauthorized windows."
        ),
        adapter_type=AdapterType.WINDOWS_COMPANION,
        isolation_zone=IsolationZone.ZONE_3_WINDOWS,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {"hwnd": {"type": "integer", "minimum": 1}},
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "capture_kind": {"type": "string"},
                "capture_method": {"type": "string"},
                "window": _WINDOW_SCHEMA,
                "artifact": _ARTIFACT_REF_SCHEMA,
            },
            "required": ["tier", "capture_kind", "window", "artifact"],
            "additionalProperties": False,
        },
    )


def build_screen_capture_region_definition() -> ToolDefinition:
    return ToolDefinition(
        tool_id=SCREEN_CAPTURE_REGION_ID,
        tool_version="1.0.0",
        display_name="Screen Capture Region",
        description=(
            "Capture a validated screen rectangle within virtual desktop bounds and return a "
            "secure owner-scoped artifact reference."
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
                "left": {"type": "integer"},
                "top": {"type": "integer"},
                "width": {"type": "integer", "minimum": 16, "maximum": 4096},
                "height": {"type": "integer", "minimum": 16, "maximum": 4096},
            },
            "required": ["left", "top", "width", "height"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "tier": {"type": "string"},
                "capture_kind": {"type": "string"},
                "region": {"type": "object"},
                "artifact": _ARTIFACT_REF_SCHEMA,
            },
            "required": ["tier", "capture_kind", "region", "artifact"],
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


_DESKTOP_MUTATING_TOOL_IDS: frozenset[str] = frozenset(
    {
        DESKTOP_LAUNCH_APP_ID,
        DESKTOP_ACTIVATE_WINDOW_ID,
        DESKTOP_MINIMIZE_WINDOW_ID,
        DESKTOP_MAXIMIZE_WINDOW_ID,
        DESKTOP_RESTORE_WINDOW_ID,
        DESKTOP_MOVE_WINDOW_ID,
        DESKTOP_RESIZE_WINDOW_ID,
        DESKTOP_CLOSE_WINDOW_ID,
        DESKTOP_CLICK_CONTROL_ID,
        DESKTOP_FOCUS_CONTROL_ID,
        DESKTOP_SET_CONTROL_VALUE_ID,
        DESKTOP_SELECT_ITEM_ID,
        DESKTOP_CLICK_VISUAL_TARGET_ID,
        PROCESS_TERMINATE_ID,
    }
)


def _wrap_companion_call(
    fn: Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]],
    *,
    allow_retry: bool,
    tool_id: str | None = None,
    companion_client: WindowsCompanionClient | None = None,
    desktop_ownership: Any | None = None,
    canonical_desktop_id: str | None = None,
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _adapter(ctx: ToolExecutionContext, arguments: Mapping[str, Any]) -> dict[str, Any]:
        ownership = desktop_ownership
        if ownership is None and companion_client is not None:
            ownership = getattr(companion_client, "desktop_ownership", None)

        requires_lock = bool(
            ownership is not None
            and tool_id is not None
            and tool_id in _DESKTOP_MUTATING_TOOL_IDS
        )

        lease = None
        owner_worker_id: str | None = None
        owner_token: UUID | None = None
        canon_id: str | None = None

        if requires_lock:
            from uuid import uuid4 as _uuid4

            from orbi.modules.mod19_noca.desktop_ownership import (
                DesktopOwnerBackend,
                build_desktop_release_evidence,
                canonicalize_desktop_target_identity,
            )
            from orbi.modules.mod19_noca.errors import DesktopOwnershipError

            raw_target = (
                canonical_desktop_id
                or (getattr(companion_client, "canonical_desktop_id", None) if companion_client is not None else None)
                or (companion_client.base_url if companion_client is not None else "127.0.0.1")
            )
            canon_id = canonicalize_desktop_target_identity(raw_target)
            owner_worker_id = f"mod14-{ctx.task_id}"
            owner_token = _uuid4()
            try:
                lease = ownership.acquire_desktop_ownership(
                    canonical_desktop_id=canon_id,
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id=owner_worker_id,
                    owner_token=owner_token,
                    lease_ttl_seconds=60.0,
                    owner_tenant_id=ctx.tenant_id,
                    owner_user_id=ctx.actor_user_id,
                    owner_task_id=ctx.task_id,
                )
                # Immediate pre-dispatch fencing verification before contacting companion
                ownership.verify_desktop_ownership_fenced(
                    canonical_desktop_id=canon_id,
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id=owner_worker_id,
                    owner_token=owner_token,
                    generation_id=lease.generation_id,
                )
            except DesktopOwnershipError as exc:
                raise TerminalToolError(str(exc), error_code=exc.code) from exc

        try:
            result = fn(ctx, arguments)
            if requires_lock and lease is not None and owner_worker_id is not None and owner_token is not None and canon_id is not None:
                from orbi.modules.mod19_noca.desktop_ownership import (
                    DesktopOwnerBackend,
                    build_desktop_release_evidence,
                )

                ev = build_desktop_release_evidence(
                    evidence_source="mod14_companion_tool_completed",
                    payload={
                        "tool_id": tool_id,
                        "task_id": str(ctx.task_id),
                        "generation_id": lease.generation_id,
                    },
                )
                ownership.release_desktop_ownership_with_evidence(
                    canonical_desktop_id=canon_id,
                    owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                    owner_worker_id=owner_worker_id,
                    owner_token=owner_token,
                    generation_id=lease.generation_id,
                    evidence=ev,
                )
            return result
        except CompanionSecurityError as exc:
            if requires_lock and lease is not None and owner_worker_id is not None and owner_token is not None and canon_id is not None:
                from orbi.modules.mod19_noca.desktop_ownership import (
                    DesktopOwnerBackend,
                    build_desktop_release_evidence,
                )

                ev = build_desktop_release_evidence(
                    evidence_source="mod14_companion_rejected_before_mutation",
                    payload={"tool_id": tool_id, "error_code": exc.error_code},
                )
                try:
                    ownership.release_desktop_ownership_with_evidence(
                        canonical_desktop_id=canon_id,
                        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                        owner_worker_id=owner_worker_id,
                        owner_token=owner_token,
                        generation_id=lease.generation_id,
                        evidence=ev,
                    )
                except Exception:
                    pass
            raise TerminalToolError(str(exc), error_code=exc.error_code) from exc
        except CompanionUncertainOutcomeError as exc:
            if requires_lock and lease is not None and owner_worker_id is not None and owner_token is not None and canon_id is not None:
                from orbi.modules.mod19_noca.desktop_ownership import DesktopOwnerBackend

                # Uncertain outcome: NEVER release ownership — hold in UNCERTAIN_HELD!
                try:
                    ownership.mark_desktop_ownership_uncertain(
                        canonical_desktop_id=canon_id,
                        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                        owner_worker_id=owner_worker_id,
                        owner_token=owner_token,
                        generation_id=lease.generation_id,
                        reason=exc.error_code,
                        evidence={"tool_id": tool_id, "task_id": str(ctx.task_id)},
                    )
                except Exception:
                    pass
            if allow_retry:
                raise SafeRetryableToolError(str(exc), error_code=exc.error_code) from exc
            # For non-idempotent desktop writes, propagate to MOD-08 so the receipt is marked
            # UNKNOWN_OUTCOME and escalates cleanly instead of falsely reporting terminal failure.
            raise
        except CompanionOperationError as exc:
            if requires_lock and lease is not None and owner_worker_id is not None and owner_token is not None and canon_id is not None:
                from orbi.modules.mod19_noca.desktop_ownership import (
                    DesktopOwnerBackend,
                    build_desktop_release_evidence,
                )

                ev = build_desktop_release_evidence(
                    evidence_source="mod14_companion_operation_failed_cleanly",
                    payload={"tool_id": tool_id, "error_code": exc.error_code},
                )
                try:
                    ownership.release_desktop_ownership_with_evidence(
                        canonical_desktop_id=canon_id,
                        owner_backend=DesktopOwnerBackend.MOD14_COMPANION,
                        owner_worker_id=owner_worker_id,
                        owner_token=owner_token,
                        generation_id=lease.generation_id,
                        evidence=ev,
                    )
                except Exception:
                    pass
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
    desktop_ownership: Any | None = None,
    canonical_desktop_id: str | None = None,
) -> dict[str, ToolDefinition]:
    """Register all 41 MOD-14 desktop, filesystem, process, and screen tools in MOD-07 and bind their HTTP adapters into MOD-08."""
    def _register(
        tid: str,
        fn: Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]],
        *,
        allow_retry: bool,
    ) -> None:
        gateway.register_adapter(
            tid,
            _wrap_companion_call(
                fn,
                allow_retry=allow_retry,
                tool_id=tid,
                companion_client=companion_client,
                desktop_ownership=desktop_ownership,
                canonical_desktop_id=canonical_desktop_id,
            ),
        )
    definitions = (
        build_desktop_list_windows_definition(),
        build_desktop_inspect_window_definition(),
        build_desktop_launch_app_definition(),
        build_desktop_activate_window_definition(),
        build_desktop_minimize_window_definition(),
        build_desktop_maximize_window_definition(),
        build_desktop_restore_window_definition(),
        build_desktop_move_window_definition(),
        build_desktop_resize_window_definition(),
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
        build_fs_search_definition(),
        build_fs_get_file_metadata_definition(),
        build_fs_get_latest_file_definition(),
        build_fs_read_file_definition(),
        build_fs_read_file_range_definition(),
        build_fs_copy_definition(),
        build_fs_move_definition(),
        build_fs_rename_definition(),
        build_fs_delete_file_definition(),
        build_fs_delete_directory_definition(),
        build_fs_restore_from_recycle_bin_definition(),
        build_process_list_definition(),
        build_process_inspect_definition(),
        build_process_find_by_name_definition(),
        build_process_get_metrics_definition(),
        build_process_wait_definition(),
        build_process_terminate_definition(),
        build_screen_get_monitors_definition(),
        build_screen_capture_definition(),
        build_screen_capture_window_definition(),
        build_screen_capture_region_definition(),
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
    _register(
        DESKTOP_LAUNCH_APP_ID,
        lambda ctx, args: companion_client.launch_app(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            app_name=str(args["app_name"]),
            file_path=str(args["file_path"]) if args.get("file_path") else None,
            wait_timeout_seconds=float(args.get("wait_timeout_seconds", 10.0)),
        ),
        allow_retry=False,
    )
    _register(
        DESKTOP_ACTIVATE_WINDOW_ID,
        lambda ctx, args: companion_client.activate_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_MINIMIZE_WINDOW_ID,
        lambda ctx, args: companion_client.minimize_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_MAXIMIZE_WINDOW_ID,
        lambda ctx, args: companion_client.maximize_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_RESTORE_WINDOW_ID,
        lambda ctx, args: companion_client.restore_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_MOVE_WINDOW_ID,
        lambda ctx, args: companion_client.move_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
            x=int(args["x"]),
            y=int(args["y"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_RESIZE_WINDOW_ID,
        lambda ctx, args: companion_client.resize_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
            width=int(args["width"]),
            height=int(args["height"]),
        ),
        allow_retry=True,
    )
    _register(
        DESKTOP_CLOSE_WINDOW_ID,
        lambda ctx, args: companion_client.close_window(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
            wait_timeout_seconds=float(args.get("wait_timeout_seconds", 3.0)),
        ),
        allow_retry=False,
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
    _register(
        DESKTOP_CLICK_CONTROL_ID,
        lambda ctx, args: companion_client.click_control(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            **_target_kwargs(args),
        ),
        allow_retry=False,
    )
    _register(
        DESKTOP_FOCUS_CONTROL_ID,
        lambda ctx, args: companion_client.focus_control(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            **_target_kwargs(args),
        ),
        allow_retry=True,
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
    _register(
        DESKTOP_SET_CONTROL_VALUE_ID,
        lambda ctx, args: companion_client.set_control_value(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            value=str(args["value"]),
            **_target_kwargs(args),
        ),
        allow_retry=False,
    )
    _register(
        DESKTOP_SELECT_ITEM_ID,
        lambda ctx, args: companion_client.select_item(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            item_name=str(args["item_name"]) if args.get("item_name") else None,
            **_target_kwargs(args),
        ),
        allow_retry=False,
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
    _register(
        DESKTOP_CLICK_VISUAL_TARGET_ID,
        lambda ctx, args: companion_client.click_visual_target(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            hwnd=int(args["hwnd"]),
            snapshot_id=str(args["snapshot_id"]),
            target_id=str(args["target_id"]),
        ),
        allow_retry=False,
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
                offset=int(args.get("offset", 0)),
                limit=int(args.get("limit", 25)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_SEARCH_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_search(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args.get("root") or "downloads"),
                relative_path=str(args["relative_path"]) if args.get("relative_path") else None,
                name_contains=str(args["name_contains"]) if args.get("name_contains") else None,
                exact_name=str(args["exact_name"]) if args.get("exact_name") else None,
                extension=str(args["extension"]) if args.get("extension") else None,
                entry_type=str(args.get("entry_type") or "all"),
                modified_after=str(args["modified_after"]) if args.get("modified_after") else None,
                modified_before=str(args["modified_before"]) if args.get("modified_before") else None,
                max_depth=int(args.get("max_depth", 4)),
                limit=int(args.get("limit", 50)),
                timeout_seconds=float(args.get("timeout_seconds", 5.0)),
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
    gateway.register_adapter(
        FS_READ_FILE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_read_file(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
                max_bytes=int(args.get("max_bytes", 16384)),
                max_chars=int(args.get("max_chars", 24000)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_READ_FILE_RANGE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_read_file_range(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
                offset_bytes=int(args["offset_bytes"]) if args.get("offset_bytes") is not None else None,
                max_bytes=int(args.get("max_bytes", 16384)),
                start_line=int(args["start_line"]) if args.get("start_line") is not None else None,
                max_lines=int(args.get("max_lines", 120)),
                expected_target_fingerprint=(
                    str(args["expected_target_fingerprint"])
                    if args.get("expected_target_fingerprint")
                    else None
                ),
                expected_content_sha256=(
                    str(args["expected_content_sha256"])
                    if args.get("expected_content_sha256")
                    else None
                ),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        FS_COPY_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_copy(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                source_root=str(args["source_root"]),
                source_relative_path=str(args["source_relative_path"]),
                destination_root=str(args["destination_root"]) if args.get("destination_root") else None,
                destination_relative_path=str(args["destination_relative_path"]),
                overwrite=bool(args.get("overwrite", False)),
                expected_target_fingerprint=(
                    str(args["expected_target_fingerprint"])
                    if args.get("expected_target_fingerprint")
                    else None
                ),
                expected_destination_fingerprint=(
                    str(args["expected_destination_fingerprint"])
                    if args.get("expected_destination_fingerprint")
                    else None
                ),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        FS_MOVE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_move(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                source_root=str(args["source_root"]),
                source_relative_path=str(args["source_relative_path"]),
                destination_root=str(args["destination_root"]) if args.get("destination_root") else None,
                destination_relative_path=str(args["destination_relative_path"]),
                overwrite=bool(args.get("overwrite", False)),
                expected_target_fingerprint=(
                    str(args["expected_target_fingerprint"])
                    if args.get("expected_target_fingerprint")
                    else None
                ),
                expected_destination_fingerprint=(
                    str(args["expected_destination_fingerprint"])
                    if args.get("expected_destination_fingerprint")
                    else None
                ),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        FS_RENAME_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_rename(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
                new_name=str(args["new_name"]),
                overwrite=bool(args.get("overwrite", False)),
                expected_target_fingerprint=(
                    str(args["expected_target_fingerprint"])
                    if args.get("expected_target_fingerprint")
                    else None
                ),
                expected_destination_fingerprint=(
                    str(args["expected_destination_fingerprint"])
                    if args.get("expected_destination_fingerprint")
                    else None
                ),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        FS_DELETE_FILE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_delete_file(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
                expected_target_fingerprint=str(args.get("expected_target_fingerprint") or ""),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        FS_DELETE_DIRECTORY_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_delete_directory(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                root=str(args["root"]),
                relative_path=str(args["relative_path"]),
                recursive=bool(args.get("recursive", False)),
                expected_target_fingerprint=str(args.get("expected_target_fingerprint") or ""),
            ),
            allow_retry=False,
        ),
    )
    gateway.register_adapter(
        FS_RESTORE_FROM_RECYCLE_BIN_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.fs_restore_from_recycle_bin(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                recycle_record_id=str(args["recycle_record_id"]) if args.get("recycle_record_id") else None,
                root=str(args["root"]) if args.get("root") else None,
                relative_path=str(args["relative_path"]) if args.get("relative_path") else None,
                expected_target_fingerprint=(
                    str(args["expected_target_fingerprint"])
                    if args.get("expected_target_fingerprint")
                    else None
                ),
            ),
            allow_retry=False,
        ),
    )
    # Register read-only preview providers for all mutating/destructive fs.* tools so MOD-04/MOD-08
    # enforces preview-first ADR-004 approval with live target-fingerprint binding.
    for fs_preview_tid in (
        FS_COPY_ID,
        FS_MOVE_ID,
        FS_RENAME_ID,
        FS_DELETE_FILE_ID,
        FS_DELETE_DIRECTORY_ID,
        FS_RESTORE_FROM_RECYCLE_BIN_ID,
    ):
        gateway.register_preview_provider(
            fs_preview_tid,
            _wrap_companion_call(
                lambda ctx, args, _op=fs_preview_tid: companion_client.fs_preview_operation(
                    tenant_id=ctx.tenant_id,
                    user_id=ctx.actor_user_id,
                    operation=_op,
                    arguments=args,
                ),
                allow_retry=True,
            ),
        )
    gateway.register_adapter(
        PROCESS_LIST_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.process_list(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                name_contains=str(args["name_contains"]) if args.get("name_contains") else None,
                status=str(args["status"]) if args.get("status") else None,
                offset=int(args.get("offset", 0)),
                limit=int(args.get("limit", 40)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        PROCESS_INSPECT_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.process_inspect(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                pid=int(args["pid"]),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        PROCESS_FIND_BY_NAME_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.process_find_by_name(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                name=str(args["name"]),
                match_mode=str(args.get("match_mode") or "contains"),
                limit=int(args.get("limit", 25)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        PROCESS_GET_METRICS_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.process_get_metrics(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                pid=int(args["pid"]),
                sample_interval_ms=int(args.get("sample_interval_ms", 200)),
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        PROCESS_WAIT_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.process_wait(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                condition=str(args["condition"]),
                pid=int(args["pid"]) if args.get("pid") is not None else None,
                process_name=str(args["process_name"]) if args.get("process_name") else None,
                expected_create_time_filetime=(
                    str(args["expected_create_time_filetime"])
                    if args.get("expected_create_time_filetime") is not None
                    else None
                ),
                timeout_seconds=float(args.get("timeout_seconds", 10.0)),
                poll_interval_ms=int(args.get("poll_interval_ms", 150)),
            ),
            allow_retry=True,
        ),
    )
    _register(
        PROCESS_TERMINATE_ID,
        lambda ctx, args: companion_client.process_terminate(
            tenant_id=ctx.tenant_id,
            user_id=ctx.actor_user_id,
            pid=int(args["pid"]),
            expected_process_name=str(args["expected_process_name"]),
            expected_create_time_filetime=(
                str(args["expected_create_time_filetime"])
                if args.get("expected_create_time_filetime") is not None
                else None
            ),
            force=bool(args.get("force", False)),
            confirm_force=bool(args.get("confirm_force", False)),
            graceful_timeout_seconds=float(args.get("graceful_timeout_seconds", 5.0)),
        ),
        allow_retry=False,
    )
    gateway.register_adapter(
        SCREEN_GET_MONITORS_ID,
        _wrap_companion_call(
            lambda ctx, _args: companion_client.screen_get_monitors(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        SCREEN_CAPTURE_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.screen_capture(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                monitor_index=int(args["monitor_index"]) if args.get("monitor_index") is not None else None,
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        SCREEN_CAPTURE_WINDOW_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.screen_capture_window(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                hwnd=int(args["hwnd"]) if args.get("hwnd") is not None else None,
            ),
            allow_retry=True,
        ),
    )
    gateway.register_adapter(
        SCREEN_CAPTURE_REGION_ID,
        _wrap_companion_call(
            lambda ctx, args: companion_client.screen_capture_region(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                left=int(args["left"]),
                top=int(args["top"]),
                width=int(args["width"]),
                height=int(args["height"]),
            ),
            allow_retry=True,
        ),
    )
    return registered
