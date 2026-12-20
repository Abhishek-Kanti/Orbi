"""MOD-13: Browser tool definitions (MOD-07) and governed MOD-08 adapters."""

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
from orbi.modules.mod13_browser.security import BrowserSecurityError
from orbi.modules.mod13_browser.session_manager import (
    BrowserOperationError,
    PlaywrightBrowserManager,
)

BROWSER_NAVIGATE_ID = "browser.navigate"
BROWSER_EXTRACT_ID = "browser.extract"
BROWSER_CLICK_ID = "browser.click"
BROWSER_FILL_ID = "browser.fill"
BROWSER_SCREENSHOT_ID = "browser.screenshot"
BROWSER_BACK_ID = "browser.back"
BROWSER_CLOSE_ID = "browser.close"

ALL_BROWSER_TOOL_IDS: tuple[str, ...] = (
    BROWSER_NAVIGATE_ID,
    BROWSER_EXTRACT_ID,
    BROWSER_CLICK_ID,
    BROWSER_FILL_ID,
    BROWSER_SCREENSHOT_ID,
    BROWSER_BACK_ID,
    BROWSER_CLOSE_ID,
)


def default_browser_resource_for_user(user_id: UUID) -> str:
    """Return canonical per-user browser resource ID for MOD-08 / OpenFGA Stage-2 checks."""
    return f"browser_user_{user_id.hex}"


_BARRIER_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "detected": {"type": "boolean"},
        "kind": {"type": ["string", "null"]},
        "reason": {"type": ["string", "null"]},
        "url": {"type": ["string", "null"]},
        "title": {"type": ["string", "null"]},
    },
    "required": ["detected"],
    "additionalProperties": False,
}

_LOCATOR_INPUT_PROPS: dict[str, Any] = {
    "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
    "role": {
        "type": "string",
        "minLength": 1,
        "maxLength": 64,
        "description": "Preferred ARIA role (e.g. button, link, textbox, searchbox, combobox).",
    },
    "name": {
        "type": "string",
        "minLength": 1,
        "maxLength": 200,
        "description": "Accessible name used with role.",
    },
    "label": {
        "type": "string",
        "minLength": 1,
        "maxLength": 200,
        "description": "Associated form label text.",
    },
    "placeholder": {
        "type": "string",
        "minLength": 1,
        "maxLength": 200,
        "description": "Input placeholder text.",
    },
    "text": {
        "type": "string",
        "minLength": 1,
        "maxLength": 200,
        "description": "Visible element text.",
    },
    "test_id": {
        "type": "string",
        "minLength": 1,
        "maxLength": 128,
        "description": "data-testid attribute value.",
    },
    "selector": {
        "type": "string",
        "minLength": 1,
        "maxLength": 300,
        "description": "Fallback CSS selector when no accessible locator applies.",
    },
    "exact": {"type": "boolean"},
    "index": {"type": "integer", "minimum": 0, "maximum": 100},
}


def build_browser_navigate_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.navigate`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=BROWSER_NAVIGATE_ID,
        tool_version="1.0.0",
        display_name="Browser Navigate",
        description=(
            "Open an HTTP/HTTPS URL in the user's isolated Chromium browser session and return "
            "the final URL, page title, HTTP status, and any CAPTCHA/login barrier signal."
        ),
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "url": {"type": "string", "minLength": 1, "maxLength": 2048},
                "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
                "wait_until": {
                    "type": "string",
                    "enum": ["domcontentloaded", "load", "commit"],
                },
            },
            "required": ["url"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "url": {"type": "string"},
                "title": {"type": "string"},
                "status_code": {"type": "integer"},
                "content_type": {"type": "string"},
                "recovered_from_crash": {"type": "boolean"},
                "human_takeover_required": {"type": "boolean"},
                "barrier": _BARRIER_SCHEMA,
            },
            "required": [
                "session_id",
                "url",
                "title",
                "status_code",
                "content_type",
                "recovered_from_crash",
                "human_takeover_required",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_extract_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.extract`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=BROWSER_EXTRACT_ID,
        tool_version="1.0.0",
        display_name="Browser Extract Content",
        description=(
            "Extract bounded readable text, headings, links, and accessible interactive elements "
            "(ARIA roles, labels, placeholders) from the current browser page."
        ),
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
                "max_chars": {"type": "integer", "minimum": 200, "maximum": 3500},
                "include_links": {"type": "boolean"},
                "include_interactive": {"type": "boolean"},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "url": {"type": "string"},
                "title": {"type": "string"},
                "text": {"type": "string"},
                "text_length": {"type": "integer"},
                "truncated": {"type": "boolean"},
                "headings": {"type": "array"},
                "links": {"type": "array"},
                "interactive_elements": {"type": "array"},
                "human_takeover_required": {"type": "boolean"},
                "barrier": _BARRIER_SCHEMA,
            },
            "required": [
                "session_id",
                "url",
                "title",
                "text",
                "text_length",
                "truncated",
                "headings",
                "links",
                "interactive_elements",
                "human_takeover_required",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_click_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.click`` (SENSITIVE_WRITE, approval-governed)."""
    return ToolDefinition(
        tool_id=BROWSER_CLICK_ID,
        tool_version="1.0.0",
        display_name="Browser Click Element",
        description=(
            "Click a validated visible element on the current browser page using accessible "
            "locators (role+name, label, text, placeholder, test_id, or fallback selector). "
            "Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": dict(_LOCATOR_INPUT_PROPS),
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "clicked": {"type": "boolean"},
                "target_description": {"type": "string"},
                "url": {"type": "string"},
                "title": {"type": "string"},
                "navigated": {"type": "boolean"},
                "human_takeover_required": {"type": "boolean"},
                "barrier": _BARRIER_SCHEMA,
            },
            "required": [
                "session_id",
                "clicked",
                "target_description",
                "url",
                "title",
                "human_takeover_required",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_fill_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.fill`` (SENSITIVE_WRITE, approval-governed)."""
    props = dict(_LOCATOR_INPUT_PROPS)
    props["value"] = {"type": "string", "maxLength": 4000}
    props["submit"] = {
        "type": "boolean",
        "description": "Press Enter after filling the field to submit the form.",
    }
    return ToolDefinition(
        tool_id=BROWSER_FILL_ID,
        tool_version="1.0.0",
        display_name="Browser Fill Form Field",
        description=(
            "Fill a validated form field on the current browser page (and optionally submit) "
            "using accessible locators (label, placeholder, role+name, test_id, or selector). "
            "Requires human approval under ADR-004."
        ),
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": props,
            "required": ["value"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "filled": {"type": "boolean"},
                "submitted": {"type": "boolean"},
                "target_description": {"type": "string"},
                "url": {"type": "string"},
                "title": {"type": "string"},
                "navigated": {"type": "boolean"},
                "human_takeover_required": {"type": "boolean"},
                "barrier": _BARRIER_SCHEMA,
            },
            "required": [
                "session_id",
                "filled",
                "submitted",
                "target_description",
                "url",
                "title",
                "human_takeover_required",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_screenshot_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.screenshot`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=BROWSER_SCREENSHOT_ID,
        tool_version="1.0.0",
        display_name="Browser Screenshot",
        description="Capture a PNG screenshot of the current browser page and return its file reference.",
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
                "full_page": {"type": "boolean"},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "screenshot_id": {"type": "string"},
                "file_path": {"type": "string"},
                "mime_type": {"type": "string"},
                "bytes_size": {"type": "integer"},
                "full_page": {"type": "boolean"},
                "url": {"type": "string"},
                "title": {"type": "string"},
            },
            "required": [
                "session_id",
                "screenshot_id",
                "file_path",
                "mime_type",
                "bytes_size",
                "full_page",
                "url",
                "title",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_back_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.back`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=BROWSER_BACK_ID,
        tool_version="1.0.0",
        display_name="Browser Navigate Back",
        description="Navigate back to the previous page in the current browser session history.",
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        required_resource_relation=ResourceRelation.READER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "navigated_back": {"type": "boolean"},
                "url": {"type": "string"},
                "title": {"type": "string"},
                "human_takeover_required": {"type": "boolean"},
                "barrier": _BARRIER_SCHEMA,
            },
            "required": [
                "session_id",
                "navigated_back",
                "url",
                "title",
                "human_takeover_required",
            ],
            "additionalProperties": False,
        },
    )


def build_browser_close_definition() -> ToolDefinition:
    """Return MOD-07 contract for ``browser.close`` (LOW_RISK_WRITE)."""
    return ToolDefinition(
        tool_id=BROWSER_CLOSE_ID,
        tool_version="1.0.0",
        display_name="Browser Close Session",
        description="Close the caller's isolated browser session and release its Chromium context.",
        adapter_type=AdapterType.PLAYWRIGHT_RPC,
        isolation_zone=IsolationZone.ZONE_2_BROWSER,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        input_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "maxLength": 128},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "session_id": {"type": "string"},
                "closed": {"type": "boolean"},
            },
            "required": ["session_id", "closed"],
            "additionalProperties": False,
        },
    )


def _wrap_browser_call(
    fn: Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]],
    *,
    allow_uncertain_escalation: bool = False,
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _adapter(ctx: ToolExecutionContext, arguments: Mapping[str, Any]) -> dict[str, Any]:
        try:
            return fn(ctx, arguments)
        except BrowserSecurityError as exc:
            raise TerminalToolError(str(exc), error_code=exc.error_code) from exc
        except BrowserOperationError as exc:
            if allow_uncertain_escalation and exc.outcome_uncertain:
                # Propagate to MOD-08 so the receipt is marked UNKNOWN_OUTCOME (no silent replay).
                raise
            if exc.retryable:
                raise SafeRetryableToolError(str(exc), error_code=exc.error_code) from exc
            raise TerminalToolError(str(exc), error_code=exc.error_code) from exc

    return _adapter


def register_browser_tools(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    browser_manager: PlaywrightBrowserManager,
    *,
    actor: str = "system:browser_tools",
    correlation_id: UUID | None = None,
) -> dict[str, ToolDefinition]:
    """Register all 7 MOD-13 browser tools in MOD-07 and bind their adapters into MOD-08."""
    definitions = (
        build_browser_navigate_definition(),
        build_browser_extract_definition(),
        build_browser_click_definition(),
        build_browser_fill_definition(),
        build_browser_screenshot_definition(),
        build_browser_back_definition(),
        build_browser_close_definition(),
    )
    registered: dict[str, ToolDefinition] = {}
    for definition in definitions:
        registered[definition.tool_id] = tool_registry.register_tool(
            definition,
            actor=actor,
            correlation_id=correlation_id,
        )

    gateway.register_adapter(
        BROWSER_NAVIGATE_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.navigate(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                url=str(args["url"]),
                session_id=str(args["session_id"]) if args.get("session_id") else None,
                wait_until=str(args.get("wait_until") or "domcontentloaded"),
            )
        ),
    )
    gateway.register_adapter(
        BROWSER_EXTRACT_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.extract(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                session_id=str(args["session_id"]) if args.get("session_id") else None,
                max_chars=int(args.get("max_chars", 2500)),
                include_links=bool(args.get("include_links", True)),
                include_interactive=bool(args.get("include_interactive", True)),
            )
        ),
    )
    gateway.register_adapter(
        BROWSER_CLICK_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.click(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                session_id=str(args["session_id"]) if args.get("session_id") else None,
                role=str(args["role"]) if args.get("role") else None,
                name=str(args["name"]) if args.get("name") else None,
                label=str(args["label"]) if args.get("label") else None,
                placeholder=str(args["placeholder"]) if args.get("placeholder") else None,
                text=str(args["text"]) if args.get("text") else None,
                test_id=str(args["test_id"]) if args.get("test_id") else None,
                selector=str(args["selector"]) if args.get("selector") else None,
                exact=bool(args.get("exact", False)),
                index=int(args["index"]) if args.get("index") is not None else None,
            ),
            allow_uncertain_escalation=True,
        ),
    )
    gateway.register_adapter(
        BROWSER_FILL_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.fill(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                value=str(args["value"]),
                session_id=str(args["session_id"]) if args.get("session_id") else None,
                role=str(args["role"]) if args.get("role") else None,
                name=str(args["name"]) if args.get("name") else None,
                label=str(args["label"]) if args.get("label") else None,
                placeholder=str(args["placeholder"]) if args.get("placeholder") else None,
                text=str(args["text"]) if args.get("text") else None,
                test_id=str(args["test_id"]) if args.get("test_id") else None,
                selector=str(args["selector"]) if args.get("selector") else None,
                exact=bool(args.get("exact", False)),
                index=int(args["index"]) if args.get("index") is not None else None,
                submit=bool(args.get("submit", False)),
            ),
            allow_uncertain_escalation=True,
        ),
    )
    gateway.register_adapter(
        BROWSER_SCREENSHOT_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.screenshot(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                session_id=str(args["session_id"]) if args.get("session_id") else None,
                full_page=bool(args.get("full_page", False)),
            )
        ),
    )
    gateway.register_adapter(
        BROWSER_BACK_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.back(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                session_id=str(args["session_id"]) if args.get("session_id") else None,
            )
        ),
    )
    gateway.register_adapter(
        BROWSER_CLOSE_ID,
        _wrap_browser_call(
            lambda ctx, args: browser_manager.close_session(
                tenant_id=ctx.tenant_id,
                user_id=ctx.actor_user_id,
                session_id=str(args["session_id"]) if args.get("session_id") else None,
            )
        ),
    )
    return registered
