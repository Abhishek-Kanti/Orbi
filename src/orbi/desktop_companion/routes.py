"""Exact 69-route NOCA v0.0.2 controller allowlist and fail-closed read-only policy gate.

Preserves NVIDIA's `noca_agent/lite.py` route allowlist and path-validation invariants:
- 27 computer routes (17 read-only, 10 mutating)
- 26 browser routes (10 read-only, 16 mutating)
- 16 terminal routes (10 read-only, 6 mutating)
- Total: 69 routes (37 read-only, 32 mutating)
"""

from __future__ import annotations

import re

from .errors import CompanionReadOnlyPolicyError, CompanionRouteError
from .models import RouteSpec

MAX_RESPONSE_BYTES: int = 32 * 1024 * 1024  # 32 MiB (parity with noca_agent/lite.py)
_ID_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}"

ROUTES: tuple[RouteSpec, ...] = tuple(
    RouteSpec(*row)
    for row in (
        # Computer Interaction (:8000) — 27 routes (17 read-only, 10 mutating)
        ("computer.health_live", "computer", "GET", "/health/live", False, "Service liveness"),
        ("computer.health_ready", "computer", "GET", "/health/ready", False, "Service readiness"),
        ("computer.screenshot", "computer", "GET", "/screenshot/", False, "Capture desktop screenshot"),
        ("computer.screen", "computer", "GET", "/screenshot/screen", False, "Screen geometry"),
        ("computer.screenshot_capabilities", "computer", "GET", "/screenshot/capabilities", False, "Screenshot capabilities"),
        ("computer.artifact", "computer", "GET", "/artifacts/{artifact_id}", False, "Download retained screenshot artifact"),
        ("computer.actions", "computer", "POST", "/actions", True, "Run up to 20 actions against an observed state_id"),
        ("computer.mouse_click", "computer", "POST", "/mouse/click", True, "Click"),
        ("computer.mouse_move", "computer", "POST", "/mouse/moveTo", True, "Move the pointer"),
        ("computer.mouse_drag", "computer", "POST", "/mouse/drag", True, "Drag"),
        ("computer.mouse_scroll", "computer", "POST", "/mouse/scroll", True, "Scroll"),
        ("computer.keyboard_type", "computer", "POST", "/keyboard/type", True, "Type text"),
        ("computer.keyboard_press", "computer", "POST", "/keyboard/keyPress", True, "Press a key"),
        ("computer.keyboard_hotkey", "computer", "POST", "/keyboard/hotkey", True, "Press a key combination"),
        ("computer.keyboard_key_down_up", "computer", "POST", "/keyboard/keyDownUp", True, "Hold and release a key"),
        ("computer.accessibility_action", "computer", "POST", "/accessibility/action", True, "Run semantic action on accessibility ref"),
        ("computer.accessibility_roots", "computer", "GET", "/accessibility/roots", False, "List accessibility roots"),
        ("computer.accessibility_windows", "computer", "GET", "/accessibility/windows", False, "List windows"),
        ("computer.accessibility_capabilities", "computer", "GET", "/accessibility/capabilities", False, "Accessibility capabilities"),
        ("computer.accessibility_snapshot", "computer", "POST", "/accessibility/snapshot", False, "Retain an accessibility snapshot"),
        ("computer.accessibility_search", "computer", "POST", "/accessibility/search", False, "Search a retained snapshot"),
        ("computer.accessibility_expand", "computer", "POST", "/accessibility/expand", False, "Expand a snapshot node"),
        ("computer.accessibility_inspect", "computer", "POST", "/accessibility/inspect", False, "Inspect node fields"),
        ("computer.accessibility_read_text", "computer", "POST", "/accessibility/read-text", False, "Read node text"),
        ("computer.accessibility_diagnostics", "computer", "GET", "/accessibility/diagnostics", False, "Accessibility diagnostics"),
        ("computer.input_config", "computer", "GET", "/debug/inputConfig", False, "Input configuration"),
        ("computer.valid_keys", "computer", "GET", "/debug/validKeys", False, "Valid key names"),
        # Browser Use (:8001) — 26 routes (10 read-only, 16 mutating)
        ("browser.health", "browser", "GET", "/health", False, "Service health"),
        ("browser.session_create", "browser", "POST", "/session/initiate", True, "Start a browser session"),
        ("browser.session_cleanup", "browser", "POST", "/session/cleanup", True, "Close a browser session"),
        ("browser.session_list", "browser", "GET", "/session/list", False, "List browser sessions"),
        ("browser.session_count", "browser", "GET", "/session/count", False, "Count browser sessions"),
        ("browser.navigate", "browser", "POST", "/navigation/go_to_url", True, "Open a URL"),
        ("browser.go_back", "browser", "POST", "/navigation/go_back", True, "Go back"),
        ("browser.refresh", "browser", "POST", "/navigation/refresh", True, "Reload the page"),
        ("browser.scroll_to_text", "browser", "POST", "/navigation/scroll_to_text", True, "Scroll to text"),
        ("browser.tab_create", "browser", "POST", "/navigation/create_new_tab", True, "Open a tab"),
        ("browser.tab_switch", "browser", "POST", "/navigation/switch_tab", True, "Switch tab"),
        ("browser.tab_close", "browser", "POST", "/navigation/close_tab", True, "Close a tab"),
        ("browser.click", "browser", "POST", "/interaction/click_element", True, "Click an element"),
        ("browser.input_text", "browser", "POST", "/interaction/input_text", True, "Type into an element"),
        ("browser.scroll", "browser", "POST", "/interaction/scroll", True, "Scroll the page"),
        ("browser.dropdown_options", "browser", "POST", "/interaction/get_dropdown_options", False, "List dropdown options"),
        ("browser.dropdown_select", "browser", "POST", "/interaction/select_dropdown_option", True, "Select a dropdown option"),
        ("browser.copy_element_text", "browser", "POST", "/interaction/copy_element_text", True, "Copy element text"),
        ("browser.paste_text", "browser", "POST", "/interaction/paste_text", True, "Paste text"),
        ("browser.clipboard_get", "browser", "GET", "/interaction/clipboard/{session_id}", False, "Read browser clipboard"),
        ("browser.clipboard_clear", "browser", "DELETE", "/interaction/clipboard/{session_id}", True, "Clear browser clipboard"),
        ("browser.page_content", "browser", "POST", "/state/get_page_content", False, "Page content"),
        ("browser.current_state", "browser", "POST", "/state/get_current_state", False, "Page state and interactive elements"),
        ("browser.download_status", "browser", "POST", "/download/get_status", False, "Download status"),
        ("browser.download_progress", "browser", "POST", "/download/get_progress", False, "Download progress"),
        ("browser.download_list", "browser", "POST", "/download/get_all", False, "List downloads"),
        # Terminal Use (:8002) — 16 routes (10 read-only, 6 mutating)
        ("terminal.health", "terminal", "GET", "/health", False, "Service health"),
        ("terminal.server_status", "terminal", "GET", "/status", False, "Server and operator status"),
        ("terminal.command_execute", "terminal", "POST", "/command/execute", True, "Run a command and wait"),
        ("terminal.command_execute_async", "terminal", "POST", "/command/execute-async", True, "Start a command"),
        ("terminal.working_directory_get", "terminal", "GET", "/command/working-directory", False, "Current directory"),
        ("terminal.working_directory_set", "terminal", "POST", "/command/working-directory", True, "Change directory"),
        ("terminal.file_read", "terminal", "POST", "/file/read", False, "Read a file"),
        ("terminal.file_write", "terminal", "POST", "/file/write", True, "Write a file"),
        ("terminal.file_exists", "terminal", "POST", "/file/exists", False, "Check a path exists"),
        ("terminal.file_is_directory", "terminal", "POST", "/file/is-directory", False, "Check a path is a directory"),
        ("terminal.operation_list", "terminal", "GET", "/operation/", False, "List operations"),
        ("terminal.operation_status", "terminal", "GET", "/operation/{operation_id}", False, "Operation status"),
        ("terminal.operation_cancel", "terminal", "DELETE", "/operation/{operation_id}", True, "Cancel an operation"),
        ("terminal.operation_output", "terminal", "POST", "/operation/output", False, "Latest terminal output"),
        ("terminal.operation_state", "terminal", "POST", "/operation/state", False, "Terminal operator state"),
        ("terminal.operation_cleanup", "terminal", "POST", "/operation/cleanup", True, "Reset the terminal operator"),
    )
)

_COMPILED_ROUTES: tuple[tuple[RouteSpec, re.Pattern[str]], ...] = tuple(
    (
        route,
        re.compile("^" + re.sub(r"\\\{[a-z_]+\\\}", _ID_SEGMENT, re.escape(route.path)) + "$"),
    )
    for route in ROUTES
)


# Strict P3-0F safe desktop-observation allowlist: excludes mutating routes AND excludes
# unrestricted host file reads (`terminal.file_read`), filesystem probes, terminal stdout
# scraping, browser clipboard/page content scraping, and debug endpoints.
SAFE_READ_ONLY_OBSERVATION_ROUTES: frozenset[str] = frozenset(
    {
        "computer.health_live",
        "computer.health_ready",
        "computer.screenshot",
        "computer.screen",
        "computer.screenshot_capabilities",
        "computer.artifact",
        "computer.accessibility_roots",
        "computer.accessibility_windows",
        "computer.accessibility_capabilities",
        "computer.accessibility_snapshot",
        "computer.accessibility_search",
        "computer.accessibility_expand",
        "computer.accessibility_inspect",
        "computer.accessibility_read_text",
        "browser.health",
        "terminal.health",
    }
)

_SENSITIVE_READ_ONLY_ROUTES: frozenset[str] = frozenset(
    r.name for r in ROUTES if (not r.mutating and r.name not in SAFE_READ_ONLY_OBSERVATION_ROUTES)
)

_PARAM_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")
_ALLOWED_QUERY_PARAMS_BY_ROUTE: dict[str, frozenset[str]] = {
    "computer.accessibility_roots": frozenset({"query", "limit"}),
    "computer.accessibility_windows": frozenset({"query", "limit"}),
    "computer.screenshot": frozenset({"root_id", "display_id"}),
}


def validate_call_parameters(
    route: RouteSpec,
    *,
    params: dict[str, object] | None = None,
    timeout_s: float = 30.0,
) -> None:
    """Reject malformed timeouts, unexpected query parameter keys, or control characters."""
    import math

    if not isinstance(timeout_s, (int, float)) or math.isnan(timeout_s) or math.isinf(timeout_s):
        raise CompanionRouteError("invalid_timeout", f"Timeout must be finite: {timeout_s!r}")
    if not (0.1 <= float(timeout_s) <= 600.0):
        raise CompanionRouteError("invalid_timeout", f"Timeout out of bounds [0.1, 600]: {timeout_s!r}")
    if params is None:
        return
    if not isinstance(params, dict):
        raise CompanionRouteError("invalid_params", "Query params must be a mapping")
    allowed_keys = _ALLOWED_QUERY_PARAMS_BY_ROUTE.get(route.name, frozenset())
    for k, v in params.items():
        if not isinstance(k, str) or not _PARAM_KEY_RE.match(k):
            raise CompanionRouteError("invalid_param_key", f"Invalid query parameter key: {k!r}")
        if k not in allowed_keys:
            raise CompanionRouteError(
                "unexpected_param_key",
                f"Query parameter {k!r} is not allowed on route {route.name}",
            )
        if not isinstance(v, (str, int, float, bool)):
            raise CompanionRouteError("invalid_param_value", f"Unsupported param value type for {k!r}")
        if isinstance(v, str) and (len(v) > 512 or any(ord(ch) < 32 for ch in v)):
            raise CompanionRouteError("invalid_param_value", f"Control character or oversize value for {k!r}")


def match_route(
    service: str,
    method: str,
    path: str,
    *,
    read_only_only: bool = True,
    allow_sensitive_reads: bool = False,
) -> RouteSpec:
    """Validate service/method/path against the exact NOCA route allowlist.

    Rejects path traversal, query smuggling, unknown routes, mutating routes (when
    `read_only_only=True`), and sensitive non-desktop reads such as `terminal.file_read`
    or `browser.clipboard_get` (unless `allow_sensitive_reads=True`).
    """
    normalized_method = (method or "").upper()
    if (
        not isinstance(path, str)
        or not path.startswith("/")
        or "//" in path
        or any(ch in path for ch in "?#%\\\r\n\x00")
        or any(part in (".", "..") for part in path.split("/"))
    ):
        raise CompanionRouteError("invalid_path", f"Invalid controller path: {path!r}")

    for route, pattern in _COMPILED_ROUTES:
        if route.service == service and route.method == normalized_method and pattern.match(path):
            if read_only_only and route.mutating:
                raise CompanionReadOnlyPolicyError(
                    "mutation_forbidden_read_only_mode",
                    f"Route {route.name} ({route.method} {route.path}) is mutating and blocked in P3-0F read-only mode",
                )
            if not allow_sensitive_reads and not route.mutating and route.name not in SAFE_READ_ONLY_OBSERVATION_ROUTES:
                raise CompanionReadOnlyPolicyError(
                    "sensitive_read_forbidden",
                    f"Route {route.name} ({route.method} {route.path}) can expose arbitrary files, terminal output, or sensitive browser/clipboard data and is blocked without explicit authorization",
                )
            return route

    raise CompanionRouteError(
        "unknown_route",
        f"Route not in NOCA v0.0.2 allowlist: service={service!r} method={normalized_method!r} path={path!r}",
    )


def route_inventory_summary() -> dict[str, dict[str, int]]:
    """Return exact counts per service and mutating/read-only split."""
    summary: dict[str, dict[str, int]] = {}
    for route in ROUTES:
        bucket = summary.setdefault(route.service, {"read_only": 0, "mutating": 0, "total": 0})
        bucket["mutating" if route.mutating else "read_only"] += 1
        bucket["total"] += 1
    return summary
