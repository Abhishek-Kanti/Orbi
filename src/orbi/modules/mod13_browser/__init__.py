"""MOD-13: Playwright Browser Automation Engine (Zone 2)."""

from orbi.modules.mod13_browser.barriers import BarrierDetection, detect_page_barrier
from orbi.modules.mod13_browser.security import (
    BrowserNetworkPolicy,
    BrowserSecurityError,
    ValidatedDestination,
    is_ip_blocked,
    normalize_domain_allowlist,
)
from orbi.modules.mod13_browser.session_manager import (
    BrowserOperationError,
    BrowserSessionForbiddenError,
    PlaywrightBrowserManager,
)
from orbi.modules.mod13_browser.tools import (
    ALL_BROWSER_TOOL_IDS,
    BROWSER_BACK_ID,
    BROWSER_CLICK_ID,
    BROWSER_CLOSE_ID,
    BROWSER_EXTRACT_ID,
    BROWSER_FILL_ID,
    BROWSER_NAVIGATE_ID,
    BROWSER_SCREENSHOT_ID,
    build_browser_back_definition,
    build_browser_click_definition,
    build_browser_close_definition,
    build_browser_extract_definition,
    build_browser_fill_definition,
    build_browser_navigate_definition,
    build_browser_screenshot_definition,
    default_browser_resource_for_user,
    register_browser_tools,
)

__all__ = [
    "ALL_BROWSER_TOOL_IDS",
    "BROWSER_BACK_ID",
    "BROWSER_CLICK_ID",
    "BROWSER_CLOSE_ID",
    "BROWSER_EXTRACT_ID",
    "BROWSER_FILL_ID",
    "BROWSER_NAVIGATE_ID",
    "BROWSER_SCREENSHOT_ID",
    "BarrierDetection",
    "BrowserNetworkPolicy",
    "BrowserOperationError",
    "BrowserSecurityError",
    "BrowserSessionForbiddenError",
    "PlaywrightBrowserManager",
    "ValidatedDestination",
    "build_browser_back_definition",
    "build_browser_click_definition",
    "build_browser_close_definition",
    "build_browser_extract_definition",
    "build_browser_fill_definition",
    "build_browser_navigate_definition",
    "build_browser_screenshot_definition",
    "default_browser_resource_for_user",
    "detect_page_barrier",
    "is_ip_blocked",
    "normalize_domain_allowlist",
    "register_browser_tools",
]
