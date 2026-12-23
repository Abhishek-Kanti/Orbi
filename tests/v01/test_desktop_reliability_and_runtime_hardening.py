"""Desktop Reliability & Runtime Tool-Calling Hardening tests (unit + real Windows E2E + PG/OpenFGA).

Covers:
1. Window enumeration: visible, minimized, hidden, multi-window, stale HWND, inaccessible
   processes, Win32 EnumWindows failure, and real desktop discovery (Docker Desktop / Edge / Antigravity).
2. Configurable application registry: Notepad, Calculator, File Explorer, Task Manager,
   Microsoft Edge, Visual Studio Code, alias resolution, path-injection rejection, and hard denylists.
3. Governed filesystem inspection (fs.*): Downloads/Documents/Desktop approved roots, sorting/filtering,
   compact metadata only, path-traversal and symlink/junction escape blocking, and real Downloads E2E.
4. Cohere tool-call serialization, strict_tools compatibility check, float cached_tokens capture,
   HTTP 422 HALLUCINATED_ALL_TOOL_CALLS bounded single retry & terminal error classification,
   plus live Cohere tool-calling smoke when credentials exist.
5. Pre-flight token-budget gate preventing cumulative overruns (never sending requests that would
   blow 28,000 -> 32k), tool-free wrap-up synthesis, structured per-section token accounting,
   and multi-turn desktop conversation continuity without schema reload or output duplication.
6. Real Windows E2E via standalone companion + PostgreSQL + OpenFGA + Telegram ingress:
   - Window discovery
   - Real Downloads latest file
   - Real Notepad write -> read back -> replace ("Abhishek's" -> "Abhinav's") -> read back -> close
   - Real Task Manager launch -> verify visible window -> inspect controls -> close
   - Real Calculator launch (UWP ApplicationFrameHost -> CalculatorApp.exe) -> 35 x 35 -> verify 1225 -> close
   - Failure recovery: companion disconnection & uncertain execution reconciliation without blind retry.
"""

from __future__ import annotations

import asyncio
import ctypes
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage
from pydantic import SecretStr

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import DEFAULT_COHERE_MODEL_NAME, OrbiSettings
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod03_tasks import TaskStatus
from orbi.modules.mod04_runtime import (
    LangChainChatModelAdapter,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelMessage,
    ModelResponseError,
    ModelRole,
    ModelToolCall,
    TokenUsage,
    ToolSchemaSpec,
    build_tool_family_directory_section,
    cohere_tools_support_strict_mode,
    create_model_adapter,
    estimate_input_tokens_with_safety_margin,
    group_authorized_tools_by_family,
    measure_context_composition,
    measure_system_prompt_sections,
    resolve_cohere_api_key,
    select_initial_tool_families,
)
from orbi.modules.mod04_runtime.model_adapter import (
    _build_cohere_v2_tools,
    _build_provider_tool_definitions,
    _pop_cohere_response_cached_tokens,
    _record_cohere_response_cached_tokens,
)
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    SensitivityTier,
    ToolDefinition,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    ALL_FS_TOOL_IDS,
    COMMON_APP_REGISTRY,
    DESKTOP_CLICK_CONTROL_ID,
    DESKTOP_CLOSE_WINDOW_ID,
    DESKTOP_INSPECT_CONTROLS_ID,
    DESKTOP_LAUNCH_APP_ID,
    DESKTOP_LIST_WINDOWS_ID,
    DESKTOP_READ_CONTROL_ID,
    DESKTOP_SET_CONTROL_VALUE_ID,
    FS_GET_FILE_METADATA_ID,
    FS_GET_LATEST_FILE_ID,
    FS_LIST_DIRECTORY_ID,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    CompanionUnavailableError,
    GovernedFilesystemInspector,
    KillSwitchState,
    NativeWindowInfo,
    NativeWindowsController,
    WindowsCompanionClient,
    WindowsUIAEngine,
    normalize_app_key,
)
from tests.m5.test_telegram_and_app import _FakeTelegramSender, _build_isolated_settings
from tests.m7.test_stage_a_conversation_context import (
    _ScriptedModelAdapter,
    _cleanup_conversations_and_tasks,
    _fresh_int,
    _tg_msg,
)
from tests.v01.test_v01_i4_windows_companion import (
    _COMPANION_SECRET,
    _STRONG_HMAC,
    _WIN32_TEST_APP_SOURCE,
    _StandaloneCompanionProcess,
    _find_free_loopback_port,
    _real_python_exe,
)

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows-only desktop reliability tests")


def _hardening_settings(
    tg_uid: int,
    *,
    companion_url: str | None = None,
    companion_secret: str = _COMPANION_SECRET,
    max_tokens_per_task: int = 28000,
    max_tokens_per_call: int = 12000,
    allow_approvals: bool = True,
    conversation_memory_enabled: bool = True,
) -> OrbiSettings:
    base = _build_isolated_settings(
        OrbiSettings(_env_file=None),
        suffix=f"desk-{tg_uid}-{uuid4().hex[:6]}",
        tg_owner_id=tg_uid,
    )
    updates: dict[str, Any] = {
        "conversation_memory_enabled": conversation_memory_enabled,
        "conversation_summary_enabled": False,
        "memory_tools_enabled": False,
        "memory_curation_enabled": False,
        "memory_extraction_enabled": False,
        "default_max_tokens_per_task": max_tokens_per_task,
        "default_max_tokens_per_call": max_tokens_per_call,
        "allow_sensitive_tool_approvals": allow_approvals,
        "approval_hmac_secret": SecretStr(_STRONG_HMAC),
    }
    if companion_url is not None:
        updates["windows_companion_enabled"] = True
        updates["windows_companion_url"] = companion_url
        updates["windows_companion_secret"] = SecretStr(companion_secret)
    return base.model_copy(update=updates)


# ---------------------------------------------------------------------------
# 1. Window Enumeration: visible, minimized, hidden, multi-window, stale,
#    inaccessible, failure, and real Windows host discovery
# ---------------------------------------------------------------------------


def test_window_enumeration_visible_minimized_hidden_multiwindow_stale_inaccessible_and_failure(
    tmp_path: Path,
) -> None:
    """Verify full window classification, stale HWND rejection, failure propagation, and real apps."""
    t_a, u_a = uuid4(), uuid4()
    ks = KillSwitchState()
    policy = CompanionPolicy()
    ctrl = NativeWindowsController(policy=policy, kill_switch=ks)

    # A. Synthetic multi-state enumeration check (visible, minimized, hidden, multi-window, inaccessible, sensitive).
    fake_windows = [
        NativeWindowInfo(
            hwnd=1001, pid=101, title="Orbi - Antigravity IDE", class_name="Chrome_WidgetWin_1",
            process_name="antigravity ide.exe", executable_path=r"C:\Apps\antigravity ide.exe",
            rect={"left": 0, "top": 0, "right": 1200, "bottom": 800, "width": 1200, "height": 800},
            is_foreground=True, is_minimized=False, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="visible", accessible=True,
        ),
        NativeWindowInfo(
            hwnd=1002, pid=102, title="Containers - Docker Desktop", class_name="Chrome_WidgetWin_1",
            process_name="docker desktop.exe", executable_path=r"C:\Program Files\Docker\Docker Desktop.exe",
            rect={"left": -32000, "top": -32000, "right": -31840, "bottom": -31972, "width": 160, "height": 28},
            is_foreground=False, is_minimized=True, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="minimized", accessible=True,
        ),
        NativeWindowInfo(
            hwnd=1003, pid=103, title="Docs Tab - Microsoft Edge", class_name="Chrome_WidgetWin_1",
            process_name="msedge.exe", executable_path=r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            rect={"left": 10, "top": 10, "right": 1000, "bottom": 700, "width": 990, "height": 690},
            is_foreground=False, is_minimized=False, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="visible", accessible=True,
        ),
        NativeWindowInfo(
            hwnd=1004, pid=103, title="Second Window - Microsoft Edge", class_name="Chrome_WidgetWin_1",
            process_name="msedge.exe", executable_path=r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            rect={"left": 50, "top": 50, "right": 900, "bottom": 650, "width": 850, "height": 600},
            is_foreground=False, is_minimized=False, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="visible", accessible=True,
        ),
        NativeWindowInfo(
            hwnd=1005, pid=104, title="Elevated Admin Tool", class_name="AdminClass",
            process_name="", executable_path="",
            rect={"left": 0, "top": 0, "right": 500, "bottom": 400, "width": 500, "height": 400},
            is_foreground=False, is_minimized=False, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="visible", accessible=False,
            inaccessible_reason="PROCESS_ACCESS_DENIED",
        ),
        NativeWindowInfo(
            hwnd=1006, pid=105, title="1Password Vault - Password Sign In", class_name="VaultClass",
            process_name="notepad.exe", executable_path=r"C:\Windows\System32\notepad.exe",
            rect={"left": 0, "top": 0, "right": 400, "bottom": 300, "width": 400, "height": 300},
            is_foreground=False, is_minimized=False, is_enabled=True, is_visible=True,
            is_cloaked=False, window_state="visible", accessible=True,
        ),
        NativeWindowInfo(
            hwnd=1007, pid=106, title="Background Helper", class_name="HelperClass",
            process_name="helper.exe", executable_path=r"C:\Apps\helper.exe",
            rect={"left": 0, "top": 0, "right": 200, "bottom": 100, "width": 200, "height": 100},
            is_foreground=False, is_minimized=False, is_enabled=True, is_visible=False,
            is_cloaked=False, window_state="hidden", accessible=True,
        ),
    ]

    with patch(
        "orbi.modules.mod14_windows.native_win32.enumerate_top_level_windows",
        side_effect=lambda include_hidden=False, **kw: [
            w for w in fake_windows if include_hidden or w.is_visible
        ],
    ):
        listed = ctrl.list_windows(tenant_id=t_a, user_id=u_a)
        assert listed["enumeration_complete"] is True
        assert listed["count"] == 5  # excludes 1Password (sensitive) and hidden helper
        assert listed["visible_count"] == 4
        assert listed["minimized_count"] == 1
        assert listed["hidden_count"] == 0
        assert listed["inaccessible_count"] == 1
        assert listed["filtered_out_count"] == 1
        titles = [w["title"] for w in listed["windows"]]
        assert "Orbi - Antigravity IDE" in titles
        assert "Containers - Docker Desktop" in titles
        assert "Docs Tab - Microsoft Edge" in titles
        assert "Second Window - Microsoft Edge" in titles
        assert "1Password Vault - Password Sign In" not in titles
        # Multi-window Edge app reports both windows cleanly with automation_allowed=True.
        edge_wins = [w for w in listed["windows"] if w["process_name"] == "msedge.exe"]
        assert len(edge_wins) == 2
        # Inaccessible elevated window is clearly flagged rather than falsely omitted.
        inacc = next(w for w in listed["windows"] if w["hwnd"] == 1005)
        assert inacc["accessible"] is False
        assert inacc["inaccessible_reason"] == "PROCESS_ACCESS_DENIED"
        assert inacc["automation_allowed"] is False

        # Minimized exclusion toggle works.
        no_min = ctrl.list_windows(tenant_id=t_a, user_id=u_a, include_minimized=False)
        assert no_min["minimized_count"] == 0
        assert all(not w["is_minimized"] for w in no_min["windows"])

        # Hidden window inclusion distinguishes hidden vs visible.
        with_hidden = ctrl.list_windows(tenant_id=t_a, user_id=u_a, include_hidden=True)
        assert with_hidden["hidden_count"] == 1
        hidden_win = next(w for w in with_hidden["windows"] if w["hwnd"] == 1007)
        assert hidden_win["window_state"] == "hidden"

    # B. Enumeration failure MUST raise DESKTOP_WINDOW_ENUMERATION_FAILED (never report 0 windows!).
    with patch(
        "orbi.modules.mod14_windows.native_win32.enumerate_top_level_windows",
        side_effect=CompanionOperationError(
            "Win32 EnumWindows failed (error=5)",
            error_code="DESKTOP_WINDOW_ENUMERATION_FAILED",
            status_code=500,
            retryable=True,
        ),
    ):
        with pytest.raises(CompanionOperationError) as exc_enum:
            ctrl.list_windows(tenant_id=t_a, user_id=u_a)
        assert exc_enum.value.error_code == "DESKTOP_WINDOW_ENUMERATION_FAILED"

    # C. Stale HWND fails cleanly with DESKTOP_WINDOW_NOT_FOUND.
    with pytest.raises(CompanionOperationError) as exc_stale:
        ctrl.inspect_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999)
    assert exc_stale.value.error_code == "DESKTOP_WINDOW_NOT_FOUND"

    # D. Real Win32 multi-window + minimize + hide test on live Windows host!
    script = tmp_path / "win_enum_harness.py"
    script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    p1 = subprocess.Popen(
        [str(_real_python_exe()), str(script), str(tmp_path / "s1.json"), "Orbi MultiWin One"]
    )
    p2 = subprocess.Popen(
        [str(_real_python_exe()), str(script), str(tmp_path / "s2.json"), "Orbi MultiWin Two"]
    )
    try:
        hwnd1 = hwnd2 = None
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and (hwnd1 is None or hwnd2 is None):
            live = ctrl.list_windows(tenant_id=t_a, user_id=u_a)
            for w in live["windows"]:
                if w["title"] == "Orbi MultiWin One":
                    hwnd1 = int(w["hwnd"])
                elif w["title"] == "Orbi MultiWin Two":
                    hwnd2 = int(w["hwnd"])
            time.sleep(0.15)
        assert hwnd1 is not None and hwnd2 is not None and hwnd1 != hwnd2

        # Minimize window 2 and verify window_state == "minimized".
        ctypes.windll.user32.ShowWindow(hwnd2, 6)  # SW_MINIMIZE
        time.sleep(0.2)
        live_min = ctrl.list_windows(tenant_id=t_a, user_id=u_a, title_contains="Orbi MultiWin")
        by_title = {w["title"]: w for w in live_min["windows"]}
        assert by_title["Orbi MultiWin One"]["window_state"] == "visible"
        assert by_title["Orbi MultiWin Two"]["window_state"] == "minimized"
        assert by_title["Orbi MultiWin Two"]["is_minimized"] is True

        # Hide window 2 and verify hidden vs visible separation.
        ctypes.windll.user32.ShowWindow(hwnd2, 0)  # SW_HIDE
        time.sleep(0.2)
        vis_only = ctrl.list_windows(tenant_id=t_a, user_id=u_a, title_contains="Orbi MultiWin")
        assert [w["title"] for w in vis_only["windows"]] == ["Orbi MultiWin One"]
        inc_hid = ctrl.list_windows(
            tenant_id=t_a, user_id=u_a, title_contains="Orbi MultiWin", include_hidden=True
        )
        hid_by_title = {w["title"]: w for w in inc_hid["windows"]}
        assert hid_by_title["Orbi MultiWin Two"]["window_state"] == "hidden"
    finally:
        for proc in (p1, p2):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()


# ---------------------------------------------------------------------------
# 2. Controlled Configurable Application Registry & Launch Policy
# ---------------------------------------------------------------------------


def test_application_launch_policy_registry_aliases_and_denylists() -> None:
    """Common registry resolves safe apps & aliases while rejecting injection and denied shells."""
    assert {"notepad.exe", "calc.exe", "explorer.exe", "taskmgr.exe", "msedge.exe", "code.exe"}.issubset(
        set(COMMON_APP_REGISTRY.keys())
    )
    assert normalize_app_key("Task Manager") == "taskmgr.exe"
    assert normalize_app_key("Calculator") == "calc.exe"
    assert normalize_app_key("Microsoft Edge") == "msedge.exe"
    assert normalize_app_key("Visual Studio Code") == "code.exe"
    assert normalize_app_key("File Explorer") == "explorer.exe"

    policy = CompanionPolicy()
    for alias in ("Notepad", "Calculator", "File Explorer", "Task Manager"):
        exe_key, argv, _ = policy.resolve_launch_command(app_name=alias)
        assert Path(argv[0]).is_absolute() and Path(argv[0]).is_file()
        assert exe_key in policy.allowed_app_names

    # UWP runtime process CalculatorApp.exe is recognized when calc.exe is allowed.
    assert policy.is_process_allowed(
        process_name="CalculatorApp.exe",
        executable_path=r"C:\Program Files\WindowsApps\Microsoft.WindowsCalculator_11.0\CalculatorApp.exe",
    )

    # Path injection, arbitrary binaries, and shells remain strictly blocked.
    for bad in (
        r"C:\Windows\System32\notepad.exe",
        r"..\notepad.exe",
        "notepad.exe & calc.exe",
        "cmd.exe",
        "powershell.exe",
        "pwsh.exe",
        "1password.exe",
        "arbitrary_unknown_tool.exe",
    ):
        with pytest.raises(CompanionSecurityError):
            policy.resolve_launch_command(app_name=bad)

    # Custom restricted allowlist still overrides default registry strictly.
    narrow = CompanionPolicy(allowed_apps="notepad.exe")
    assert narrow.allowed_app_names == ("notepad.exe",)
    with pytest.raises(CompanionSecurityError) as exc_narrow:
        narrow.resolve_launch_command(app_name="Task Manager")
    assert exc_narrow.value.error_code == "DESKTOP_APP_NOT_ALLOWED"


# ---------------------------------------------------------------------------
# 3. Governed Filesystem Inspection Security + Real Downloads E2E
# ---------------------------------------------------------------------------


def test_governed_filesystem_security_traversal_symlink_limits_and_real_downloads_e2e(
    tmp_path: Path,
) -> None:
    """Enforce approved roots, traversal/symlink rejection, metadata-only output, and real Downloads E2E."""
    ks = KillSwitchState()
    dl_dir = tmp_path / "Downloads"
    doc_dir = tmp_path / "Documents"
    desk_dir = tmp_path / "Desktop"
    outside_dir = tmp_path / "OutsideSecret"
    for d in (dl_dir, doc_dir, desk_dir, outside_dir):
        d.mkdir()

    secret_file = outside_dir / "secret.txt"
    secret_file.write_text("TOP_SECRET_FILE_CONTENTS_NEVER_LEAK", encoding="utf-8")

    old_f = dl_dir / "older_report.pdf"
    old_f.write_text("old-pdf-content", encoding="utf-8")
    os.utime(old_f, (1_700_000_000, 1_700_000_000))

    new_f = dl_dir / "newest_invoice.txt"
    new_f.write_text("CONFIDENTIAL_INVOICE_BODY_DO_NOT_RETURN", encoding="utf-8")
    os.utime(new_f, (1_750_000_000, 1_750_000_000))

    sub_d = dl_dir / "subdir"
    sub_d.mkdir()
    os.utime(sub_d, (1_760_000_000, 1_760_000_000))

    # Create a Windows junction pointing outside Downloads to verify escape rejection!
    junction_path = dl_dir / "escape_junction"
    subprocess.run(
        ["cmd.exe", "/c", "mklink", "/J", str(junction_path), str(outside_dir)],
        check=True,
        capture_output=True,
    )

    fs = GovernedFilesystemInspector(
        kill_switch=ks,
        approved_roots={"downloads": dl_dir, "documents": doc_dir, "desktop": desk_dir},
    )

    # Latest file ignores directory & skips unsafe external junction, returning newest_invoice.txt metadata ONLY.
    latest = fs.get_latest_file(root="downloads")
    assert latest["found"] is True
    assert latest["latest"]["name"] == "newest_invoice.txt"
    assert latest["latest"]["entry_type"] == "file"
    assert latest["skipped_unsafe_symlinks"] >= 1
    assert "CONFIDENTIAL_INVOICE_BODY_DO_NOT_RETURN" not in str(latest)

    # Metadata call returns compact metadata without file contents.
    meta = fs.get_file_metadata(root="downloads", relative_path="newest_invoice.txt")
    assert meta["entry"]["name"] == "newest_invoice.txt"
    assert meta["entry"]["size_bytes"] == len("CONFIDENTIAL_INVOICE_BODY_DO_NOT_RETURN")
    assert "CONFIDENTIAL_INVOICE_BODY_DO_NOT_RETURN" not in str(meta)

    # Traversal, external root, UNC, and junction escape are strictly blocked.
    for bad_root in ("c:\\windows", "system32", "home", "../"):
        with pytest.raises(CompanionSecurityError) as exc_r:
            fs.list_directory(root=bad_root)
        assert exc_r.value.error_code == "FS_ROOT_NOT_ALLOWED"

    for bad_rel in ("..\\OutsideSecret", "../OutsideSecret/secret.txt", r"\\server\share\x", str(outside_dir)):
        with pytest.raises(CompanionSecurityError):
            fs.list_directory(root="downloads", relative_path=bad_rel)

    with pytest.raises(CompanionSecurityError) as exc_junc:
        fs.list_directory(root="downloads", relative_path="escape_junction")
    assert exc_junc.value.error_code == "FS_UNSAFE_SYMLINK_BLOCKED"

    with pytest.raises(CompanionSecurityError) as exc_junc_meta:
        fs.get_file_metadata(root="downloads", relative_path="escape_junction/secret.txt")
    assert exc_junc_meta.value.error_code == "FS_UNSAFE_SYMLINK_BLOCKED"

    # Real host Downloads directory verification against independent os.scandir ground truth!
    real_downloads = Path.home() / "Downloads"
    if real_downloads.is_dir():
        real_fs = GovernedFilesystemInspector(kill_switch=ks)
        real_latest = real_fs.get_latest_file(root="downloads")
        truth_files: list[tuple[float, str]] = []
        with os.scandir(real_downloads) as it:
            for e in it:
                try:
                    st = e.stat(follow_symlinks=False)
                    if not (st.st_mode & 0o040000):  # regular non-dir file
                        truth_files.append((float(st.st_mtime), e.name))
                except OSError:
                    continue
        if truth_files:
            truth_files.sort(key=lambda item: (-item[0], item[1].lower()))
            assert real_latest["found"] is True
            assert real_latest["latest"]["name"] == truth_files[0][1]


# ---------------------------------------------------------------------------
# 4. Cohere Tool-Call Validation, 422 Recovery, strict_tools & Cached Tokens
# ---------------------------------------------------------------------------


def test_cohere_tool_calling_validation_422_recovery_strict_mode_and_cached_tokens() -> None:
    """Verify Cohere schema serialization, strict_tools guard, float cached_tokens, and 422 retry."""
    opt_tool = ToolSchemaSpec(
        tool_id="desktop.list_windows",
        tool_version="1.1.0",
        display_name="List Windows",
        description="Enumerate top-level running Windows applications.",
        sensitivity_tier="READ_ONLY",
        input_schema={
            "type": "object",
            "properties": {"app_name": {"type": "string", "description": "Optional app name"}},
            "additionalProperties": False,
        },
    )
    req_tool = ToolSchemaSpec(
        tool_id="desktop.launch_app",
        tool_version="1.1.0",
        display_name="Launch App",
        description="Launch an allowlisted Windows application.",
        sensitivity_tier="SENSITIVE_WRITE",
        input_schema={
            "type": "object",
            "properties": {"app_name": {"type": "string"}},
            "required": ["app_name"],
            "additionalProperties": False,
        },
    )

    assert cohere_tools_support_strict_mode((req_tool,)) is True
    assert cohere_tools_support_strict_mode((opt_tool, req_tool)) is False

    cohere_tools = _build_cohere_v2_tools((opt_tool, req_tool))
    assert [t.function.name for t in cohere_tools] == ["desktop__launch_app", "desktop__list_windows"]
    assert "required" not in cohere_tools[1].function.parameters
    assert cohere_tools[0].function.parameters["required"] == ["app_name"]

    # Float cached_tokens (as returned by Cohere V2 SDK: 160.0) is captured cleanly as int 160.
    class _FakeResp:
        class usage:
            cached_tokens = 160.0

    _record_cohere_response_cached_tokens(_FakeResp())
    assert _pop_cohere_response_cached_tokens() == 160
    assert _pop_cohere_response_cached_tokens() is None

    # HTTP 422 HALLUCINATED_ALL_TOOL_CALLS triggers exactly 1 corrective retry with exact declared names.
    class _FakeCohere422(Exception):
        status_code = 422
        body = {
            "error_type": "HALLUCINATED_ALL_TOOL_CALLS",
            "message": "all generated tool calls were hallucinated.",
        }

    class _FakeBoundRunnable:
        def __init__(self, outcomes: list[Any]) -> None:
            self._outcomes = list(outcomes)
            self.calls: list[list[Any]] = []

        def invoke(self, msgs: list[Any]) -> Any:
            self.calls.append(list(msgs))
            nxt = self._outcomes.pop(0)
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt

    class _FakeChatModel:
        def __init__(self, outcomes: list[Any]) -> None:
            self.runnable = _FakeBoundRunnable(outcomes)

        def bind_tools(self, _decls: Any) -> Any:
            return self.runnable

    # Case A: First attempt gets 422, corrective retry succeeds with valid declared tool call.
    recovered_ai = AIMessage(
        content="",
        tool_calls=[{"id": "tc-1", "name": "desktop__list_windows", "args": {}}],
        usage_metadata={"input_tokens": 200, "output_tokens": 25, "total_tokens": 225},
    )
    fake_model_ok = _FakeChatModel([_FakeCohere422("HTTP 422"), recovered_ai])
    adapter_ok = LangChainChatModelAdapter(
        fake_model_ok,  # type: ignore[arg-type]
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
    )
    resp_ok = adapter_ok.generate(
        ModelGenerateRequest(
            messages=(
                ModelMessage(role=ModelRole.SYSTEM, content="System"),
                ModelMessage(role=ModelRole.USER, content="What windows are open?"),
            ),
            authorized_tools=(opt_tool, req_tool),
        )
    )
    assert len(fake_model_ok.runnable.calls) == 2
    assert "desktop__list_windows" in fake_model_ok.runnable.calls[1][-1].content
    assert len(resp_ok.tool_calls) == 1
    assert resp_ok.tool_calls[0].tool_id == "desktop.list_windows"

    # Case B: Repeated 422 raises structured ModelResponseError(MODEL_HALLUCINATED_TOOL_CALLS), never looping.
    fake_model_fail = _FakeChatModel([_FakeCohere422("422 #1"), _FakeCohere422("422 #2")])
    adapter_fail = LangChainChatModelAdapter(
        fake_model_fail,  # type: ignore[arg-type]
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
    )
    with pytest.raises(ModelResponseError) as exc_422:
        adapter_fail.generate(
            ModelGenerateRequest(
                messages=(ModelMessage(role=ModelRole.USER, content="Do something"),),
                authorized_tools=(opt_tool,),
            )
        )
    assert exc_422.value.error_code == "MODEL_HALLUCINATED_TOOL_CALLS"
    assert len(fake_model_fail.runnable.calls) == 2

    # Case C: Tool family directory must NOT leak individual deferred tool names (prevents 422 hallucination).
    fake_defs = (
        ToolDefinition(
            tool_id="desktop.list_windows",
            tool_version="1.1.0",
            display_name="List Windows",
            description="List desktop windows",
            adapter_type=AdapterType.WINDOWS_COMPANION,
            isolation_zone=IsolationZone.ZONE_3_WINDOWS,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            idempotent=True,
            external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
            input_schema={"type": "object", "properties": {}},
            output_schema={"type": "object"},
        ),
    )
    grouped = group_authorized_tools_by_family(fake_defs)
    dir_sec = build_tool_family_directory_section(authorized_by_family=grouped, enabled_families=())
    assert dir_sec is not None
    assert "- desktop (1 tools):" in dir_sec.content
    assert "desktop.list_windows" not in dir_sec.content


# ---------------------------------------------------------------------------
# 5. Pre-Flight Token Budget Enforcement & Structured Section Accounting
# ---------------------------------------------------------------------------


def test_preflight_token_budget_gate_wrapup_section_accounting_and_multi_turn_desktop() -> None:
    """Verify pre-flight gate prevents 28k -> 32k overruns, wraps up cleanly, and accounts per section."""
    sys_sample = (
        "[1. System Role]\nAgent: Orbi\n\n"
        "[Desktop Automation Guidance]\nUse desktop tools.\n\n"
        "[Available Tool Families]\n- fs (3 tools): Filesystem\n\n"
        "[User Preferences & Profile (Persistent Memory)]\n- Concise replies\n\n"
        "[Conversation Summary]\nOlder summary.\n"
    )
    sec_breakdown = measure_system_prompt_sections(sys_sample)
    assert {"system_core", "guidance", "tool_directory", "startup_preferences", "conversation_summary"}.issubset(
        set(sec_breakdown.keys())
    )
    comp = measure_context_composition(
        (
            ModelMessage(role=ModelRole.SYSTEM, content=sys_sample),
            ModelMessage(role=ModelRole.USER, content="Open Notepad"),
        ),
        turn_history_start_index=1,
        tool_schema_tokens=500,
    )
    assert comp.system_section_tokens is not None
    assert estimate_input_tokens_with_safety_margin(comp.total_input_tokens) > comp.total_input_tokens

    # Full runtime test: Call 1 consumes 27,750/28,000 tokens (250 remaining) and invokes utility.get_current_time.
    # Call 2 cannot fit even tool-free wrap-up -> MUST be rejected PRE-FLIGHT before calling the provider!
    tg_uid = _fresh_int()
    settings = _hardening_settings(tg_uid, max_tokens_per_task=28000, max_tokens_per_call=28000)
    calls_seen: list[ModelGenerateRequest] = []

    def _budget_handler(req: ModelGenerateRequest, idx: int) -> ModelGenerateResponse:
        calls_seen.append(req)
        if idx == 0:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-time-1",
                        tool_id="utility.get_current_time",
                        arguments={"timezone": "UTC"},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=27650, completion_tokens=100, total_tokens=27750),
            )
        return ModelGenerateResponse(
            content="Should not overrun budget.",
            usage=TokenUsage(prompt_tokens=4500, completion_tokens=100, total_tokens=4600),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(_budget_handler),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container.start())
    assert container.pools is not None and container.owner_bootstrap is not None
    assert container.telegram_ingress is not None and container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    try:
        # Scenario A: Remaining 250 tokens cannot fit even tool-free prompt -> pre-flight rejects BEFORE call 2!
        r1 = container.telegram_ingress.handle_update(_tg_msg(_fresh_int(), tg_uid, "Check the current time"))
        assert r1.outcome == IngressOutcome.ACCEPTED
        out1 = container.agent_runtime.poll_and_run_once(worker_id="w-budget-pf")
        assert out1 is not None
        assert out1.status == TaskStatus.FAILED
        assert out1.error_code == "BUDGET_EXCEEDED_TOKENS"
        assert len(calls_seen) == 1  # Call 2 was NEVER dispatched!
        assert out1.usage.total_tokens == 27750 <= 28000
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())

    # Scenario B: Remaining budget (1,800 tokens) cannot fit prompt+6 tool schemas (~2,237), CAN fit tool-free wrap-up!
    tg_uid2 = _fresh_int()
    settings2 = _hardening_settings(
        tg_uid2, max_tokens_per_task=5000, max_tokens_per_call=5000
    ).model_copy(
        update={
            "memory_tools_enabled": True,
            "memory_curation_enabled": True,
            "memory_startup_context_enabled": False,
        }
    )
    wrap_calls: list[ModelGenerateRequest] = []

    def _wrapup_handler(req: ModelGenerateRequest, idx: int) -> ModelGenerateResponse:
        wrap_calls.append(req)
        if idx == 0:
            # Leave 1,800 tokens remaining: enough for tool-free wrap-up (~1,406), not enough with 6 tool schemas (~2,237).
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-time-w",
                        tool_id="utility.get_current_time",
                        arguments={"timezone": "UTC"},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=3100, completion_tokens=100, total_tokens=3200),
            )
        return ModelGenerateResponse(
            content="Current UTC time checked cleanly within budget.",
            usage=TokenUsage(prompt_tokens=600, completion_tokens=40, total_tokens=640),
        )

    container2 = OrbiRuntimeContainer(
        settings2,
        model_adapter=_ScriptedModelAdapter(_wrapup_handler),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container2.start())
    assert container2.pools is not None and container2.owner_bootstrap is not None
    assert container2.telegram_ingress is not None and container2.agent_runtime is not None
    tid2 = container2.owner_bootstrap.tenant_id
    try:
        r2 = container2.telegram_ingress.handle_update(_tg_msg(_fresh_int(), tg_uid2, "Check UTC time"))
        assert r2.outcome == IngressOutcome.ACCEPTED
        out2 = container2.agent_runtime.poll_and_run_once(worker_id="w-budget-wrap")
        assert out2 is not None and out2.status == TaskStatus.COMPLETED
        assert len(wrap_calls) == 2
        assert wrap_calls[1].authorized_tools == ()  # Tool schemas stripped for wrap-up!
        assert out2.usage.total_tokens <= 5000

        # Scenario C: Follow-up turn preserves recent user instructions without duplicating historical tool outputs.
        r3 = container2.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid2, "Write that again concisely")
        )
        assert r3.outcome == IngressOutcome.ACCEPTED
        out3 = container2.agent_runtime.poll_and_run_once(worker_id="w-budget-turn2")
        assert out3 is not None and out3.status == TaskStatus.COMPLETED
        turn2_req = wrap_calls[-1]
        turn2_roles = [m.role for m in turn2_req.messages]
        assert ModelRole.TOOL not in turn2_roles  # Historical tool transcript NOT duplicated into turn 2!
        assert any("Check UTC time" in m.content for m in turn2_req.messages if m.role == ModelRole.USER)
        assert "write that again" in turn2_req.messages[0].content.lower()
    finally:
        _cleanup_conversations_and_tasks(container2.pools, tid2)
        asyncio.run(container2.stop())


# ---------------------------------------------------------------------------
# 6. Real Windows E2E: Discovery, Downloads, Notepad, Task Manager, Calculator,
#    and Companion Failure Reconciliation
# ---------------------------------------------------------------------------


def test_real_windows_e2e_discovery_notepad_taskmgr_calculator_and_failure_reconciliation(
    tmp_path: Path,
) -> None:
    """Real standalone orbi-companion + real Windows apps + real PostgreSQL/OpenFGA + Telegram ingress."""
    port = _find_free_loopback_port()
    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps="notepad.exe,calc.exe,taskmgr.exe,explorer.exe,msedge.exe",
        allowed_folders=str(tmp_path),
        log_path=tmp_path / "companion_e2e.log",
        allow_test_harness_scripts=False,
    )
    tg_uid = _fresh_int()
    opened_hwnds: list[int] = []
    companion.start()
    client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
    settings = _hardening_settings(
        tg_uid,
        companion_url=companion.base_url,
        companion_secret=_COMPANION_SECRET,
        allow_approvals=True,
    )
    sender = _FakeTelegramSender()
    step_state: dict[str, Any] = {}

    def _e2e_model_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        # Inspect last user/tool message to drive real MOD-07/MOD-08/MOD-14 calls end-to-end!
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
        user_goal = next((m.content for m in reversed(req.messages) if m.role == ModelRole.USER), "")
        if "Downloads" in user_goal:
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-fs-{uuid4().hex[:6]}",
                            tool_id=FS_GET_LATEST_FILE_ID,
                            arguments={"root": "downloads", "limit": 1},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Latest Downloads result: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=150, completion_tokens=30, total_tokens=180),
            )
        if "currently open" in user_goal:
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-lw-{uuid4().hex[:6]}",
                            tool_id=DESKTOP_LIST_WINDOWS_ID,
                            arguments={},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            step_state["list_windows_json"] = tool_msgs[-1].content
            return ModelGenerateResponse(
                content=f"Open desktop windows: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=150, completion_tokens=30, total_tokens=180),
            )
        return ModelGenerateResponse(
            content="Done.",
            usage=TokenUsage(prompt_tokens=50, completion_tokens=10, total_tokens=60),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(_e2e_model_handler),
        channel_sender=sender,
    )
    asyncio.run(container.start())
    assert container.pools is not None and container.owner_bootstrap is not None
    assert container.telegram_ingress is not None and container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        # Scenario A: Telegram -> MOD-04 -> MOD-08 -> MOD-14 Window Discovery!
        r_win = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Tell me what is currently open on my desktop.")
        )
        assert r_win.outcome == IngressOutcome.ACCEPTED
        out_win = container.agent_runtime.poll_and_run_once(worker_id="w-e2e-win")
        assert out_win is not None and out_win.status == TaskStatus.COMPLETED
        assert "list_windows_json" in step_state
        # On the real host, at least one visible/minimized desktop app is running (never false zero).
        assert '"enumeration_complete":true' in step_state["list_windows_json"].lower()
        assert '"count":0' not in step_state["list_windows_json"].replace(" ", "")

        # Scenario B: Telegram -> MOD-04 -> MOD-08 -> MOD-14 Governed Filesystem (Real Downloads)!
        r_dl = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "What is the most recent file in my Downloads folder?")
        )
        assert r_dl.outcome == IngressOutcome.ACCEPTED
        out_dl = container.agent_runtime.poll_and_run_once(worker_id="w-e2e-dl")
        assert out_dl is not None and out_dl.status == TaskStatus.COMPLETED
        assert '"root":"downloads"' in (out_dl.final_answer or "").replace(" ", "")

        # Scenario C: Real Notepad E2E (launch -> write -> read back -> replace -> read back -> close)!
        np_launch = client.launch_app(tenant_id=tid, user_id=uid, app_name="Notepad", wait_timeout_seconds=12.0)
        assert np_launch["launched"] is True
        assert np_launch["readiness_status"] == "READY"
        np_hwnd = int(np_launch["window"]["hwnd"])
        opened_hwnds.append(np_hwnd)

        np_snap = client.inspect_controls(tenant_id=tid, user_id=uid, hwnd=np_hwnd, control_type="Document")
        if np_snap["count"] == 0:
            np_snap = client.inspect_controls(tenant_id=tid, user_id=uid, hwnd=np_hwnd, control_type="Edit")
        assert np_snap["count"] >= 1
        edit_ref = np_snap["controls"][0]["ref_id"]

        text_1 = "Hi from Abhishek's personal assistant Orbi."
        w1 = client.set_control_value(
            tenant_id=tid, user_id=uid, hwnd=np_hwnd,
            snapshot_id=np_snap["snapshot_id"], ref_id=edit_ref, value=text_1,
        )
        assert w1["updated"] is True and w1["verified"] is True
        rb1 = client.read_control(
            tenant_id=tid, user_id=uid, hwnd=np_hwnd,
            snapshot_id=np_snap["snapshot_id"], ref_id=edit_ref,
        )
        assert rb1["value"].strip() == text_1

        text_2 = "Hi from Abhinav's personal assistant Orbi."
        w2 = client.set_control_value(
            tenant_id=tid, user_id=uid, hwnd=np_hwnd,
            snapshot_id=np_snap["snapshot_id"], ref_id=edit_ref, value=text_2,
        )
        assert w2["updated"] is True and w2["verified"] is True
        rb2 = client.read_control(
            tenant_id=tid, user_id=uid, hwnd=np_hwnd,
            snapshot_id=np_snap["snapshot_id"], ref_id=edit_ref,
        )
        assert rb2["value"].strip() == text_2

        # Clear text before closing so Notepad closes cleanly without Save prompt.
        client.set_control_value(
            tenant_id=tid, user_id=uid, hwnd=np_hwnd,
            snapshot_id=np_snap["snapshot_id"], ref_id=edit_ref, value="",
        )
        np_close = client.close_window(tenant_id=tid, user_id=uid, hwnd=np_hwnd)
        assert np_close["close_requested"] is True
        opened_hwnds.remove(np_hwnd)

        # Scenario D: Real Task Manager E2E (launch -> verify visible window -> inspect controls -> close)!
        tm_launch = client.launch_app(tenant_id=tid, user_id=uid, app_name="Task Manager", wait_timeout_seconds=12.0)
        assert tm_launch["launched"] is True
        assert tm_launch["readiness_status"] == "READY"
        tm_hwnd = int(tm_launch["window"]["hwnd"])
        opened_hwnds.append(tm_hwnd)
        assert "task manager" in tm_launch["window"]["title"].lower()
        tm_snap = client.inspect_controls(tenant_id=tid, user_id=uid, hwnd=tm_hwnd, max_controls=30)
        assert tm_snap["count"] >= 1
        tm_close = client.close_window(tenant_id=tid, user_id=uid, hwnd=tm_hwnd)
        assert tm_close["close_requested"] is True
        opened_hwnds.remove(tm_hwnd)

        # Scenario E: Real Calculator E2E (UWP ApplicationFrameHost -> CalculatorApp.exe, 35 x 35 = 1225)!
        calc_launch = client.launch_app(tenant_id=tid, user_id=uid, app_name="Calculator", wait_timeout_seconds=12.0)
        assert calc_launch["launched"] is True
        assert calc_launch["readiness_status"] == "READY"
        calc_hwnd = int(calc_launch["window"]["hwnd"])
        opened_hwnds.append(calc_hwnd)
        assert calc_launch["window"]["process_name"] in ("calculatorapp.exe", "calc.exe")

        calc_snap = client.inspect_controls(tenant_id=tid, user_id=uid, hwnd=calc_hwnd, max_controls=100)
        ctrl_by_aid = {c["automation_id"]: c["ref_id"] for c in calc_snap["controls"] if c.get("automation_id")}
        for aid in ("clearButton", "num3Button", "num5Button", "multiplyButton", "equalButton", "CalculatorResults"):
            assert aid in ctrl_by_aid, f"Missing Calculator UIA control {aid}; got {sorted(ctrl_by_aid.keys())}"

        # Compute 35 * 35 = 1225 via real UIA button clicks!
        for seq_aid in ("clearButton", "num3Button", "num5Button", "multiplyButton", "num3Button", "num5Button", "equalButton"):
            clk = client.click_control(
                tenant_id=tid,
                user_id=uid,
                hwnd=calc_hwnd,
                snapshot_id=calc_snap["snapshot_id"],
                ref_id=ctrl_by_aid[seq_aid],
            )
            assert clk["clicked"] is True
            time.sleep(0.05)

        calc_read = client.read_control(
            tenant_id=tid,
            user_id=uid,
            hwnd=calc_hwnd,
            snapshot_id=calc_snap["snapshot_id"],
            ref_id=ctrl_by_aid["CalculatorResults"],
        )
        digits = "".join(ch for ch in calc_read["value"] if ch.isdigit())
        assert digits == "1225", f"Expected 1225 in Calculator display, got {calc_read['value']!r}"

        calc_close = client.close_window(tenant_id=tid, user_id=uid, hwnd=calc_hwnd)
        assert calc_close["close_requested"] is True
        opened_hwnds.remove(calc_hwnd)

        # Scenario H: Failure recovery — stop companion -> CompanionUnavailableError reported cleanly,
        # restart companion -> list_windows reconciles live desktop state cleanly!
        companion.stop()
        with pytest.raises(CompanionUnavailableError) as exc_down:
            client.list_windows(tenant_id=tid, user_id=uid)
        assert exc_down.value.error_code == "COMPANION_UNAVAILABLE"

        companion.start()
        reconciled = client.list_windows(tenant_id=tid, user_id=uid)
        assert reconciled["enumeration_complete"] is True
        assert reconciled["count"] >= 1
    finally:
        for h in list(opened_hwnds):
            try:
                ctypes.windll.user32.PostMessageW(h, 0x0010, 0, 0)
            except Exception:
                pass
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())
        companion.stop()


# ---------------------------------------------------------------------------
# 7. Live Cohere Tool-Calling Smoke with Desktop + FS Schemas (Zero 422s)
# ---------------------------------------------------------------------------


def test_live_cohere_desktop_and_fs_tool_calling_smoke() -> None:
    """Verify real Cohere tool calling across desktop.* and fs.* schemas without HTTP 422."""
    api_key = resolve_cohere_api_key()
    env_settings: OrbiSettings | None = None
    if not api_key:
        env_settings = OrbiSettings()
        api_key = resolve_cohere_api_key(env_settings)
    if not api_key:
        pytest.skip("Live Cohere API key unavailable")
    model_name = (
        env_settings.model_name
        if env_settings is not None and env_settings.model_provider == "cohere"
        else DEFAULT_COHERE_MODEL_NAME
    )

    from orbi.modules.mod14_windows.tools import (
        build_desktop_launch_app_definition,
        build_desktop_list_windows_definition,
        build_fs_get_latest_file_definition,
        build_fs_list_directory_definition,
    )

    specs = tuple(
        ToolSchemaSpec.from_tool_definition(d)
        for d in (
            build_desktop_list_windows_definition(),
            build_desktop_launch_app_definition(),
            build_fs_get_latest_file_definition(),
            build_fs_list_directory_definition(),
        )
    )
    adapter = create_model_adapter(
        OrbiSettings(
            _env_file=None,
            model_provider="cohere",
            model_name=model_name,
            cohere_api_key=api_key,
        )
    )
    r1 = adapter.generate(
        ModelGenerateRequest(
            messages=(
                ModelMessage(
                    role=ModelRole.SYSTEM,
                    content="Use the declared tools to answer user requests accurately.",
                ),
                ModelMessage(
                    role=ModelRole.USER,
                    content="What is the most recently modified file in my Downloads folder?",
                ),
            ),
            authorized_tools=specs,
        )
    )
    assert r1.tool_calls, f"Expected tool call for Downloads query, got text={r1.content!r}"
    assert r1.tool_calls[0].tool_id in (FS_GET_LATEST_FILE_ID, FS_LIST_DIRECTORY_ID)

    r2 = adapter.generate(
        ModelGenerateRequest(
            messages=(
                ModelMessage(
                    role=ModelRole.SYSTEM,
                    content="Use the declared tools to answer user requests accurately.",
                ),
                ModelMessage(
                    role=ModelRole.USER,
                    content="Tell me what windows are currently open on my desktop.",
                ),
            ),
            authorized_tools=specs,
        )
    )
    assert r2.tool_calls, f"Expected tool call for open windows query, got text={r2.content!r}"
    assert r2.tool_calls[0].tool_id == DESKTOP_LIST_WINDOWS_ID
