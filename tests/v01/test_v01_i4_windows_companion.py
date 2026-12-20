"""v0.1-I4 real Windows Companion (MOD-14 Native + UIA) + real PostgreSQL/OpenFGA tests."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    DESKTOP_CLICK_CONTROL_ID,
    DESKTOP_CLOSE_WINDOW_ID,
    DESKTOP_INSPECT_CONTROLS_ID,
    DESKTOP_KILL_SWITCH_ID,
    DESKTOP_LIST_WINDOWS_ID,
    DESKTOP_READ_CONTROL_ID,
    DESKTOP_SELECT_ITEM_ID,
    DESKTOP_SET_CONTROL_VALUE_ID,
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    CompanionUnavailableError,
    WindowsCompanionClient,
    sign_companion_request,
    validate_loopback_base_url,
    validate_loopback_bind_host,
)

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows-only MOD-14 tests")

_STRONG_HMAC = "orbi-i4-approval-hmac-secret-at-least-32-bytes!!"
_COMPANION_SECRET = "orbi-i4-companion-shared-secret-at-least-32-bytes!!"


def _real_python_exe() -> Path:
    """Return the non-shim base CPython executable so PID and image path match Win32 directly."""
    base = getattr(sys, "_base_executable", None) or sys.executable
    return Path(base).resolve()


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# Real native Win32 GUI test harness (uses CreateWindowExW for 100% genuine Windows UIA controls).
_WIN32_TEST_APP_SOURCE = textwrap.dedent(
    """\
    import ctypes
    import ctypes.wintypes as wintypes
    import json
    import sys
    from pathlib import Path

    user32 = ctypes.windll.user32
    kernel32 = ctypes.windll.kernel32
    gdi32 = ctypes.windll.gdi32

    kernel32.GetModuleHandleW.argtypes = [wintypes.LPCWSTR]
    kernel32.GetModuleHandleW.restype = wintypes.HMODULE
    gdi32.GetStockObject.argtypes = [ctypes.c_int]
    gdi32.GetStockObject.restype = wintypes.HGDIOBJ
    user32.CreateWindowExW.argtypes = [
        wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
        ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
        wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID,
    ]
    user32.CreateWindowExW.restype = wintypes.HWND
    user32.SendMessageW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
    user32.SendMessageW.restype = ctypes.c_longlong if ctypes.sizeof(ctypes.c_void_p) == 8 else ctypes.c_long
    user32.GetWindowTextLengthW.argtypes = [wintypes.HWND]
    user32.GetWindowTextW.argtypes = [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int]
    user32.SetWindowTextW.argtypes = [wintypes.HWND, wintypes.LPCWSTR]
    user32.DestroyWindow.argtypes = [wintypes.HWND]
    user32.ShowWindow.argtypes = [wintypes.HWND, ctypes.c_int]
    user32.UpdateWindow.argtypes = [wintypes.HWND]

    WS_OVERLAPPEDWINDOW = 0x00CF0000
    WS_VISIBLE = 0x10000000
    WS_CHILD = 0x40000000
    WS_BORDER = 0x00800000
    WS_TABSTOP = 0x00010000
    ES_AUTOHSCROLL = 0x0080
    ES_PASSWORD = 0x0020
    BS_PUSHBUTTON = 0x00000000
    LBS_NOTIFY = 0x0001
    LBS_HASSTRINGS = 0x0040
    LB_ADDSTRING = 0x0180
    LB_GETCURSEL = 0x0188
    LB_GETTEXT = 0x0189
    WM_COMMAND = 0x0111
    WM_DESTROY = 0x0002
    WM_CLOSE = 0x0010
    BN_CLICKED = 0
    LBN_SELCHANGE = 1

    ID_EDIT = 101
    ID_BTN_APPLY = 102
    ID_BTN_DUP1 = 103
    ID_BTN_DUP2 = 104
    ID_LIST = 105
    ID_STATUS = 106
    ID_PASS = 107
    ID_BTN_DISAPPEAR = 108

    state_file = Path(sys.argv[1])
    title = sys.argv[2] if len(sys.argv) > 2 else "Orbi Win32 UIA Test App"

    state = {
        "apply_clicks": 0,
        "dup_clicks": 0,
        "last_edit": "",
        "selected_item": "",
        "disappear_removed": False,
    }
    handles = {}

    def save_state():
        state_file.write_text(json.dumps(state), encoding="utf-8")

    def get_text(hwnd):
        n = user32.GetWindowTextLengthW(hwnd)
        buf = ctypes.create_unicode_buffer(max(1, n + 1))
        if n > 0:
            user32.GetWindowTextW(hwnd, buf, n + 1)
        return buf.value

    def set_status(msg):
        if "status" in handles:
            user32.SetWindowTextW(handles["status"], msg)

    WNDPROC = ctypes.WINFUNCTYPE(
        ctypes.c_longlong if ctypes.sizeof(ctypes.c_void_p) == 8 else ctypes.c_long,
        wintypes.HWND,
        wintypes.UINT,
        wintypes.WPARAM,
        wintypes.LPARAM,
    )

    class WNDCLASSW(ctypes.Structure):
        _fields_ = [
            ("style", wintypes.UINT),
            ("lpfnWndProc", WNDPROC),
            ("cbClsExtra", ctypes.c_int),
            ("cbWndExtra", ctypes.c_int),
            ("hInstance", wintypes.HINSTANCE),
            ("hIcon", wintypes.HICON),
            ("hCursor", wintypes.HANDLE),
            ("hbrBackground", wintypes.HBRUSH),
            ("lpszMenuName", wintypes.LPCWSTR),
            ("lpszClassName", wintypes.LPCWSTR),
        ]

    user32.DefWindowProcW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
    user32.DefWindowProcW.restype = (
        ctypes.c_longlong if ctypes.sizeof(ctypes.c_void_p) == 8 else ctypes.c_long
    )

    def wnd_proc(hwnd, msg, wparam, lparam):
        if msg == WM_COMMAND:
            ctrl_id = wparam & 0xFFFF
            notify = (wparam >> 16) & 0xFFFF
            if ctrl_id == ID_BTN_APPLY and notify == BN_CLICKED:
                state["apply_clicks"] += 1
                state["last_edit"] = get_text(handles["edit"])
                idx = user32.SendMessageW(handles["list"], LB_GETCURSEL, 0, 0)
                if idx >= 0:
                    buf = ctypes.create_unicode_buffer(256)
                    user32.SendMessageW(handles["list"], LB_GETTEXT, idx, ctypes.addressof(buf))
                    state["selected_item"] = buf.value
                set_status(f"Applied:{state['last_edit']}:{state['apply_clicks']}")
                save_state()
                return 0
            if ctrl_id in (ID_BTN_DUP1, ID_BTN_DUP2) and notify == BN_CLICKED:
                state["dup_clicks"] += 1
                save_state()
                return 0
            if ctrl_id == ID_BTN_DISAPPEAR and notify == BN_CLICKED:
                state["disappear_removed"] = True
                user32.DestroyWindow(handles["disappear"])
                handles.pop("disappear", None)
                set_status("RemovedTempButton")
                save_state()
                return 0
            if ctrl_id == ID_LIST and notify == LBN_SELCHANGE:
                idx = user32.SendMessageW(handles["list"], LB_GETCURSEL, 0, 0)
                if idx >= 0:
                    buf = ctypes.create_unicode_buffer(256)
                    user32.SendMessageW(handles["list"], LB_GETTEXT, idx, ctypes.addressof(buf))
                    state["selected_item"] = buf.value
                    set_status(f"Selected:{buf.value}")
                    save_state()
                return 0
        elif msg == WM_CLOSE:
            user32.DestroyWindow(hwnd)
            return 0
        elif msg == WM_DESTROY:
            user32.PostQuitMessage(0)
            return 0
        return user32.DefWindowProcW(hwnd, msg, wparam, lparam)

    hinst = kernel32.GetModuleHandleW(None)
    cls_name = f"OrbiTestWin32Class_{kernel32.GetCurrentProcessId()}"
    proc_cb = WNDPROC(wnd_proc)
    wc = WNDCLASSW()
    wc.lpfnWndProc = proc_cb
    wc.hInstance = hinst
    wc.hbrBackground = gdi32.GetStockObject(0)
    wc.lpszClassName = cls_name
    user32.RegisterClassW(ctypes.byref(wc))

    hwnd = user32.CreateWindowExW(
        0, cls_name, title, WS_OVERLAPPEDWINDOW | WS_VISIBLE,
        120, 120, 520, 420, None, None, hinst, None
    )

    handles["edit"] = user32.CreateWindowExW(
        0, "EDIT", "initial-value",
        WS_CHILD | WS_VISIBLE | WS_BORDER | WS_TABSTOP | ES_AUTOHSCROLL,
        20, 20, 320, 28, hwnd, ID_EDIT, hinst, None
    )
    handles["apply"] = user32.CreateWindowExW(
        0, "BUTTON", "Apply Changes",
        WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_PUSHBUTTON,
        355, 20, 125, 28, hwnd, ID_BTN_APPLY, hinst, None
    )
    handles["dup1"] = user32.CreateWindowExW(
        0, "BUTTON", "Duplicate Button",
        WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_PUSHBUTTON,
        20, 65, 160, 28, hwnd, ID_BTN_DUP1, hinst, None
    )
    handles["dup2"] = user32.CreateWindowExW(
        0, "BUTTON", "Duplicate Button",
        WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_PUSHBUTTON,
        200, 65, 160, 28, hwnd, ID_BTN_DUP2, hinst, None
    )
    handles["list"] = user32.CreateWindowExW(
        0, "LISTBOX", "",
        WS_CHILD | WS_VISIBLE | WS_BORDER | WS_TABSTOP | LBS_NOTIFY | LBS_HASSTRINGS,
        20, 110, 220, 120, hwnd, ID_LIST, hinst, None
    )
    for item in ("Alpha Option", "Beta Option", "Gamma Option"):
        item_buf = ctypes.create_unicode_buffer(item)
        user32.SendMessageW(handles["list"], LB_ADDSTRING, 0, ctypes.addressof(item_buf))

    handles["status"] = user32.CreateWindowExW(
        0, "STATIC", "Status:Ready",
        WS_CHILD | WS_VISIBLE,
        260, 110, 220, 30, hwnd, ID_STATUS, hinst, None
    )
    handles["password"] = user32.CreateWindowExW(
        0, "EDIT", "super-secret-password",
        WS_CHILD | WS_VISIBLE | WS_BORDER | ES_PASSWORD,
        260, 155, 220, 28, hwnd, ID_PASS, hinst, None
    )
    handles["disappear"] = user32.CreateWindowExW(
        0, "BUTTON", "Vanish Me",
        WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_PUSHBUTTON,
        260, 200, 140, 28, hwnd, ID_BTN_DISAPPEAR, hinst, None
    )

    save_state()
    user32.ShowWindow(hwnd, 5)
    user32.UpdateWindow(hwnd)

    msg = wintypes.MSG()
    while user32.GetMessageW(ctypes.byref(msg), None, 0, 0) > 0:
        user32.TranslateMessage(ctypes.byref(msg))
        user32.DispatchMessageW(ctypes.byref(msg))
    """
)


class _StandaloneCompanionProcess:
    """Manages a real standalone ``orbi-companion`` subprocess for integration tests."""

    def __init__(
        self,
        *,
        port: int,
        secret: str,
        allowed_apps: str,
        allowed_folders: str,
        log_path: Path,
        allow_test_harness_scripts: bool = True,
    ) -> None:
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.secret = secret
        self._allowed_apps = allowed_apps
        self._allowed_folders = allowed_folders
        self._log_path = log_path
        self._log_file: Any = None
        self._allow_test_harness_scripts = allow_test_harness_scripts
        self.proc: subprocess.Popen[str] | None = None

    def start(self) -> None:
        companion_exe = Path(sys.executable).parent / "orbi-companion.exe"
        cmd = (
            [str(companion_exe)]
            if companion_exe.exists()
            else [sys.executable, "-m", "orbi.modules.mod14_windows.server"]
        )
        cmd.extend(
            [
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--allowed-apps",
                self._allowed_apps,
                "--allowed-folders",
                self._allowed_folders,
            ]
        )
        if self._allow_test_harness_scripts:
            cmd.append("--allow-test-harness-scripts")
        env = dict(os.environ)
        env["ORBI_WINDOWS_COMPANION_SECRET"] = self.secret
        self._log_file = self._log_path.open("a", encoding="utf-8")
        self.proc = subprocess.Popen(
            cmd,
            env=env,
            stdout=self._log_file,
            stderr=self._log_file,
            text=True,
        )
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self._log_file.flush()
                logs = self._log_path.read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(
                    f"orbi-companion exited prematurely ({self.proc.returncode}): {logs}"
                )
            try:
                resp = httpx.get(f"{self.base_url}/healthz", timeout=1.0)
                if resp.status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.15)
        self.stop()
        raise RuntimeError("Timed out waiting for standalone orbi-companion to start")

    def stop(self) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=3.0)
            self.proc = None
        if self._log_file is not None:
            try:
                self._log_file.close()
            except Exception:
                pass
            self._log_file = None

    def __enter__(self) -> _StandaloneCompanionProcess:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()


def _make_i4_settings(
    *,
    slug_suffix: str,
    companion_url: str,
    companion_secret: str,
    allow_sensitive_tool_approvals: bool = True,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        openfga_store_name=f"v01-i4-store-{slug_suffix}",
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"orbi-v01-i4-{slug_suffix}",
        default_agent_id=f"orbi_i4_agent_{slug_suffix}",
        owner_tenant_slug=f"v01-i4-owner-{slug_suffix}",
        owner_user_handle=f"v01_i4_owner_{slug_suffix}",
        owner_display_name="I4 Owner",
        telegram_enabled=False,
        enable_background_workers=True,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.25,
        allow_sensitive_tool_approvals=allow_sensitive_tool_approvals,
        approval_hmac_secret=SecretStr(_STRONG_HMAC),
        windows_companion_enabled=True,
        windows_companion_url=companion_url,
        windows_companion_secret=SecretStr(companion_secret),
        log_to_file=False,
        log_to_console=False,
    )


def test_companion_security_loopback_policy_and_auth_enforcement(tmp_path: Path) -> None:
    """Verify loopback-only binding, CLI refusal of 0.0.0.0, app/folder allowlists, and sensitive denylist."""
    # 1. Non-loopback binding prevented programmatically and via CLI.
    for bad_host in ("0.0.0.0", "::", "192.168.1.50", "example.com"):
        with pytest.raises(CompanionSecurityError) as exc_host:
            validate_loopback_bind_host(bad_host)
        assert exc_host.value.error_code == "COMPANION_NON_LOOPBACK_FORBIDDEN"

    with pytest.raises(CompanionSecurityError):
        validate_loopback_base_url("http://192.168.1.50:8765")
    assert validate_loopback_bind_host("127.0.0.1") == "127.0.0.1"

    cli_res = subprocess.run(
        [
            sys.executable,
            "-m",
            "orbi.modules.mod14_windows.server",
            "--host",
            "0.0.0.0",
            "--port",
            str(_find_free_loopback_port()),
            "--secret",
            _COMPANION_SECRET,
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert cli_res.returncode == 2
    assert "COMPANION_NON_LOOPBACK_FORBIDDEN" in cli_res.stderr

    # 2. Hard-denied shells/password managers can never be allowlisted.
    for denied_app in ("cmd.exe", "powershell.exe", "pwsh.exe", "1password.exe"):
        with pytest.raises(CompanionSecurityError) as exc_app:
            CompanionPolicy(allowed_apps=denied_app)
        assert exc_app.value.error_code == "DESKTOP_APP_HARD_DENIED"

    # 3. Folder allowlist prevents path traversal & out-of-folder files.
    allowed_dir = tmp_path / "allowed"
    allowed_dir.mkdir()
    outside_file = tmp_path / "outside.txt"
    outside_file.write_text("nope", encoding="utf-8")
    inside_file = allowed_dir / "note.txt"
    inside_file.write_text("ok", encoding="utf-8")

    policy = CompanionPolicy(
        allowed_apps="notepad.exe",
        allowed_folders=[allowed_dir],
    )
    exe_key, argv, resolved = policy.resolve_launch_command(
        app_name="notepad.exe",
        file_path=str(inside_file),
    )
    assert exe_key == "notepad.exe"
    assert resolved == inside_file.resolve()
    assert str(inside_file.resolve()) in argv

    with pytest.raises(CompanionSecurityError) as exc_out:
        policy.resolve_launch_command(app_name="notepad.exe", file_path=str(outside_file))
    assert exc_out.value.error_code == "DESKTOP_FOLDER_NOT_ALLOWED"

    with pytest.raises(CompanionSecurityError) as exc_trav:
        policy.resolve_launch_command(
            app_name="notepad.exe",
            file_path=str(allowed_dir / ".." / "outside.txt"),
        )
    assert exc_trav.value.error_code == "DESKTOP_FOLDER_NOT_ALLOWED"

    # 4. Sensitive-window denylist blocks credential/vault/login titles even for allowlisted apps.
    with pytest.raises(CompanionSecurityError) as exc_sens:
        policy.assert_window_authorized(
            process_name="notepad.exe",
            title="1Password Vault - Password Sign In",
        )
    assert exc_sens.value.error_code == "DESKTOP_SENSITIVE_WINDOW_DENIED"


def test_real_standalone_companion_native_uia_security_killswitch_and_crash_reconnect(
    tmp_path: Path,
) -> None:
    """Real Windows standalone companion subprocess + real Win32 GUI app: auth, Native, UIA, stale/ambiguous, denylist, kill-switch, crash/reconnect."""
    tenant_a = uuid4()
    user_a = uuid4()
    user_b = uuid4()

    allowed_dir = tmp_path / "workspace"
    allowed_dir.mkdir()
    app_script = allowed_dir / "win32_harness.py"
    app_script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "state.json"
    sens_state_file = allowed_dir / "sens_state.json"
    outside_file = tmp_path / "forbidden.txt"
    outside_file.write_text("outside", encoding="utf-8")

    python_exe = _real_python_exe()
    allowed_apps_cfg = f"{python_exe.name}={python_exe},notepad.exe=C:\\Windows\\System32\\notepad.exe"
    port = _find_free_loopback_port()

    sensitive_proc: subprocess.Popen[str] | None = None
    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=allowed_apps_cfg,
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "companion_unit.log",
        allow_test_harness_scripts=True,
    )
    try:
        companion.start()
        client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)

        # 1. Health & authenticated status succeed.
        assert client.healthz()["status"] == "ok"
        st = client.get_status(tenant_id=tenant_a, user_id=user_a)
        assert st["status"] == "ok"
        assert st["tiers_enabled"] == ["NATIVE", "UIA"]
        assert st["kill_switch"]["active"] is False

        # 2. Invalid credentials, missing headers, expired timestamp, replay, and oversized payload rejected.
        bad_resp = httpx.get(f"{companion.base_url}/v1/status", timeout=5.0)
        assert bad_resp.status_code == 401

        wrong_client = WindowsCompanionClient(
            base_url=companion.base_url,
            secret="wrong-companion-secret-at-least-32-bytes!!",
        )
        with pytest.raises(CompanionSecurityError) as exc_bad_sig:
            wrong_client.get_status(tenant_id=tenant_a, user_id=user_a)
        assert exc_bad_sig.value.error_code == "COMPANION_AUTH_INVALID"

        # Expired timestamp & nonce replay checks.
        old_headers = sign_companion_request(
            secret=_COMPANION_SECRET,
            method="GET",
            path="/v1/status",
            tenant_id=tenant_a,
            user_id=user_a,
            timestamp=int(time.time()) - 300,
        )
        assert httpx.get(f"{companion.base_url}/v1/status", headers=old_headers, timeout=5.0).status_code == 401

        replay_headers = sign_companion_request(
            secret=_COMPANION_SECRET,
            method="GET",
            path="/v1/status",
            tenant_id=tenant_a,
            user_id=user_a,
        )
        assert httpx.get(f"{companion.base_url}/v1/status", headers=replay_headers, timeout=5.0).status_code == 200
        replay_resp = httpx.get(f"{companion.base_url}/v1/status", headers=replay_headers, timeout=5.0)
        assert replay_resp.status_code == 401

        oversized_body = b"{" + (b"a" * 70_000) + b"}"
        over_headers = sign_companion_request(
            secret=_COMPANION_SECRET,
            method="POST",
            path="/v1/windows/list",
            tenant_id=tenant_a,
            user_id=user_a,
            body=oversized_body,
        )
        assert httpx.post(
            f"{companion.base_url}/v1/windows/list",
            content=oversized_body,
            headers=over_headers,
            timeout=5.0,
        ).status_code == 413

        # 3. Allowlist & folder allowlist enforced over live RPC.
        with pytest.raises(CompanionSecurityError) as exc_cmd:
            client.launch_app(tenant_id=tenant_a, user_id=user_a, app_name="powershell.exe")
        assert exc_cmd.value.error_code == "DESKTOP_APP_HARD_DENIED"

        with pytest.raises(CompanionSecurityError) as exc_folder:
            client.launch_app(
                tenant_id=tenant_a,
                user_id=user_a,
                app_name="notepad.exe",
                file_path=str(outside_file),
            )
        assert exc_folder.value.error_code == "DESKTOP_FOLDER_NOT_ALLOWED"

        # 4. Launch real controlled Win32 GUI app via companion (Tier 1 Native).
        launched = client.launch_app(
            tenant_id=tenant_a,
            user_id=user_a,
            app_name=python_exe.name,
            file_path=str(app_script),
            extra_args=[str(state_file)],
            wait_timeout_seconds=10.0,
        )
        assert launched["launched"] is True
        win = launched["window"]
        hwnd = int(win["hwnd"])
        assert "Orbi Win32 UIA Test App" in win["title"]

        # 5. Native enumeration, inspection, activation, and cross-user isolation.
        listed = client.list_windows(
            tenant_id=tenant_a,
            user_id=user_a,
            title_contains="Orbi Win32 UIA Test App",
        )
        assert any(w["hwnd"] == hwnd for w in listed["windows"])

        insp_win = client.inspect_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        assert insp_win["window"]["hwnd"] == hwnd

        act = client.activate_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        assert act["activated"] is True

        # User B cannot inspect or touch User A's launched window.
        with pytest.raises(CompanionSecurityError) as exc_forbid:
            client.inspect_window(tenant_id=tenant_a, user_id=user_b, hwnd=hwnd)
        assert exc_forbid.value.error_code == "DESKTOP_SESSION_FORBIDDEN"

        # 6. Sensitive-window denylist: launch a real window with a sensitive title -> hidden & blocked!
        sensitive_proc = subprocess.Popen(
            [str(python_exe), str(app_script), str(sens_state_file), "1Password Vault - Password Sign In"],
        )
        sens_hwnd: int | None = None
        deadline = time.monotonic() + 8.0
        from orbi.modules.mod14_windows.native_win32 import enumerate_visible_top_level_windows

        while time.monotonic() < deadline and sens_hwnd is None:
            for w in enumerate_visible_top_level_windows():
                if w.pid == sensitive_proc.pid and "1Password" in w.title:
                    sens_hwnd = w.hwnd
                    break
            time.sleep(0.1)
        assert sens_hwnd is not None

        listed_sens = client.list_windows(tenant_id=tenant_a, user_id=user_a, title_contains="1Password")
        assert listed_sens["count"] == 0
        with pytest.raises(CompanionSecurityError) as exc_sens_win:
            client.inspect_controls(tenant_id=tenant_a, user_id=user_a, hwnd=sens_hwnd)
        assert exc_sens_win.value.error_code == "DESKTOP_SENSITIVE_WINDOW_DENIED"
        sensitive_proc.terminate()
        sensitive_proc.wait(timeout=5)
        sensitive_proc = None

        # 7. Real UIA control inspection on our Win32 GUI app.
        snap = client.inspect_controls(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        snap_id = snap["snapshot_id"]
        controls = snap["controls"]
        assert snap["count"] >= 7

        edit_ctrl = next(c for c in controls if c["automation_id"] == "101")
        apply_ctrl = next(c for c in controls if c["name"] == "Apply Changes")
        list_ctrl = next(c for c in controls if c["automation_id"] == "105")
        status_ctrl = next(c for c in controls if c["automation_id"] == "106")
        pw_ctrl = next(c for c in controls if c["automation_id"] == "107")
        vanish_ctrl = next(c for c in controls if c["name"] == "Vanish Me")
        assert pw_ctrl["is_password"] is True

        # 8. Password control is strictly protected from read/write.
        with pytest.raises(CompanionSecurityError) as exc_pw:
            client.read_control(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=snap_id,
                ref_id=pw_ctrl["ref_id"],
            )
        assert exc_pw.value.error_code == "DESKTOP_SENSITIVE_CONTROL_DENIED"

        # 9. Focus, read, set_control_value, click_control, and select_item via real UIA!
        foc = client.focus_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=edit_ctrl["ref_id"],
        )
        assert foc["focused"] is True

        read1 = client.read_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=edit_ctrl["ref_id"],
        )
        assert read1["value"] == "initial-value"

        set_res = client.set_control_value(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=edit_ctrl["ref_id"],
            value="Hello from Orbi UIA",
        )
        assert set_res["updated"] is True

        clk_res = client.click_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=apply_ctrl["ref_id"],
        )
        assert clk_res["clicked"] is True
        time.sleep(0.1)

        status_read = client.read_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=status_ctrl["ref_id"],
        )
        assert status_read["value"] == "Applied:Hello from Orbi UIA:1"

        sel_res = client.select_item(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=list_ctrl["ref_id"],
            item_name="Beta Option",
        )
        assert sel_res["selected"] is True
        assert sel_res["selected_item"] == "Beta Option"
        # Trigger Apply once more so the Win32 app reads LB_GETCURSEL and writes it to state.json.
        client.click_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=apply_ctrl["ref_id"],
        )
        time.sleep(0.1)
        disk_state = json.loads(state_file.read_text(encoding="utf-8"))
        assert disk_state["apply_clicks"] == 2
        assert disk_state["last_edit"] == "Hello from Orbi UIA"
        assert disk_state["selected_item"] == "Beta Option"

        # 10. Ambiguous selector ("Duplicate Button" appears twice) fails closed with ZERO clicks!
        with pytest.raises(CompanionOperationError) as exc_ambig:
            client.click_control(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                control_name="Duplicate Button",
                control_type="Button",
            )
        assert exc_ambig.value.error_code == "DESKTOP_AMBIGUOUS_CONTROL_REF"
        assert json.loads(state_file.read_text(encoding="utf-8"))["dup_clicks"] == 0

        # 11. Stale reference rejected both when control disappears AND when snapshot is superseded.
        client.click_control(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=vanish_ctrl["ref_id"],
        )
        time.sleep(0.1)
        with pytest.raises(CompanionOperationError) as exc_gone:
            client.click_control(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=snap_id,
                ref_id=vanish_ctrl["ref_id"],
            )
        assert exc_gone.value.error_code == "DESKTOP_STALE_CONTROL_REF"

        snap2 = client.inspect_controls(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        assert snap2["snapshot_id"] != snap_id
        with pytest.raises(CompanionOperationError) as exc_superseded:
            client.read_control(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=snap_id,
                ref_id=status_ctrl["ref_id"],
            )
        assert exc_superseded.value.error_code == "DESKTOP_STALE_CONTROL_REF"

        # 12. Kill-switch immediately blocks all subsequent desktop actions fail-closed!
        ks_res = client.engage_kill_switch(
            tenant_id=tenant_a,
            user_id=user_a,
            reason="Operator emergency halt test",
        )
        assert ks_res["kill_switch"]["active"] is True

        with pytest.raises(CompanionKillSwitchError):
            client.list_windows(tenant_id=tenant_a, user_id=user_a)
        with pytest.raises(CompanionKillSwitchError):
            client.inspect_controls(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        with pytest.raises(CompanionKillSwitchError):
            client.click_control(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=snap2["snapshot_id"],
                ref_id=apply_ctrl["ref_id"],
            )

        # 13. Companion crash & reconnect: terminate companion -> client gets COMPANION_UNAVAILABLE -> restart -> reconnects!
        companion.stop()
        with pytest.raises(CompanionUnavailableError) as exc_down:
            client.list_windows(tenant_id=tenant_a, user_id=user_a)
        assert exc_down.value.error_code == "COMPANION_UNAVAILABLE"

        companion.start()
        st2 = client.get_status(tenant_id=tenant_a, user_id=user_a)
        assert st2["kill_switch"]["active"] is False

        # Cleanly close our Win32 test app window via the restarted companion.
        closed = client.close_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        assert closed["closed"] is True
    finally:
        if sensitive_proc is not None and sensitive_proc.poll() is None:
            sensitive_proc.terminate()
            sensitive_proc.wait(timeout=3)
        companion.stop()


def test_e2e_orbi_windows_companion_discovery_approvals_uia_and_killswitch(
    tmp_path: Path,
) -> None:
    """Full Orbi E2E (real PG + OpenFGA + real standalone orbi-companion + real Win32 GUI app)."""
    suffix = uuid4().hex[:8]
    allowed_dir = tmp_path / "e2e_workspace"
    allowed_dir.mkdir()
    app_script = allowed_dir / "win32_e2e.py"
    app_script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "e2e_state.json"
    python_exe = _real_python_exe()
    port = _find_free_loopback_port()

    # Start the controlled Win32 GUI app first so the agent can discover and automate it.
    gui_proc = subprocess.Popen([str(python_exe), str(app_script), str(state_file), f"Orbi E2E Win32 {suffix}"])
    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=f"{python_exe.name}={python_exe},notepad.exe=C:\\Windows\\System32\\notepad.exe",
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "companion_e2e.log",
        allow_test_harness_scripts=True,
    )
    try:
        # Wait until GUI window is visible.
        from orbi.modules.mod14_windows.native_win32 import enumerate_visible_top_level_windows

        gui_hwnd: int | None = None
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and gui_hwnd is None:
            for w in enumerate_visible_top_level_windows():
                if w.pid == gui_proc.pid and suffix in w.title:
                    gui_hwnd = w.hwnd
                    break
            time.sleep(0.1)
        assert gui_hwnd is not None

        companion.start()
        settings = _make_i4_settings(
            slug_suffix=suffix,
            companion_url=companion.base_url,
            companion_secret=_COMPANION_SECRET,
            allow_sensitive_tool_approvals=True,
        )

        discovered_tools: list[set[str]] = []
        captured: dict[str, Any] = {}

        def _wrap(fn: Any) -> Any:
            def _inner(req: ModelGenerateRequest) -> ModelGenerateResponse:
                discovered_tools.append({t.tool_id for t in req.authorized_tools})
                return fn(req)

            return _inner

        def _parse_last_tool(req: ModelGenerateRequest, tool_id: str) -> dict[str, Any]:
            for m in reversed(req.messages):
                if m.tool_name == tool_id:
                    return dict(json.loads(m.content))
            raise AssertionError(f"Tool output for {tool_id} not found")

        def _turn1_inspect(req: ModelGenerateRequest) -> ModelGenerateResponse:
            data = _parse_last_tool(req, DESKTOP_LIST_WINDOWS_ID)
            win = next(w for w in data["windows"] if suffix in w["title"])
            captured["hwnd"] = int(win["hwnd"])
            return ModelGenerateResponse(
                content="Inspecting UIA controls.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-insp-1",
                        tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                        arguments={"hwnd": captured["hwnd"]},
                    ),
                ),
            )

        def _turn1_finish(req: ModelGenerateRequest) -> ModelGenerateResponse:
            data = _parse_last_tool(req, DESKTOP_INSPECT_CONTROLS_ID)
            captured["snapshot_id"] = data["snapshot_id"]
            captured["edit_ref"] = next(c["ref_id"] for c in data["controls"] if c["automation_id"] == "101")
            captured["apply_ref"] = next(c["ref_id"] for c in data["controls"] if c["name"] == "Apply Changes")
            captured["status_ref"] = next(c["ref_id"] for c in data["controls"] if c["automation_id"] == "106")
            return ModelGenerateResponse(content=f"Found {data['count']} controls.")

        def _turn2_click(_req: ModelGenerateRequest) -> ModelGenerateResponse:
            return ModelGenerateResponse(
                content="Clicking Apply Changes.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-clk-2",
                        tool_id=DESKTOP_CLICK_CONTROL_ID,
                        arguments={
                            "hwnd": captured["hwnd"],
                            "snapshot_id": captured["snapshot_id"],
                            "ref_id": captured["apply_ref"],
                        },
                    ),
                ),
            )

        def _turn2_read(_req: ModelGenerateRequest) -> ModelGenerateResponse:
            return ModelGenerateResponse(
                content="Reading status control.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-read-2",
                        tool_id=DESKTOP_READ_CONTROL_ID,
                        arguments={
                            "hwnd": captured["hwnd"],
                            "snapshot_id": captured["snapshot_id"],
                            "ref_id": captured["status_ref"],
                        },
                    ),
                ),
            )

        def _turn2_finish(req: ModelGenerateRequest) -> ModelGenerateResponse:
            data = _parse_last_tool(req, DESKTOP_READ_CONTROL_ID)
            return ModelGenerateResponse(content=f"Verified UI status: {data['value']}")

        adapter = StubModelAdapter(
            responses=[
                # Turn 1 (READ_ONLY): list_windows -> inspect_controls -> finish (zero approval prompts)
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Listing windows.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-list-1",
                                tool_id=DESKTOP_LIST_WINDOWS_ID,
                                arguments={"title_contains": suffix},
                            ),
                        ),
                    )
                ),
                _wrap(_turn1_inspect),
                _wrap(_turn1_finish),
                # Turn 2 (SENSITIVE_WRITE with I2 approval): set_control_value -> click_control -> read_control
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Setting control value.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-set-2",
                                tool_id=DESKTOP_SET_CONTROL_VALUE_ID,
                                arguments={
                                    "hwnd": captured["hwnd"],
                                    "snapshot_id": captured["snapshot_id"],
                                    "ref_id": captured["edit_ref"],
                                    "value": "Approved Desktop Input",
                                },
                            ),
                        ),
                    )
                ),
                _wrap(_turn2_click),
                _wrap(_turn2_read),
                _wrap(_turn2_finish),
                # Turn 3 (SENSITIVE_WRITE rejected): click_control -> rejected -> zero additional clicks
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Attempting second click.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-clk-3",
                                tool_id=DESKTOP_CLICK_CONTROL_ID,
                                arguments={
                                    "hwnd": captured["hwnd"],
                                    "snapshot_id": captured["snapshot_id"],
                                    "ref_id": captured["apply_ref"],
                                },
                            ),
                        ),
                    )
                ),
                _wrap(lambda _r: ModelGenerateResponse(content="Cancelled second click.")),
                # Turn 4 (LOW_RISK_WRITE): desktop.kill_switch -> subsequent list_windows fails closed
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Engaging emergency kill-switch.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-ks-4",
                                tool_id=DESKTOP_KILL_SWITCH_ID,
                                arguments={"reason": "E2E emergency stop"},
                            ),
                        ),
                    )
                ),
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Verifying kill-switch blocks list.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-list-after-ks",
                                tool_id=DESKTOP_LIST_WINDOWS_ID,
                                arguments={},
                            ),
                        ),
                    )
                ),
                _wrap(lambda _r: ModelGenerateResponse(content="Kill-switch active; desktop halted.")),
            ]
        )

        app = create_app(settings=settings, model_adapter=adapter)
        with TestClient(app) as client:
            # Turn 1: Read-only discovery, window list, and UIA inspection (zero approvals).
            r1 = client.post(
                "/api/v1/chat",
                json={"message": "Inspect my test desktop window", "session_id": "i4-e2e"},
            )
            assert r1.status_code == 200
            b1 = r1.json()
            assert b1["status"] == "COMPLETED"
            assert set(ALL_DESKTOP_TOOL_IDS).issubset(discovered_tools[0])

            # Turn 2: Set value (approval 1) + Click Apply (approval 2) -> verified read-back!
            r2 = client.post(
                "/api/v1/chat",
                json={"message": "Type and apply desktop input", "session_id": "i4-e2e"},
            )
            assert r2.status_code == 200
            b2 = r2.json()
            assert b2["status"] == "WAITING_FOR_USER"
            assert b2["waiting_reason"] == "APPROVAL_REQUIRED"
            inter1 = b2["active_interaction"]
            assert inter1["approval"]["tool_id"] == DESKTOP_SET_CONTROL_VALUE_ID
            assert json.loads(state_file.read_text(encoding="utf-8"))["apply_clicks"] == 0

            # Approve set_control_value -> pauses on click_control approval!
            r2a = client.post(
                f"/api/v1/interactions/{inter1['interaction_id']}/respond",
                json={
                    "selected_option_id": "approve",
                    "expected_interaction_version": inter1["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r2a.status_code == 200
            b2a = r2a.json()["task"]
            assert b2a["status"] == "WAITING_FOR_USER"
            inter2 = b2a["active_interaction"]
            assert inter2["approval"]["tool_id"] == DESKTOP_CLICK_CONTROL_ID

            # Approve click_control -> executes once and verifies status label read-back!
            r2b = client.post(
                f"/api/v1/interactions/{inter2['interaction_id']}/respond",
                json={
                    "selected_option_id": "approve",
                    "expected_interaction_version": inter2["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r2b.status_code == 200
            b2_done = r2b.json()["task"]
            assert b2_done["status"] == "COMPLETED"
            assert "Applied:Approved Desktop Input:1" in (b2_done["reply_text"] or "")
            assert json.loads(state_file.read_text(encoding="utf-8"))["apply_clicks"] == 1

            # Turn 3: Reject click_control -> zero additional clicks!
            r3 = client.post(
                "/api/v1/chat",
                json={"message": "Click Apply again", "session_id": "i4-e2e"},
            )
            assert r3.status_code == 200
            inter3 = r3.json()["active_interaction"]
            assert inter3["approval"]["tool_id"] == DESKTOP_CLICK_CONTROL_ID
            r3_rej = client.post(
                f"/api/v1/interactions/{inter3['interaction_id']}/respond",
                json={
                    "selected_option_id": "reject",
                    "expected_interaction_version": inter3["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r3_rej.status_code == 200
            assert r3_rej.json()["task"]["status"] == "COMPLETED"
            assert json.loads(state_file.read_text(encoding="utf-8"))["apply_clicks"] == 1

            # Turn 4: Kill-switch engages immediately without approval and blocks subsequent desktop action!
            r4 = client.post(
                "/api/v1/chat",
                json={"message": "Stop desktop automation now", "session_id": "i4-e2e"},
            )
            assert r4.status_code == 200
            assert r4.json()["status"] == "COMPLETED"
            assert "Kill-switch active" in (r4.json()["reply_text"] or "")
            assert httpx.get(f"{companion.base_url}/healthz", timeout=2.0).json()["kill_switch_active"] is True
    finally:
        if gui_proc.poll() is None:
            gui_proc.terminate()
            gui_proc.wait(timeout=3)
        companion.stop()
