"""MOD-14 Tier 1: Native Windows window enumeration, inspection, launch, activation, and safe close."""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wintypes
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from orbi.modules.mod14_windows.security import (
    COMMON_APP_REGISTRY,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    KillSwitchState,
    normalize_app_key,
)

_WM_CLOSE = 0x0010
_SW_MAXIMIZE = 3
_SW_SHOW = 5
_SW_MINIMIZE = 6
_SW_RESTORE = 9
_SWP_NOSIZE = 0x0001
_SWP_NOMOVE = 0x0002
_SWP_NOZORDER = 0x0004
_SWP_NOACTIVATE = 0x0010
_SM_XVIRTUALSCREEN = 76
_SM_YVIRTUALSCREEN = 77
_SM_CXVIRTUALSCREEN = 78
_SM_CYVIRTUALSCREEN = 79
_MIN_WINDOW_DIM_PX = 100
_GEOMETRY_TOLERANCE_PX = 24
_VK_MENU = 0x12
_KEYEVENTF_KEYUP = 0x0002
_GW_OWNER = 4
_GWL_EXSTYLE = -20
_WS_EX_TOOLWINDOW = 0x00000080
_WS_EX_APPWINDOW = 0x00040000
_DWMWA_CLOAKED = 14
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_ERROR_ACCESS_DENIED = 5

_SHELL_INFRASTRUCTURE_CLASSES: frozenset[str] = frozenset(
    {
        "Progman",
        "WorkerW",
        "Shell_TrayWnd",
        "Shell_SecondaryTrayWnd",
        "NotifyIconOverflowWindow",
        "TopLevelWindowForOverflowXamlIsland",
        "Windows.UI.Core.CoreWindow",
        "EdgeUiInputTopWndClass",
        "DummyDWMListenerWindow",
        "MSCTFIME UI",
        "IME",
    }
)


@dataclass(frozen=True)
class NativeWindowInfo:
    """Structured metadata for a top-level Windows window."""

    hwnd: int
    pid: int
    title: str
    class_name: str
    process_name: str
    executable_path: str
    rect: dict[str, int]
    is_foreground: bool
    is_minimized: bool
    is_enabled: bool
    is_maximized: bool = False
    is_visible: bool = True
    is_cloaked: bool = False
    window_state: str = "visible"
    accessible: bool = True
    inaccessible_reason: str | None = None
    host_process_name: str | None = None

    def to_dict(self, *, automation_allowed: bool | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "hwnd": self.hwnd,
            "pid": self.pid,
            "title": self.title,
            "class_name": self.class_name,
            "process_name": self.process_name,
            "rect": dict(self.rect),
            "is_foreground": self.is_foreground,
            "is_minimized": self.is_minimized,
            "is_maximized": self.is_maximized,
            "is_enabled": self.is_enabled,
            "is_visible": self.is_visible,
            "is_cloaked": self.is_cloaked,
            "window_state": self.window_state,
            "accessible": self.accessible,
        }
        if self.inaccessible_reason is not None:
            payload["inaccessible_reason"] = self.inaccessible_reason
        if self.host_process_name is not None:
            payload["host_process_name"] = self.host_process_name
        if automation_allowed is not None:
            payload["automation_allowed"] = bool(automation_allowed)
        return payload


def _query_process_image_path_status(pid: int) -> tuple[str, str, bool, str | None]:
    """Return ``(process_name, full_exe_path, accessible, inaccessible_reason)`` via Win32."""
    if not pid:
        return ("", "", False, "PROCESS_ID_UNAVAILABLE")
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    ctypes.set_last_error(0)
    handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
    if not handle:
        err = ctypes.get_last_error()
        if err == _ERROR_ACCESS_DENIED:
            return ("", "", False, "PROCESS_ACCESS_DENIED")
        return ("", "", False, f"PROCESS_OPEN_FAILED_{err}")
    try:
        buf_len = wintypes.DWORD(1024)
        buf = ctypes.create_unicode_buffer(buf_len.value)
        ctypes.set_last_error(0)
        ok = kernel32.QueryFullProcessImageNameW(handle, 0, buf, ctypes.byref(buf_len))
        if not ok:
            err = ctypes.get_last_error()
            return ("", "", False, f"PROCESS_QUERY_FAILED_{err}")
        full_path = buf.value
        return (Path(full_path).name.lower(), full_path, True, None)
    finally:
        kernel32.CloseHandle(handle)


def _query_process_image_path(pid: int) -> tuple[str, str]:
    """Return ``(process_name, full_exe_path)`` using Win32 ``QueryFullProcessImageNameW``."""
    proc_name, full_path, _accessible, _reason = _query_process_image_path_status(pid)
    return (proc_name, full_path)


def _is_window_cloaked(hwnd: int) -> bool:
    """Return True if DWM marks ``hwnd`` cloaked (suspended UWP app or other virtual desktop)."""
    try:
        dwmapi = ctypes.windll.dwmapi
        cloaked = wintypes.DWORD(0)
        hr = dwmapi.DwmGetWindowAttribute(
            int(hwnd),
            _DWMWA_CLOAKED,
            ctypes.byref(cloaked),
            ctypes.sizeof(cloaked),
        )
        return hr == 0 and bool(cloaked.value)
    except Exception:
        return False


def _resolve_uwp_core_owner(hwnd: int, host_pid: int) -> tuple[int, str, str, bool, str | None] | None:
    """Resolve the underlying UWP process behind an ``ApplicationFrameHost.exe`` top-level frame."""
    user32 = ctypes.windll.user32
    child_candidates: list[tuple[int, str]] = []
    enum_child_type = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

    def _child_cb(child_hwnd: int, _lparam: int) -> bool:
        cpid = wintypes.DWORD(0)
        user32.GetWindowThreadProcessId(child_hwnd, ctypes.byref(cpid))
        if cpid.value and int(cpid.value) != int(host_pid):
            cls_buf = ctypes.create_unicode_buffer(128)
            user32.GetClassNameW(child_hwnd, cls_buf, 128)
            child_candidates.append((int(cpid.value), cls_buf.value))
            if cls_buf.value == "Windows.UI.Core.CoreWindow":
                return False
        return True

    try:
        user32.EnumChildWindows(int(hwnd), enum_child_type(_child_cb), 0)
    except Exception:
        return None

    if not child_candidates:
        return None
    # Prefer Windows.UI.Core.CoreWindow child PID.
    chosen_pid = next(
        (cpid for cpid, cls in child_candidates if cls == "Windows.UI.Core.CoreWindow"),
        child_candidates[0][0],
    )
    proc_name, exe_path, accessible, reason = _query_process_image_path_status(chosen_pid)
    return (chosen_pid, proc_name, exe_path, accessible, reason)


def _is_non_app_shell_or_tool_window(hwnd: int, class_name: str) -> bool:
    """Return True for shell infrastructure, floating overlays, or owned helper tool windows."""
    if class_name in _SHELL_INFRASTRUCTURE_CLASSES:
        return True
    user32 = ctypes.windll.user32
    ex_style = int(user32.GetWindowLongW(int(hwnd), _GWL_EXSTYLE))
    is_app_window = bool(ex_style & _WS_EX_APPWINDOW)
    is_tool_window = bool(ex_style & _WS_EX_TOOLWINDOW)
    if is_tool_window and not is_app_window:
        return True
    owner_hwnd = int(user32.GetWindow(int(hwnd), _GW_OWNER) or 0)
    if owner_hwnd != 0 and not is_app_window:
        return True
    return False


def _read_window_info(hwnd: int, *, foreground_hwnd: int | None = None) -> NativeWindowInfo | None:
    """Read live Win32 window metadata for ``hwnd``; returns None if window no longer exists."""
    user32 = ctypes.windll.user32
    if not hwnd or not user32.IsWindow(hwnd):
        return None

    title_len = int(user32.GetWindowTextLengthW(hwnd))
    title_buf = ctypes.create_unicode_buffer(max(1, title_len + 1))
    if title_len > 0:
        user32.GetWindowTextW(hwnd, title_buf, title_len + 1)
    title = title_buf.value

    class_buf = ctypes.create_unicode_buffer(256)
    user32.GetClassNameW(hwnd, class_buf, 256)
    class_name = class_buf.value

    pid_val = wintypes.DWORD(0)
    user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid_val))
    pid = int(pid_val.value)
    proc_name, exe_path, accessible, inaccessible_reason = _query_process_image_path_status(pid)
    host_process_name: str | None = None

    # Resolve UWP apps (e.g., Windows 11 CalculatorApp.exe hosted inside ApplicationFrameHost.exe).
    if proc_name == "applicationframehost.exe":
        uwp = _resolve_uwp_core_owner(int(hwnd), pid)
        if uwp is not None:
            core_pid, core_proc, core_exe, core_acc, core_reason = uwp
            host_process_name = proc_name
            pid = core_pid
            if core_proc:
                proc_name = core_proc
                exe_path = core_exe
            accessible = core_acc
            inaccessible_reason = core_reason

    rect_struct = wintypes.RECT()
    user32.GetWindowRect(hwnd, ctypes.byref(rect_struct))
    rect = {
        "left": int(rect_struct.left),
        "top": int(rect_struct.top),
        "right": int(rect_struct.right),
        "bottom": int(rect_struct.bottom),
        "width": max(0, int(rect_struct.right - rect_struct.left)),
        "height": max(0, int(rect_struct.bottom - rect_struct.top)),
    }

    is_visible = bool(user32.IsWindowVisible(hwnd))
    is_minimized = bool(user32.IsIconic(hwnd))
    is_maximized = bool(user32.IsZoomed(hwnd))
    is_cloaked = _is_window_cloaked(int(hwnd)) if is_visible else False
    if not is_visible:
        window_state = "hidden"
    elif is_cloaked:
        window_state = "cloaked"
    elif is_minimized:
        window_state = "minimized"
    else:
        window_state = "visible"

    fg = int(foreground_hwnd if foreground_hwnd is not None else user32.GetForegroundWindow())
    return NativeWindowInfo(
        hwnd=int(hwnd),
        pid=pid,
        title=title,
        class_name=class_name,
        process_name=proc_name,
        executable_path=exe_path,
        rect=rect,
        is_foreground=(int(hwnd) == fg),
        is_minimized=is_minimized,
        is_maximized=is_maximized,
        is_enabled=bool(user32.IsWindowEnabled(hwnd)),
        is_visible=is_visible,
        is_cloaked=is_cloaked,
        window_state=window_state,
        accessible=accessible,
        inaccessible_reason=inaccessible_reason,
        host_process_name=host_process_name,
    )


def enumerate_top_level_windows(
    *,
    include_hidden: bool = False,
    include_cloaked: bool = False,
    include_shell_windows: bool = False,
) -> list[NativeWindowInfo]:
    """Enumerate top-level Win32 application windows with explicit visibility & cloaking state.

    Raises ``CompanionOperationError`` (``DESKTOP_WINDOW_ENUMERATION_FAILED``) if Win32
    ``EnumWindows`` fails rather than silently returning an empty list.
    """
    user32 = ctypes.WinDLL("user32", use_last_error=True)
    fg = int(user32.GetForegroundWindow())
    hwnds: list[int] = []

    enum_proc_type = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

    def _callback(hwnd: int, _lparam: int) -> bool:
        if include_hidden or user32.IsWindowVisible(hwnd):
            hwnds.append(int(hwnd))
        return True

    ctypes.set_last_error(0)
    ok = bool(user32.EnumWindows(enum_proc_type(_callback), 0))
    if not ok:
        err = ctypes.get_last_error()
        raise CompanionOperationError(
            f"Win32 EnumWindows failed (error={err})",
            error_code="DESKTOP_WINDOW_ENUMERATION_FAILED",
            status_code=500,
            retryable=True,
        )

    results: list[NativeWindowInfo] = []
    for hwnd in hwnds:
        info = _read_window_info(hwnd, foreground_hwnd=fg)
        if info is None:
            continue
        if not info.title.strip():
            # Skip untitled background message-only/helper windows.
            continue
        if not include_cloaked and info.is_cloaked:
            continue
        if not include_shell_windows and _is_non_app_shell_or_tool_window(hwnd, info.class_name):
            continue
        results.append(info)
    return results


def enumerate_visible_top_level_windows() -> list[NativeWindowInfo]:
    """Enumerate all currently visible/minimized non-cloaked top-level application windows."""
    return enumerate_top_level_windows(include_hidden=False, include_cloaked=False)


class NativeWindowsController:
    """Tier 1 Native Windows controller enforcing kill-switch, allowlist, denylist, and ownership."""

    def __init__(
        self,
        *,
        policy: CompanionPolicy,
        kill_switch: KillSwitchState,
    ) -> None:
        self._policy = policy
        self._kill_switch = kill_switch
        self._owner_lock = threading.Lock()
        # Maps hwnd -> (tenant_id, user_id) and pid -> (tenant_id, user_id) for launched/claimed windows.
        self._owned_hwnds: dict[int, tuple[UUID, UUID]] = {}
        self._owned_pids: dict[int, tuple[UUID, UUID]] = {}

    @property
    def policy(self) -> CompanionPolicy:
        return self._policy

    def register_owned_window(self, *, hwnd: int, pid: int, tenant_id: UUID, user_id: UUID) -> None:
        with self._owner_lock:
            self._owned_hwnds[int(hwnd)] = (tenant_id, user_id)
            if pid:
                self._owned_pids[int(pid)] = (tenant_id, user_id)

    def assert_window_ownership(self, *, info: NativeWindowInfo, tenant_id: UUID, user_id: UUID) -> None:
        """Reject cross-tenant / cross-user access to windows owned by another caller."""
        with self._owner_lock:
            owner = self._owned_hwnds.get(info.hwnd) or self._owned_pids.get(info.pid)
            if owner is not None and owner != (tenant_id, user_id):
                raise CompanionSecurityError(
                    "Access denied: desktop window belongs to another tenant or user session",
                    error_code="DESKTOP_SESSION_FORBIDDEN",
                    status_code=403,
                )

    def owned_window_count(self) -> int:
        user32 = ctypes.windll.user32
        with self._owner_lock:
            alive = [h for h in self._owned_hwnds if user32.IsWindow(h)]
            for dead in set(self._owned_hwnds.keys()) - set(alive):
                self._owned_hwnds.pop(dead, None)
            return len(alive)

    def resolve_authorized_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
    ) -> NativeWindowInfo:
        """Resolve either an explicit ``hwnd`` or the current foreground window and enforce all guards."""
        self._kill_switch.assert_not_engaged()
        user32 = ctypes.windll.user32
        target_hwnd = int(hwnd) if hwnd is not None else int(user32.GetForegroundWindow())
        info = _read_window_info(target_hwnd)
        if info is None:
            raise CompanionOperationError(
                f"Window handle {target_hwnd} does not exist or is closed",
                error_code="DESKTOP_WINDOW_NOT_FOUND",
                status_code=404,
            )
        self.assert_window_ownership(info=info, tenant_id=tenant_id, user_id=user_id)
        if not info.accessible:
            raise CompanionSecurityError(
                f"Window handle {target_hwnd} ({info.title!r}) is inaccessible ({info.inaccessible_reason or 'PROCESS_ACCESS_DENIED'})",
                error_code="DESKTOP_WINDOW_INACCESSIBLE",
                status_code=403,
            )
        self._policy.assert_window_authorized(
            process_name=info.process_name,
            title=info.title,
            executable_path=info.executable_path,
        )
        return info

    def _matches_app_filter(self, info: NativeWindowInfo, filter_app: str) -> bool:
        """Match an app filter against process name, host process, or registered app aliases."""
        raw = filter_app.strip().lower()
        canonical = normalize_app_key(raw)
        candidates = {raw, canonical}
        if not raw.endswith(".exe"):
            candidates.add(f"{raw}.exe")
        spec = COMMON_APP_REGISTRY.get(canonical)
        if spec is not None:
            candidates.update(spec.all_runtime_processes)
        proc = (info.process_name or "").lower()
        host = (info.host_process_name or "").lower()
        return proc in candidates or (bool(host) and host in candidates)

    def list_windows(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        app_name: str | None = None,
        title_contains: str | None = None,
        include_hidden: bool = False,
        include_minimized: bool = True,
        automation_only: bool = False,
    ) -> dict[str, Any]:
        """Enumerate top-level desktop windows with visibility state, accessibility, and policy flags.

        Sensitive windows and windows owned by another caller are always excluded.
        Non-sensitive desktop windows outside the automation allowlist are returned for
        accurate read-only visibility with ``automation_allowed=False`` unless
        ``automation_only=True`` is explicitly requested.
        """
        self._kill_switch.assert_not_engaged()
        filter_app = (app_name or "").strip() or None
        filter_title = (title_contains or "").strip().lower() or None

        enumerated = enumerate_top_level_windows(
            include_hidden=bool(include_hidden),
            include_cloaked=False,
        )
        listed_windows: list[dict[str, Any]] = []
        filtered_out_count = 0
        visible_count = 0
        minimized_count = 0
        hidden_count = 0
        inaccessible_count = 0

        for info in enumerated:
            is_sens, _ = self._policy.is_sensitive_window(
                process_name=info.process_name,
                title=info.title,
            )
            if is_sens:
                filtered_out_count += 1
                continue
            with self._owner_lock:
                owner = self._owned_hwnds.get(info.hwnd) or self._owned_pids.get(info.pid)
                if owner is not None and owner != (tenant_id, user_id):
                    filtered_out_count += 1
                    continue

            if not include_minimized and info.is_minimized:
                continue

            automation_allowed = bool(
                info.accessible
                and self._policy.is_process_allowed(
                    process_name=info.process_name,
                    executable_path=info.executable_path,
                )
            )
            if automation_only and not automation_allowed:
                filtered_out_count += 1
                continue

            if filter_app and not self._matches_app_filter(info, filter_app):
                continue
            if filter_title and filter_title not in info.title.lower():
                continue

            if not info.accessible:
                inaccessible_count += 1
            if info.window_state == "visible":
                visible_count += 1
            elif info.window_state == "minimized":
                minimized_count += 1
            elif info.window_state == "hidden":
                hidden_count += 1

            listed_windows.append(info.to_dict(automation_allowed=automation_allowed))

        return {
            "tier": "NATIVE",
            "windows": listed_windows[:50],
            "count": len(listed_windows),
            "visible_count": visible_count,
            "minimized_count": minimized_count,
            "hidden_count": hidden_count,
            "inaccessible_count": inaccessible_count,
            "filtered_out_count": filtered_out_count,
            "enumeration_complete": True,
            "allowed_apps": list(self._policy.allowed_app_names),
        }

    def inspect_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
    ) -> dict[str, Any]:
        """Inspect metadata of an authorized top-level window (or active foreground window)."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        return {
            "tier": "NATIVE",
            "window": info.to_dict(automation_allowed=True),
        }

    def launch_app(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        app_name: str,
        file_path: str | None = None,
        extra_args: list[str] | None = None,
        wait_timeout_seconds: float = 10.0,
    ) -> dict[str, Any]:
        """Launch an allowlisted application (shell=False) and poll until its window is ready."""
        self._kill_switch.assert_not_engaged()
        exe_key, argv, validated_file = self._policy.resolve_launch_command(
            app_name=app_name,
            file_path=file_path,
            extra_args=extra_args or (),
        )
        app_spec = self._policy.get_app_spec(exe_key)
        expected_procs: frozenset[str] = (
            app_spec.all_runtime_processes if app_spec is not None else frozenset({exe_key})
        )
        expected_classes: tuple[str, ...] = (
            app_spec.expected_window_classes if app_spec is not None else ()
        )

        def _matches_expected_window(win: NativeWindowInfo) -> bool:
            if not win.title.strip() or win.is_cloaked:
                return False
            if expected_classes and win.class_name not in expected_classes:
                # For UWP apps (e.g. Calculator) or File Explorer, ensure we match the real window class
                # and never match desktop shell or helper windows.
                if app_spec is not None and not app_spec.is_uwp_hosted:
                    return False
            return win.process_name in expected_procs

        before_windows = enumerate_visible_top_level_windows()
        before_hwnds = {w.hwnd for w in before_windows}
        before_titles = {w.hwnd: w.title for w in before_windows}
        cwd = str(validated_file.parent) if validated_file is not None else None
        launch_started = time.monotonic()

        proc: subprocess.Popen[Any] | None = None
        launched_pid: int = 0
        if app_spec is not None and app_spec.use_shell_execute and len(argv) == 1:
            # Windows apps such as Taskmgr.exe require ShellExecuteW with an explicit verified
            # executable path (no shell command parsing, zero extra args).
            rc = int(
                ctypes.windll.shell32.ShellExecuteW(
                    None,
                    "open",
                    argv[0],
                    None,
                    cwd,
                    1,
                )
            )
            if rc <= 32:
                raise CompanionOperationError(
                    f"Failed to launch {exe_key!r} via Windows ShellExecuteW (code={rc})",
                    error_code="DESKTOP_LAUNCH_FAILED",
                    status_code=500,
                    retryable=False,
                )
        else:
            try:
                proc = subprocess.Popen(argv, shell=False, cwd=cwd)
            except OSError as exc:
                winerr = getattr(exc, "winerror", None)
                if winerr == 740:
                    raise CompanionSecurityError(
                        f"Application {exe_key!r} requires Windows elevation (UAC) and cannot be launched unattended",
                        error_code="DESKTOP_APP_ELEVATION_REQUIRED",
                        status_code=403,
                    ) from exc
                raise CompanionOperationError(
                    f"Failed to start {exe_key!r}: {exc}",
                    error_code="DESKTOP_LAUNCH_FAILED",
                    status_code=500,
                    retryable=False,
                ) from exc
            launched_pid = int(proc.pid)
            with self._owner_lock:
                self._owned_pids[launched_pid] = (tenant_id, user_id)

        deadline = launch_started + max(1.0, min(float(wait_timeout_seconds), 20.0))
        found: NativeWindowInfo | None = None
        reused_existing = False
        inaccessible_candidate: NativeWindowInfo | None = None

        while time.monotonic() < deadline:
            self._kill_switch.assert_not_engaged()
            current_windows = enumerate_visible_top_level_windows()

            # 1. Exact PID match first (standard Win32 / test harness apps).
            if launched_pid:
                for win in current_windows:
                    if win.pid == launched_pid and win.title.strip() and not win.is_cloaked:
                        found = win
                        break
                if found is not None:
                    break

            # 2. Newly appeared window matching expected runtime processes (handles UWP apps like
            #    CalculatorApp.exe inside ApplicationFrameHost.exe, packaged Win11 Notepad, Task Manager, Edge, VS Code, Explorer).
            for win in current_windows:
                if win.hwnd not in before_hwnds and _matches_expected_window(win):
                    found = win
                    break
            if found is not None:
                break

            # 2b. Track newly appeared inaccessible window (e.g. elevated window) so we
            #     report an honest inaccessible state instead of pretending nothing opened.
            for win in current_windows:
                if win.hwnd not in before_hwnds and not win.accessible and win.title.strip():
                    if not expected_classes or win.class_name in expected_classes:
                        inaccessible_candidate = win

            # 3. Single-instance handoff (e.g. already-running Win11 Notepad, Calculator, Task Manager, Edge):
            #    the launcher stub activates or opens a tab in the existing host window and exits.
            existing_candidates: list[NativeWindowInfo] = []
            for win in current_windows:
                if win.hwnd not in before_hwnds or not _matches_expected_window(win):
                    continue
                if not win.accessible:
                    continue
                try:
                    self.assert_window_ownership(info=win, tenant_id=tenant_id, user_id=user_id)
                    self._policy.assert_window_authorized(
                        process_name=win.process_name,
                        title=win.title,
                        executable_path=win.executable_path,
                    )
                except CompanionSecurityError:
                    continue
                existing_candidates.append(win)

            if existing_candidates:
                title_changed = [
                    win for win in existing_candidates if before_titles.get(win.hwnd) != win.title
                ]
                if title_changed:
                    found = title_changed[0]
                    reused_existing = True
                    break
                launcher_done = proc is None or proc.poll() is not None
                if launcher_done and (time.monotonic() - launch_started) >= 0.5:
                    fg_matches = [win for win in existing_candidates if win.is_foreground]
                    found = fg_matches[0] if fg_matches else existing_candidates[0]
                    reused_existing = True
                    break

            time.sleep(0.15)

        if found is None:
            proc_running = proc is not None and proc.poll() is None
            if inaccessible_candidate is not None:
                raise CompanionSecurityError(
                    (
                        f"Launched {exe_key!r} (pid={launched_pid}); window {inaccessible_candidate.title!r} "
                        f"(hwnd={inaccessible_candidate.hwnd}) appeared but is inaccessible "
                        f"({inaccessible_candidate.inaccessible_reason or 'PROCESS_ACCESS_DENIED'}, likely elevated). "
                        "Do not blindly relaunch."
                    ),
                    error_code="DESKTOP_WINDOW_INACCESSIBLE",
                    status_code=403,
                )
            if proc is None:
                state_desc = "launched via Windows shell"
            elif proc_running:
                state_desc = "process is still running"
            else:
                state_desc = f"launcher process exited (code={proc.returncode})"
            raise CompanionOperationError(
                (
                    f"Launched {exe_key!r} (pid={launched_pid}, {state_desc}) but no verified ready window "
                    "appeared within timeout. Call desktop.list_windows to reconcile existing windows "
                    "before retrying."
                ),
                error_code="DESKTOP_LAUNCH_WINDOW_TIMEOUT",
                status_code=504,
                retryable=False,
            )

        self.assert_window_ownership(info=found, tenant_id=tenant_id, user_id=user_id)
        if not found.accessible:
            raise CompanionSecurityError(
                f"Launched {exe_key!r} window {found.title!r} is inaccessible ({found.inaccessible_reason})",
                error_code="DESKTOP_WINDOW_INACCESSIBLE",
                status_code=403,
            )
        self._policy.assert_window_authorized(
            process_name=found.process_name,
            title=found.title,
            executable_path=found.executable_path,
        )
        effective_pid = int(launched_pid or found.pid)
        self.register_owned_window(
            hwnd=found.hwnd,
            pid=found.pid,
            tenant_id=tenant_id,
            user_id=user_id,
        )

        # Best-effort restore & activate so the newly launched app is immediately ready for UIA.
        try:
            act = self.activate_window(tenant_id=tenant_id, user_id=user_id, hwnd=found.hwnd)
            ready_window = act.get("window") or found.to_dict(automation_allowed=True)
        except Exception:
            ready_window = found.to_dict(automation_allowed=True)

        return {
            "tier": "NATIVE",
            "launched": True,
            "launched_pid": effective_pid,
            "readiness_status": "READY",
            "reused_existing_window": reused_existing,
            "window": ready_window,
        }

    def activate_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
    ) -> dict[str, Any]:
        """Restore and reliably bring an authorized window to the foreground on Windows 10/11."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        user32 = ctypes.windll.user32
        kernel32 = ctypes.windll.kernel32
        if user32.IsIconic(info.hwnd):
            user32.ShowWindow(info.hwnd, _SW_RESTORE)
        fg_hwnd = int(user32.GetForegroundWindow())
        fg_tid = int(user32.GetWindowThreadProcessId(fg_hwnd, None)) if fg_hwnd else 0
        target_tid = int(user32.GetWindowThreadProcessId(info.hwnd, None))
        cur_tid = int(kernel32.GetCurrentThreadId())

        attached_fg = False
        attached_target = False
        try:
            if fg_tid and fg_tid != cur_tid:
                attached_fg = bool(user32.AttachThreadInput(cur_tid, fg_tid, True))
            if target_tid and target_tid != cur_tid:
                attached_target = bool(user32.AttachThreadInput(cur_tid, target_tid, True))
            user32.ShowWindow(info.hwnd, _SW_SHOW)
            user32.BringWindowToTop(info.hwnd)
            user32.SetForegroundWindow(info.hwnd)
        finally:
            if attached_target:
                user32.AttachThreadInput(cur_tid, target_tid, False)
            if attached_fg:
                user32.AttachThreadInput(cur_tid, fg_tid, False)

        time.sleep(0.06)
        if int(user32.GetForegroundWindow()) != info.hwnd:
            # Windows foreground-lock fallback: a momentary Alt key tap permits SetForegroundWindow.
            user32.keybd_event(_VK_MENU, 0, 0, 0)
            user32.keybd_event(_VK_MENU, 0, _KEYEVENTF_KEYUP, 0)
            user32.BringWindowToTop(info.hwnd)
            user32.SetForegroundWindow(info.hwnd)
            time.sleep(0.08)

        updated = _read_window_info(info.hwnd) or info
        return {
            "tier": "NATIVE",
            "activated": True,
            "window": updated.to_dict(automation_allowed=True),
        }

    def _virtual_screen_bounds(self) -> dict[str, int]:
        user32 = ctypes.windll.user32
        left = int(user32.GetSystemMetrics(_SM_XVIRTUALSCREEN))
        top = int(user32.GetSystemMetrics(_SM_YVIRTUALSCREEN))
        width = max(1, int(user32.GetSystemMetrics(_SM_CXVIRTUALSCREEN)))
        height = max(1, int(user32.GetSystemMetrics(_SM_CYVIRTUALSCREEN)))
        return {
            "left": left,
            "top": top,
            "right": left + width,
            "bottom": top + height,
            "width": width,
            "height": height,
        }

    def _assert_window_manipulable(self, info: NativeWindowInfo) -> None:
        if not info.is_visible or info.is_cloaked:
            raise CompanionOperationError(
                f"Window handle {info.hwnd} ({info.title!r}) is {info.window_state} and cannot be manipulated",
                error_code="DESKTOP_WINDOW_NOT_VISIBLE",
                status_code=409,
            )

    def minimize_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
    ) -> dict[str, Any]:
        """Minimize an authorized visible window and verify resulting iconic state."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        self._assert_window_manipulable(info)
        user32 = ctypes.windll.user32
        user32.ShowWindow(info.hwnd, _SW_MINIMIZE)

        deadline = time.monotonic() + 1.2
        updated = _read_window_info(info.hwnd)
        while updated is not None and not updated.is_minimized and time.monotonic() < deadline:
            time.sleep(0.05)
            updated = _read_window_info(info.hwnd)

        if updated is None:
            return {
                "tier": "NATIVE",
                "minimized": False,
                "verified": False,
                "verification_status": "UNCERTAIN",
                "reason": "Window closed or became unreachable during minimize verification",
                "window": info.to_dict(automation_allowed=True),
            }
        verified = bool(updated.is_minimized)
        return {
            "tier": "NATIVE",
            "minimized": verified,
            "verified": verified,
            "verification_status": "VERIFIED" if verified else "PARTIAL",
            "window": updated.to_dict(automation_allowed=True),
        }

    def maximize_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
    ) -> dict[str, Any]:
        """Maximize an authorized window and verify resulting zoomed state."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        self._assert_window_manipulable(info)
        user32 = ctypes.windll.user32
        if info.is_minimized:
            user32.ShowWindow(info.hwnd, _SW_RESTORE)
            time.sleep(0.06)
        user32.ShowWindow(info.hwnd, _SW_MAXIMIZE)

        deadline = time.monotonic() + 1.2
        updated = _read_window_info(info.hwnd)
        while (
            updated is not None
            and (not updated.is_maximized or updated.is_minimized)
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)
            updated = _read_window_info(info.hwnd)

        if updated is None:
            return {
                "tier": "NATIVE",
                "maximized": False,
                "verified": False,
                "verification_status": "UNCERTAIN",
                "reason": "Window closed or became unreachable during maximize verification",
                "window": info.to_dict(automation_allowed=True),
            }
        verified = bool(updated.is_maximized and not updated.is_minimized)
        return {
            "tier": "NATIVE",
            "maximized": verified,
            "verified": verified,
            "verification_status": "VERIFIED" if verified else "PARTIAL",
            "window": updated.to_dict(automation_allowed=True),
        }

    def restore_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
    ) -> dict[str, Any]:
        """Restore a minimized or maximized authorized window to normal bounds and verify."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        self._assert_window_manipulable(info)
        user32 = ctypes.windll.user32
        user32.ShowWindow(info.hwnd, _SW_RESTORE)

        deadline = time.monotonic() + 1.2
        updated = _read_window_info(info.hwnd)
        while (
            updated is not None
            and (updated.is_minimized or updated.is_maximized)
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)
            updated = _read_window_info(info.hwnd)

        if updated is None:
            return {
                "tier": "NATIVE",
                "restored": False,
                "verified": False,
                "verification_status": "UNCERTAIN",
                "reason": "Window closed or became unreachable during restore verification",
                "window": info.to_dict(automation_allowed=True),
            }
        verified = bool(not updated.is_minimized and not updated.is_maximized)
        return {
            "tier": "NATIVE",
            "restored": verified,
            "verified": verified,
            "verification_status": "VERIFIED" if verified else "PARTIAL",
            "window": updated.to_dict(automation_allowed=True),
        }

    def move_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        x: int,
        y: int,
    ) -> dict[str, Any]:
        """Move an authorized non-minimized window to validated screen coordinates and verify."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        self._assert_window_manipulable(info)
        if info.is_minimized:
            raise CompanionOperationError(
                f"Window handle {info.hwnd} is minimized; call desktop.restore_window before moving",
                error_code="DESKTOP_WINDOW_MINIMIZED",
                status_code=409,
            )

        bounds = self._virtual_screen_bounds()
        tx, ty = int(x), int(y)
        # Keep the window origin strictly inside the visible virtual screen (prevent off-screen smuggling).
        if tx < bounds["left"] - 64 or tx > bounds["right"] - 64 or ty < bounds["top"] - 64 or ty > bounds["bottom"] - 64:
            raise CompanionOperationError(
                (
                    f"Target position ({tx}, {ty}) is outside valid virtual screen bounds "
                    f"[{bounds['left']}..{bounds['right']}, {bounds['top']}..{bounds['bottom']}]"
                ),
                error_code="DESKTOP_INVALID_WINDOW_GEOMETRY",
                status_code=400,
            )

        user32 = ctypes.WinDLL("user32", use_last_error=True)
        if info.is_maximized:
            user32.ShowWindow(info.hwnd, _SW_RESTORE)
            time.sleep(0.06)

        ctypes.set_last_error(0)
        ok = bool(
            user32.SetWindowPos(
                info.hwnd,
                0,
                tx,
                ty,
                0,
                0,
                _SWP_NOSIZE | _SWP_NOZORDER | _SWP_NOACTIVATE,
            )
        )
        if not ok:
            err = ctypes.get_last_error()
            raise CompanionOperationError(
                f"Win32 SetWindowPos move failed for hwnd={info.hwnd} (error={err})",
                error_code="DESKTOP_WINDOW_MOVE_FAILED",
                status_code=500,
            )

        time.sleep(0.08)
        updated = _read_window_info(info.hwnd)
        if updated is None:
            return {
                "tier": "NATIVE",
                "moved": False,
                "verified": False,
                "verification_status": "UNCERTAIN",
                "requested": {"x": tx, "y": ty},
                "window": info.to_dict(automation_allowed=True),
            }
        dx = abs(int(updated.rect["left"]) - tx)
        dy = abs(int(updated.rect["top"]) - ty)
        verified = dx <= _GEOMETRY_TOLERANCE_PX and dy <= _GEOMETRY_TOLERANCE_PX
        return {
            "tier": "NATIVE",
            "moved": True,
            "verified": verified,
            "verification_status": "VERIFIED" if verified else "PARTIAL",
            "requested": {"x": tx, "y": ty},
            "window": updated.to_dict(automation_allowed=True),
        }

    def resize_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        width: int,
        height: int,
    ) -> dict[str, Any]:
        """Resize an authorized non-minimized window to validated dimensions and verify."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        self._assert_window_manipulable(info)
        if info.is_minimized:
            raise CompanionOperationError(
                f"Window handle {info.hwnd} is minimized; call desktop.restore_window before resizing",
                error_code="DESKTOP_WINDOW_MINIMIZED",
                status_code=409,
            )

        bounds = self._virtual_screen_bounds()
        tw, th = int(width), int(height)
        if (
            tw < _MIN_WINDOW_DIM_PX
            or th < _MIN_WINDOW_DIM_PX
            or tw > bounds["width"]
            or th > bounds["height"]
        ):
            raise CompanionOperationError(
                (
                    f"Target dimensions ({tw}x{th}) outside valid bounds "
                    f"[{_MIN_WINDOW_DIM_PX}..{bounds['width']}] x [{_MIN_WINDOW_DIM_PX}..{bounds['height']}]"
                ),
                error_code="DESKTOP_INVALID_WINDOW_GEOMETRY",
                status_code=400,
            )

        user32 = ctypes.WinDLL("user32", use_last_error=True)
        if info.is_maximized:
            user32.ShowWindow(info.hwnd, _SW_RESTORE)
            time.sleep(0.06)

        ctypes.set_last_error(0)
        ok = bool(
            user32.SetWindowPos(
                info.hwnd,
                0,
                0,
                0,
                tw,
                th,
                _SWP_NOMOVE | _SWP_NOZORDER | _SWP_NOACTIVATE,
            )
        )
        if not ok:
            err = ctypes.get_last_error()
            raise CompanionOperationError(
                f"Win32 SetWindowPos resize failed for hwnd={info.hwnd} (error={err})",
                error_code="DESKTOP_WINDOW_RESIZE_FAILED",
                status_code=500,
            )

        time.sleep(0.08)
        updated = _read_window_info(info.hwnd)
        if updated is None:
            return {
                "tier": "NATIVE",
                "resized": False,
                "verified": False,
                "verification_status": "UNCERTAIN",
                "requested": {"width": tw, "height": th},
                "window": info.to_dict(automation_allowed=True),
            }
        dw = abs(int(updated.rect["width"]) - tw)
        dh = abs(int(updated.rect["height"]) - th)
        verified = dw <= _GEOMETRY_TOLERANCE_PX and dh <= _GEOMETRY_TOLERANCE_PX
        return {
            "tier": "NATIVE",
            "resized": True,
            "verified": verified,
            "verification_status": "VERIFIED" if verified else "PARTIAL",
            "requested": {"width": tw, "height": th},
            "window": updated.to_dict(automation_allowed=True),
        }

    def close_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        wait_timeout_seconds: float = 3.0,
    ) -> dict[str, Any]:
        """Safely request graceful close (WM_CLOSE) on an authorized window."""
        info = self.resolve_authorized_window(tenant_id=tenant_id, user_id=user_id, hwnd=hwnd)
        user32 = ctypes.windll.user32
        user32.PostMessageW(info.hwnd, _WM_CLOSE, 0, 0)
        deadline = time.monotonic() + max(0.3, min(float(wait_timeout_seconds), 10.0))
        closed = False
        while time.monotonic() < deadline:
            if not user32.IsWindow(info.hwnd):
                closed = True
                break
            time.sleep(0.1)
        if closed:
            with self._owner_lock:
                self._owned_hwnds.pop(info.hwnd, None)
        return {
            "tier": "NATIVE",
            "hwnd": info.hwnd,
            "title": info.title,
            "process_name": info.process_name,
            "close_requested": True,
            "closed": closed,
        }
