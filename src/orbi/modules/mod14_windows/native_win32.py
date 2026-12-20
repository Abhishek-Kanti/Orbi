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
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    KillSwitchState,
)

_WM_CLOSE = 0x0010
_SW_SHOW = 5
_SW_RESTORE = 9
_VK_MENU = 0x12
_KEYEVENTF_KEYUP = 0x0002
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000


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

    def to_dict(self) -> dict[str, Any]:
        return {
            "hwnd": self.hwnd,
            "pid": self.pid,
            "title": self.title,
            "class_name": self.class_name,
            "process_name": self.process_name,
            "rect": dict(self.rect),
            "is_foreground": self.is_foreground,
            "is_minimized": self.is_minimized,
            "is_enabled": self.is_enabled,
        }


def _query_process_image_path(pid: int) -> tuple[str, str]:
    """Return ``(process_name, full_exe_path)`` using Win32 ``QueryFullProcessImageNameW``."""
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
    if not handle:
        return ("", "")
    try:
        buf_len = wintypes.DWORD(1024)
        buf = ctypes.create_unicode_buffer(buf_len.value)
        ok = kernel32.QueryFullProcessImageNameW(handle, 0, buf, ctypes.byref(buf_len))
        if not ok:
            return ("", "")
        full_path = buf.value
        return (Path(full_path).name.lower(), full_path)
    finally:
        kernel32.CloseHandle(handle)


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
    proc_name, exe_path = _query_process_image_path(pid) if pid else ("", "")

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
        is_minimized=bool(user32.IsIconic(hwnd)),
        is_enabled=bool(user32.IsWindowEnabled(hwnd)),
    )


def enumerate_visible_top_level_windows() -> list[NativeWindowInfo]:
    """Enumerate all currently visible top-level Win32 windows."""
    user32 = ctypes.windll.user32
    fg = int(user32.GetForegroundWindow())
    hwnds: list[int] = []

    enum_proc_type = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

    def _callback(hwnd: int, _lparam: int) -> bool:
        if user32.IsWindowVisible(hwnd):
            hwnds.append(int(hwnd))
        return True

    user32.EnumWindows(enum_proc_type(_callback), 0)

    results: list[NativeWindowInfo] = []
    for hwnd in hwnds:
        info = _read_window_info(hwnd, foreground_hwnd=fg)
        if info is not None and (info.title or info.process_name):
            results.append(info)
    return results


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
        self._policy.assert_window_authorized(
            process_name=info.process_name,
            title=info.title,
            executable_path=info.executable_path,
        )
        return info

    def list_windows(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        app_name: str | None = None,
        title_contains: str | None = None,
    ) -> dict[str, Any]:
        """Enumerate visible top-level windows permitted by the allowlist, denylist, and ownership."""
        self._kill_switch.assert_not_engaged()
        filter_proc = Path(app_name).name.strip().lower() if app_name and app_name.strip() else None
        if filter_proc and not filter_proc.endswith(".exe"):
            filter_proc = f"{filter_proc}.exe"
        filter_title = (title_contains or "").strip().lower() or None

        visible = enumerate_visible_top_level_windows()
        allowed_windows: list[dict[str, Any]] = []
        filtered_out_count = 0
        for info in visible:
            is_sens, _ = self._policy.is_sensitive_window(
                process_name=info.process_name,
                title=info.title,
            )
            if is_sens or not self._policy.is_process_allowed(
                process_name=info.process_name,
                executable_path=info.executable_path,
            ):
                filtered_out_count += 1
                continue
            with self._owner_lock:
                owner = self._owned_hwnds.get(info.hwnd) or self._owned_pids.get(info.pid)
                if owner is not None and owner != (tenant_id, user_id):
                    filtered_out_count += 1
                    continue
            if filter_proc and info.process_name != filter_proc:
                continue
            if filter_title and filter_title not in info.title.lower():
                continue
            allowed_windows.append(info.to_dict())

        return {
            "tier": "NATIVE",
            "windows": allowed_windows[:50],
            "count": len(allowed_windows),
            "filtered_out_count": filtered_out_count,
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
            "window": info.to_dict(),
        }

    def launch_app(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        app_name: str,
        file_path: str | None = None,
        extra_args: list[str] | None = None,
        wait_timeout_seconds: float = 8.0,
    ) -> dict[str, Any]:
        """Launch an allowlisted application (shell=False) and wait for its main window."""
        self._kill_switch.assert_not_engaged()
        exe_key, argv, validated_file = self._policy.resolve_launch_command(
            app_name=app_name,
            file_path=file_path,
            extra_args=extra_args or (),
        )

        before_windows = enumerate_visible_top_level_windows()
        before_hwnds = {w.hwnd for w in before_windows}
        before_titles = {w.hwnd: w.title for w in before_windows}
        cwd = str(validated_file.parent) if validated_file is not None else None
        launch_started = time.monotonic()
        proc = subprocess.Popen(argv, shell=False, cwd=cwd)
        with self._owner_lock:
            self._owned_pids[int(proc.pid)] = (tenant_id, user_id)

        deadline = launch_started + max(1.0, min(float(wait_timeout_seconds), 20.0))
        found: NativeWindowInfo | None = None
        while time.monotonic() < deadline:
            self._kill_switch.assert_not_engaged()
            current_windows = enumerate_visible_top_level_windows()
            # 1. Prefer exact PID match first.
            for win in current_windows:
                if win.pid == proc.pid and win.title:
                    found = win
                    break
            if found is not None:
                break
            # 2. Windows 11 Store-backed apps (e.g. modern Notepad.exe) may spawn a new host window/PID.
            for win in current_windows:
                if win.hwnd not in before_hwnds and win.process_name == exe_key and win.title:
                    found = win
                    break
            if found is not None:
                break
            # 3. Single-instance tabbed apps (e.g. already-running Windows 11 Notepad):
            # the launcher stub hands off a new tab to the existing host window and exits.
            # Strictly enforce ownership + policy before ever reusing an existing window.
            existing_candidates: list[NativeWindowInfo] = []
            for win in current_windows:
                if win.hwnd not in before_hwnds or win.process_name != exe_key or not win.title:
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
                    break
                if proc.poll() is not None and (time.monotonic() - launch_started) >= 0.4:
                    fg_matches = [win for win in existing_candidates if win.is_foreground]
                    found = fg_matches[0] if fg_matches else existing_candidates[0]
                    break
            time.sleep(0.15)

        if found is None:
            raise CompanionOperationError(
                f"Launched {exe_key!r} (pid={proc.pid}) but no visible window appeared within timeout",
                error_code="DESKTOP_LAUNCH_WINDOW_TIMEOUT",
                status_code=504,
                retryable=True,
            )

        self.assert_window_ownership(info=found, tenant_id=tenant_id, user_id=user_id)
        self._policy.assert_window_authorized(
            process_name=found.process_name,
            title=found.title,
            executable_path=found.executable_path,
        )
        self.register_owned_window(
            hwnd=found.hwnd,
            pid=found.pid,
            tenant_id=tenant_id,
            user_id=user_id,
        )
        return {
            "tier": "NATIVE",
            "launched": True,
            "launched_pid": int(proc.pid),
            "window": found.to_dict(),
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
            "window": updated.to_dict(),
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
