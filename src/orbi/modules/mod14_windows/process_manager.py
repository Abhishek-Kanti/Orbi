"""MOD-14: Governed Windows process inspection, metrics, waiting, and safe termination.

Uses native Win32 APIs (Toolhelp32, OpenProcess, QueryFullProcessImageNameW, GetProcessTimes,
GetProcessMemoryInfo, WM_CLOSE, TerminateProcess) with zero shell subprocess execution.

Security guarantees:
- Kill-switch enforced before every operation.
- Distinguishes inaccessible processes (ERROR_ACCESS_DENIED) from non-existent/exited PIDs.
- Protects critical Windows OS, security, shell, credential, and Companion/ancestor processes.
- Defeats PID-reuse races by binding process identity to ``(pid, create_time_filetime, process_name)``
  and revalidating on the live OS handle immediately prior to termination.
- Graceful termination attempted first; forced termination requires explicit ``force=True``,
  ``confirm_force=True``, and exact ``expected_create_time_filetime`` identity binding.
"""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wintypes
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from orbi.modules.mod14_windows.native_win32 import NativeWindowsController
from orbi.modules.mod14_windows.security import (
    COMMON_APP_REGISTRY,
    HARD_DENIED_PROCESSES,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    KillSwitchState,
    normalize_app_key,
)

_TH32CS_SNAPPROCESS = 0x00000002
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_PROCESS_TERMINATE = 0x0001
_SYNCHRONIZE = 0x00100000
_STILL_ACTIVE = 259
_WAIT_OBJECT_0 = 0x00000000
_WM_CLOSE = 0x0010
_ERROR_ACCESS_DENIED = 5
_ERROR_INVALID_PARAMETER = 87

# Windows FILETIME epoch offset relative to Unix epoch (100ns ticks between 1601-01-01 and 1970-01-01).
_FILETIME_UNIX_EPOCH_TICKS = 116444736000000000

_MAX_LIST_LIMIT = 100
_DEFAULT_LIST_LIMIT = 40
_MAX_FIND_LIMIT = 50
_MAX_WAIT_TIMEOUT_SECONDS = 20.0
_MIN_POLL_INTERVAL_MS = 50
_MAX_POLL_INTERVAL_MS = 1000
_MAX_SAMPLE_INTERVAL_MS = 2000

# Critical Windows OS, security, desktop shell, and infrastructure processes that must NEVER be terminated.
PROTECTED_SYSTEM_PROCESSES: frozenset[str] = frozenset(
    {
        "system",
        "system idle process",
        "registry",
        "memory compression",
        "smss.exe",
        "csrss.exe",
        "wininit.exe",
        "services.exe",
        "lsass.exe",
        "lsaiso.exe",
        "lsm.exe",
        "winlogon.exe",
        "svchost.exe",
        "dwm.exe",
        "fontdrvhost.exe",
        "sihost.exe",
        "explorer.exe",
        "msmpeng.exe",
        "nissrv.exe",
        "mpdefendercoreservice.exe",
        "securityhealthservice.exe",
        "securityhealthsystray.exe",
        "sgrmbroker.exe",
        "audiodg.exe",
        "spoolsv.exe",
        "searchindexer.exe",
        "runtimebroker.exe",
        "taskhostw.exe",
        "ctfmon.exe",
        "conhost.exe",
        "dllhost.exe",
        "applicationframehost.exe",
        "textinputhost.exe",
        "shellexperiencehost.exe",
        "startmenuexperiencehost.exe",
        "smartscreen.exe",
        "werfault.exe",
        "trustedinstaller.exe",
        "tiworker.exe",
    }
) | HARD_DENIED_PROCESSES


class _PROCESSENTRY32W(ctypes.Structure):
    _fields_ = [
        ("dwSize", wintypes.DWORD),
        ("cntUsage", wintypes.DWORD),
        ("th32ProcessID", wintypes.DWORD),
        ("th32DefaultHeapID", ctypes.c_size_t),
        ("th32ModuleID", wintypes.DWORD),
        ("cntThreads", wintypes.DWORD),
        ("th32ParentProcessID", wintypes.DWORD),
        ("pcPriClassBase", wintypes.LONG),
        ("dwFlags", wintypes.DWORD),
        ("szExeFile", wintypes.WCHAR * 260),
    ]


class _PROCESS_MEMORY_COUNTERS_EX(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("PageFaultCount", wintypes.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
        ("PrivateUsage", ctypes.c_size_t),
    ]


def _filetime_to_int(ft: wintypes.FILETIME) -> int:
    return (int(ft.dwHighDateTime) << 32) | int(ft.dwLowDateTime)


def _normalize_filetime_str(value: str | int | None) -> str | None:
    """Normalize a 64-bit Windows FILETIME to an exact decimal string (RFC 8785 / JSON safe)."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise CompanionOperationError(
            "expected_create_time_filetime must be a positive decimal FILETIME string",
            error_code="PROCESS_INVALID_CREATE_TIME",
            status_code=400,
        )
    cleaned = str(value).strip()
    if not cleaned or not cleaned.isdigit() or len(cleaned) > 22 or int(cleaned) <= 0:
        raise CompanionOperationError(
            "expected_create_time_filetime must be a positive decimal FILETIME string",
            error_code="PROCESS_INVALID_CREATE_TIME",
            status_code=400,
        )
    return cleaned


def _filetime_to_iso_utc(ft_int: int) -> str | None:
    if ft_int <= _FILETIME_UNIX_EPOCH_TICKS:
        return None
    unix_secs = (ft_int - _FILETIME_UNIX_EPOCH_TICKS) / 10_000_000.0
    try:
        return datetime.fromtimestamp(unix_secs, tz=timezone.utc).isoformat()
    except (OSError, OverflowError, ValueError):
        return None


def _snapshot_process_table() -> dict[int, dict[str, Any]]:
    """Capture a single-shot Win32 Toolhelp32 process table keyed by PID."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    kernel32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    kernel32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
    kernel32.Process32FirstW.restype = wintypes.BOOL
    kernel32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
    kernel32.Process32NextW.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL

    ctypes.set_last_error(0)
    snap = kernel32.CreateToolhelp32Snapshot(_TH32CS_SNAPPROCESS, 0)
    if not snap or snap == _INVALID_HANDLE_VALUE:
        err = ctypes.get_last_error()
        raise CompanionOperationError(
            f"Win32 CreateToolhelp32Snapshot failed (error={err})",
            error_code="PROCESS_ENUMERATION_FAILED",
            status_code=500,
            retryable=True,
        )

    table: dict[int, dict[str, Any]] = {}
    try:
        entry = _PROCESSENTRY32W()
        entry.dwSize = ctypes.sizeof(_PROCESSENTRY32W)
        if kernel32.Process32FirstW(snap, ctypes.byref(entry)):
            while True:
                pid = int(entry.th32ProcessID)
                table[pid] = {
                    "pid": pid,
                    "parent_pid": int(entry.th32ParentProcessID),
                    "process_name": str(entry.szExeFile or "").strip().lower(),
                    "thread_count": int(entry.cntThreads),
                }
                if not kernel32.Process32NextW(snap, ctypes.byref(entry)):
                    break
    finally:
        kernel32.CloseHandle(snap)
    return table


def _query_handle_metadata(handle: int) -> dict[str, Any]:
    """Read image path, process times, exit code, and memory counters from an open Win32 handle."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    psapi = ctypes.WinDLL("psapi", use_last_error=True)

    exe_path = ""
    buf_len = wintypes.DWORD(1024)
    buf = ctypes.create_unicode_buffer(buf_len.value)
    if kernel32.QueryFullProcessImageNameW(handle, 0, buf, ctypes.byref(buf_len)):
        exe_path = buf.value

    exit_code = wintypes.DWORD(0)
    status = "running"
    if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
        if int(exit_code.value) != _STILL_ACTIVE:
            status = "exited"

    creation = wintypes.FILETIME()
    exit_ft = wintypes.FILETIME()
    kernel_ft = wintypes.FILETIME()
    user_ft = wintypes.FILETIME()
    create_ft_int: int | None = None
    started_at: str | None = None
    cpu_kernel_s: float | None = None
    cpu_user_s: float | None = None
    cpu_total_s: float | None = None
    if kernel32.GetProcessTimes(
        handle,
        ctypes.byref(creation),
        ctypes.byref(exit_ft),
        ctypes.byref(kernel_ft),
        ctypes.byref(user_ft),
    ):
        create_ft_int = _filetime_to_int(creation)
        started_at = _filetime_to_iso_utc(create_ft_int)
        cpu_kernel_s = round(_filetime_to_int(kernel_ft) / 10_000_000.0, 4)
        cpu_user_s = round(_filetime_to_int(user_ft) / 10_000_000.0, 4)
        cpu_total_s = round(cpu_kernel_s + cpu_user_s, 4)

    mem = _PROCESS_MEMORY_COUNTERS_EX()
    mem.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS_EX)
    ws_bytes: int | None = None
    peak_ws_bytes: int | None = None
    priv_bytes: int | None = None
    if psapi.GetProcessMemoryInfo(handle, ctypes.byref(mem), mem.cb):
        ws_bytes = int(mem.WorkingSetSize)
        peak_ws_bytes = int(mem.PeakWorkingSetSize)
        priv_bytes = int(mem.PrivateUsage)

    return {
        "executable_path": exe_path,
        "status": status,
        "create_time_filetime": str(create_ft_int) if create_ft_int is not None else None,
        "started_at": started_at,
        "cpu_kernel_seconds": cpu_kernel_s,
        "cpu_user_seconds": cpu_user_s,
        "cpu_total_seconds": cpu_total_s,
        "memory_working_set_bytes": ws_bytes,
        "memory_peak_working_set_bytes": peak_ws_bytes,
        "memory_private_bytes": priv_bytes,
    }


def _enumerate_top_level_hwnds_for_pid(pid: int) -> list[int]:
    """Return all top-level Win32 HWNDs belonging to ``pid`` (for graceful WM_CLOSE)."""
    user32 = ctypes.windll.user32
    matched: list[int] = []
    enum_proc_type = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

    def _cb(hwnd: int, _lparam: int) -> bool:
        wpid = wintypes.DWORD(0)
        user32.GetWindowThreadProcessId(hwnd, ctypes.byref(wpid))
        if int(wpid.value) == int(pid):
            matched.append(int(hwnd))
        return True

    user32.EnumWindows(enum_proc_type(_cb), 0)
    return matched


class WindowsProcessManager:
    """Governed Windows process inspection, metrics, waiting, and safe termination controller."""

    def __init__(
        self,
        *,
        policy: CompanionPolicy,
        kill_switch: KillSwitchState,
        native: NativeWindowsController,
    ) -> None:
        self._policy = policy
        self._kill_switch = kill_switch
        self._native = native
        self._self_pid = os.getpid()

    def _protected_pids(self, table: dict[int, dict[str, Any]]) -> set[int]:
        """Return PIDs that must never be terminated: System/Idle, Companion itself, and its ancestors."""
        protected: set[int] = {0, 4, self._self_pid}
        cur = self._self_pid
        for _ in range(16):
            row = table.get(cur)
            if row is None:
                break
            ppid = int(row.get("parent_pid") or 0)
            if not ppid or ppid in protected:
                break
            protected.add(ppid)
            cur = ppid
        return protected

    def _is_protected_process(
        self,
        *,
        pid: int,
        process_name: str,
        protected_pids: set[int],
    ) -> tuple[bool, str | None]:
        if pid in protected_pids:
            if pid == self._self_pid:
                return True, "Windows Companion process itself is protected"
            if pid <= 4:
                return True, "Windows kernel/system process is protected"
            return True, "Windows Companion ancestor process is protected"
        norm_name = Path(process_name or "").name.strip().lower()
        if norm_name in PROTECTED_SYSTEM_PROCESSES:
            return True, f"Critical or hard-denied process {norm_name!r} is protected"
        return False, None

    def _is_owned_by_caller(self, *, pid: int, tenant_id: UUID, user_id: UUID) -> tuple[bool, bool]:
        """Return ``(owned_by_caller, owned_by_other)`` from NativeWindowsController ownership table."""
        with self._native._owner_lock:
            owner = self._native._owned_pids.get(int(pid))
        if owner is None:
            return False, False
        return (owner == (tenant_id, user_id), owner != (tenant_id, user_id))

    def _enrich_process_row(
        self,
        row: dict[str, Any],
        *,
        tenant_id: UUID,
        user_id: UUID,
        protected_pids: set[int],
        include_metrics: bool = True,
    ) -> dict[str, Any]:
        pid = int(row["pid"])
        proc_name = str(row.get("process_name") or "").lower()
        is_prot, prot_reason = self._is_protected_process(
            pid=pid, process_name=proc_name, protected_pids=protected_pids
        )
        owned_by_me, owned_by_other = self._is_owned_by_caller(
            pid=pid, tenant_id=tenant_id, user_id=user_id
        )

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        ctypes.set_last_error(0)
        handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        accessible = False
        inaccessible_reason: str | None = None
        meta: dict[str, Any] = {}
        if handle:
            try:
                meta = _query_handle_metadata(handle)
                accessible = True
                if not proc_name and meta.get("executable_path"):
                    proc_name = Path(str(meta["executable_path"])).name.lower()
            finally:
                kernel32.CloseHandle(handle)
        else:
            err = ctypes.get_last_error()
            if err == _ERROR_ACCESS_DENIED:
                inaccessible_reason = "PROCESS_ACCESS_DENIED"
            elif err == _ERROR_INVALID_PARAMETER:
                inaccessible_reason = "PROCESS_EXITED"
            else:
                inaccessible_reason = f"PROCESS_OPEN_FAILED_{err}"

        exe_path = str(meta.get("executable_path") or "")
        automation_allowed = bool(
            accessible
            and not is_prot
            and not owned_by_other
            and (
                owned_by_me
                or self._policy.is_process_allowed(
                    process_name=proc_name,
                    executable_path=exe_path or None,
                )
            )
        )

        record: dict[str, Any] = {
            "pid": pid,
            "parent_pid": int(row.get("parent_pid") or 0),
            "process_name": proc_name,
            "executable_path": exe_path,
            "status": str(meta.get("status") or ("exited" if inaccessible_reason == "PROCESS_EXITED" else "running")),
            "accessible": accessible,
            "thread_count": int(row.get("thread_count") or 0),
            "started_at": meta.get("started_at"),
            "create_time_filetime": meta.get("create_time_filetime"),
            "protected": is_prot,
            "automation_allowed": automation_allowed,
        }
        if inaccessible_reason is not None:
            record["inaccessible_reason"] = inaccessible_reason
        if prot_reason is not None:
            record["protected_reason"] = prot_reason
        if include_metrics:
            record["memory_working_set_bytes"] = meta.get("memory_working_set_bytes")
            record["memory_private_bytes"] = meta.get("memory_private_bytes")
            record["cpu_total_seconds"] = meta.get("cpu_total_seconds")
        return record

    def list_processes(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        name_contains: str | None = None,
        status: str | None = None,
        offset: int = 0,
        limit: int = _DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        """Enumerate running Windows processes with bounded pagination and accessibility classification."""
        self._kill_switch.assert_not_engaged()
        bounded_limit = max(1, min(int(limit), _MAX_LIST_LIMIT))
        bounded_offset = max(0, int(offset))
        name_filter = (name_contains or "").strip().lower() or None
        status_filter = (status or "").strip().lower() or None

        table = _snapshot_process_table()
        protected_pids = self._protected_pids(table)

        matched_rows: list[dict[str, Any]] = []
        for pid in sorted(table.keys()):
            row = table[pid]
            if pid == 0:
                continue
            _, owned_by_other = self._is_owned_by_caller(
                pid=pid, tenant_id=tenant_id, user_id=user_id
            )
            if owned_by_other:
                continue
            if name_filter and name_filter not in str(row["process_name"]).lower():
                continue
            matched_rows.append(row)

        total_matched = len(matched_rows)
        page_rows = matched_rows[bounded_offset : bounded_offset + bounded_limit]

        items: list[dict[str, Any]] = []
        accessible_count = 0
        inaccessible_count = 0
        for row in page_rows:
            rec = self._enrich_process_row(
                row,
                tenant_id=tenant_id,
                user_id=user_id,
                protected_pids=protected_pids,
                include_metrics=True,
            )
            if status_filter and rec["status"] != status_filter:
                continue
            if rec["accessible"]:
                accessible_count += 1
            else:
                inaccessible_count += 1
            items.append(rec)

        has_more = (bounded_offset + bounded_limit) < total_matched
        return {
            "tier": "PROCESS",
            "processes": items,
            "count": len(items),
            "total_matched": total_matched,
            "offset": bounded_offset,
            "limit": bounded_limit,
            "has_more": has_more,
            "next_offset": (bounded_offset + bounded_limit) if has_more else None,
            "accessible_count": accessible_count,
            "inaccessible_count": inaccessible_count,
            "enumeration_complete": True,
        }

    def inspect_process(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        pid: int,
    ) -> dict[str, Any]:
        """Inspect a single process by PID, distinguishing non-existent from inaccessible."""
        self._kill_switch.assert_not_engaged()
        target_pid = int(pid)
        if target_pid <= 0:
            raise CompanionOperationError(
                "pid must be a positive integer",
                error_code="PROCESS_INVALID_PID",
                status_code=400,
            )

        table = _snapshot_process_table()
        row = table.get(target_pid)
        if row is None:
            raise CompanionOperationError(
                f"Process pid={target_pid} does not exist or has already exited",
                error_code="PROCESS_NOT_FOUND",
                status_code=404,
            )

        _, owned_by_other = self._is_owned_by_caller(
            pid=target_pid, tenant_id=tenant_id, user_id=user_id
        )
        if owned_by_other:
            raise CompanionSecurityError(
                f"Access denied: process pid={target_pid} belongs to another tenant or user session",
                error_code="PROCESS_SESSION_FORBIDDEN",
                status_code=403,
            )

        protected_pids = self._protected_pids(table)
        rec = self._enrich_process_row(
            row,
            tenant_id=tenant_id,
            user_id=user_id,
            protected_pids=protected_pids,
            include_metrics=True,
        )
        hwnds = _enumerate_top_level_hwnds_for_pid(target_pid)
        rec["window_count"] = len(hwnds)
        return {
            "tier": "PROCESS",
            "process": rec,
        }

    def _name_match_candidates(self, query: str) -> tuple[str, set[str]]:
        cleaned = str(query or "").strip().lower()
        canonical = normalize_app_key(cleaned)
        candidates: set[str] = {cleaned}
        if cleaned and not cleaned.endswith(".exe"):
            candidates.add(f"{cleaned}.exe")
        if canonical:
            candidates.add(canonical)
            spec = COMMON_APP_REGISTRY.get(canonical)
            if spec is not None:
                candidates.update(spec.all_runtime_processes)
        return cleaned, candidates

    def find_by_name(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        name: str,
        match_mode: str = "contains",
        limit: int = 25,
    ) -> dict[str, Any]:
        """Find running processes by name or common app alias (exact or substring)."""
        self._kill_switch.assert_not_engaged()
        cleaned_query = str(name or "").strip()
        if not cleaned_query:
            raise CompanionOperationError(
                "name must not be empty",
                error_code="PROCESS_INVALID_QUERY",
                status_code=400,
            )
        mode = str(match_mode or "contains").strip().lower()
        if mode not in ("contains", "exact"):
            raise CompanionOperationError(
                f"Unsupported match_mode {match_mode!r}; expected 'contains' or 'exact'",
                error_code="PROCESS_INVALID_QUERY",
                status_code=400,
            )
        bounded_limit = max(1, min(int(limit), _MAX_FIND_LIMIT))
        raw_lower, candidates = self._name_match_candidates(cleaned_query)

        table = _snapshot_process_table()
        protected_pids = self._protected_pids(table)

        matches: list[dict[str, Any]] = []
        for pid in sorted(table.keys()):
            if pid == 0:
                continue
            _, owned_by_other = self._is_owned_by_caller(
                pid=pid, tenant_id=tenant_id, user_id=user_id
            )
            if owned_by_other:
                continue
            row = table[pid]
            pname = str(row["process_name"]).lower()
            if mode == "exact":
                is_match = pname in candidates
            else:
                is_match = (
                    pname in candidates
                    or raw_lower in pname
                    or any(c.removesuffix(".exe") in pname for c in candidates if len(c.removesuffix(".exe")) >= 3)
                )
            if is_match:
                matches.append(row)

        total_matched = len(matches)
        items = [
            self._enrich_process_row(
                r,
                tenant_id=tenant_id,
                user_id=user_id,
                protected_pids=protected_pids,
                include_metrics=True,
            )
            for r in matches[:bounded_limit]
        ]
        return {
            "tier": "PROCESS",
            "query": cleaned_query,
            "match_mode": mode,
            "processes": items,
            "count": len(items),
            "total_matched": total_matched,
            "truncated": total_matched > bounded_limit,
        }

    def get_metrics(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        pid: int,
        sample_interval_ms: int = 200,
    ) -> dict[str, Any]:
        """Retrieve memory and CPU metrics (explicitly labeled instantaneous vs interval-sampled)."""
        self._kill_switch.assert_not_engaged()
        target_pid = int(pid)
        if target_pid <= 0:
            raise CompanionOperationError(
                "pid must be a positive integer",
                error_code="PROCESS_INVALID_PID",
                status_code=400,
            )
        interval_ms = max(0, min(int(sample_interval_ms), _MAX_SAMPLE_INTERVAL_MS))

        table = _snapshot_process_table()
        row = table.get(target_pid)
        if row is None:
            raise CompanionOperationError(
                f"Process pid={target_pid} does not exist or has already exited",
                error_code="PROCESS_NOT_FOUND",
                status_code=404,
            )

        _, owned_by_other = self._is_owned_by_caller(
            pid=target_pid, tenant_id=tenant_id, user_id=user_id
        )
        if owned_by_other:
            raise CompanionSecurityError(
                f"Access denied: process pid={target_pid} belongs to another tenant or user session",
                error_code="PROCESS_SESSION_FORBIDDEN",
                status_code=403,
            )

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        ctypes.set_last_error(0)
        handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, target_pid)
        if not handle:
            err = ctypes.get_last_error()
            if err == _ERROR_ACCESS_DENIED:
                return {
                    "tier": "PROCESS",
                    "pid": target_pid,
                    "process_name": str(row["process_name"]).lower(),
                    "accessible": False,
                    "inaccessible_reason": "PROCESS_ACCESS_DENIED",
                    "cpu_measurement_mode": "unavailable",
                    "sample_interval_ms": interval_ms,
                    "metrics": {},
                }
            raise CompanionOperationError(
                f"Process pid={target_pid} exited or could not be opened (error={err})",
                error_code="PROCESS_NOT_FOUND" if err == _ERROR_INVALID_PARAMETER else "PROCESS_METRICS_FAILED",
                status_code=404 if err == _ERROR_INVALID_PARAMETER else 500,
            )

        try:
            m1 = _query_handle_metadata(handle)
            t1 = time.monotonic()
            cpu_percent: float | None = None
            mode = "cumulative_instantaneous"
            final_meta = m1

            if interval_ms > 0 and m1.get("cpu_total_seconds") is not None:
                time.sleep(interval_ms / 1000.0)
                self._kill_switch.assert_not_engaged()
                m2 = _query_handle_metadata(handle)
                t2 = time.monotonic()
                dt = max(0.001, t2 - t1)
                if m2.get("cpu_total_seconds") is not None:
                    d_cpu = max(0.0, float(m2["cpu_total_seconds"]) - float(m1["cpu_total_seconds"]))
                    cpu_count = max(1, os.cpu_count() or 1)
                    cpu_percent = round((d_cpu / (dt * cpu_count)) * 100.0, 2)
                    mode = "interval_sampled"
                    final_meta = m2

            return {
                "tier": "PROCESS",
                "pid": target_pid,
                "process_name": str(row["process_name"]).lower(),
                "accessible": True,
                "status": final_meta.get("status", "running"),
                "cpu_measurement_mode": mode,
                "sample_interval_ms": interval_ms,
                "logical_cpu_count": max(1, os.cpu_count() or 1),
                "metrics": {
                    "cpu_percent": cpu_percent,
                    "cpu_user_seconds": final_meta.get("cpu_user_seconds"),
                    "cpu_kernel_seconds": final_meta.get("cpu_kernel_seconds"),
                    "cpu_total_seconds": final_meta.get("cpu_total_seconds"),
                    "memory_working_set_bytes": final_meta.get("memory_working_set_bytes"),
                    "memory_peak_working_set_bytes": final_meta.get("memory_peak_working_set_bytes"),
                    "memory_private_bytes": final_meta.get("memory_private_bytes"),
                    "thread_count": int(row.get("thread_count") or 0),
                },
            }
        finally:
            kernel32.CloseHandle(handle)

    def wait_for_process(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        condition: str,
        pid: int | None = None,
        process_name: str | None = None,
        expected_create_time_filetime: str | int | None = None,
        timeout_seconds: float = 10.0,
        poll_interval_ms: int = 150,
    ) -> dict[str, Any]:
        """Bounded poll waiting for a process to ``appear`` or ``exit``."""
        self._kill_switch.assert_not_engaged()
        cond = str(condition or "").strip().lower()
        if cond not in ("appear", "exit"):
            raise CompanionOperationError(
                f"Unsupported wait condition {condition!r}; expected 'appear' or 'exit'",
                error_code="PROCESS_INVALID_WAIT_CONDITION",
                status_code=400,
            )
        if pid is None and not (process_name and process_name.strip()):
            raise CompanionOperationError(
                "Either pid or process_name is required for process.wait",
                error_code="PROCESS_INVALID_QUERY",
                status_code=400,
            )
        bounded_timeout = max(0.2, min(float(timeout_seconds), _MAX_WAIT_TIMEOUT_SECONDS))
        bounded_poll_s = max(_MIN_POLL_INTERVAL_MS, min(int(poll_interval_ms), _MAX_POLL_INTERVAL_MS)) / 1000.0
        target_pid = int(pid) if pid is not None else None
        exp_ct = _normalize_filetime_str(expected_create_time_filetime)
        candidates: set[str] = set()
        if process_name and process_name.strip():
            _, candidates = self._name_match_candidates(process_name)

        started = time.monotonic()
        deadline = started + bounded_timeout
        while True:
            self._kill_switch.assert_not_engaged()
            table = _snapshot_process_table()
            protected_pids = self._protected_pids(table)
            matched_rec: dict[str, Any] | None = None

            if target_pid is not None:
                row = table.get(target_pid)
                if row is not None:
                    _, owned_by_other = self._is_owned_by_caller(
                        pid=target_pid, tenant_id=tenant_id, user_id=user_id
                    )
                    if owned_by_other:
                        raise CompanionSecurityError(
                            f"Access denied: process pid={target_pid} belongs to another tenant or user session",
                            error_code="PROCESS_SESSION_FORBIDDEN",
                            status_code=403,
                        )
                    rec = self._enrich_process_row(
                        row,
                        tenant_id=tenant_id,
                        user_id=user_id,
                        protected_pids=protected_pids,
                        include_metrics=False,
                    )
                    # If create_time_filetime was bound and differs, the original PID exited and was reused!
                    if (
                        exp_ct is not None
                        and rec.get("create_time_filetime") is not None
                        and str(rec["create_time_filetime"]) != exp_ct
                    ):
                        matched_rec = None
                    elif rec["status"] != "exited":
                        matched_rec = rec
            else:
                for p in sorted(table.keys()):
                    row = table[p]
                    if str(row["process_name"]).lower() in candidates:
                        _, owned_by_other = self._is_owned_by_caller(
                            pid=p, tenant_id=tenant_id, user_id=user_id
                        )
                        if owned_by_other:
                            continue
                        matched_rec = self._enrich_process_row(
                            row,
                            tenant_id=tenant_id,
                            user_id=user_id,
                            protected_pids=protected_pids,
                            include_metrics=False,
                        )
                        break

            if cond == "appear" and matched_rec is not None:
                return {
                    "tier": "PROCESS",
                    "condition": cond,
                    "satisfied": True,
                    "timed_out": False,
                    "elapsed_ms": round((time.monotonic() - started) * 1000.0, 1),
                    "process": matched_rec,
                }
            if cond == "exit" and matched_rec is None:
                return {
                    "tier": "PROCESS",
                    "condition": cond,
                    "satisfied": True,
                    "timed_out": False,
                    "elapsed_ms": round((time.monotonic() - started) * 1000.0, 1),
                    "process": None,
                }

            now = time.monotonic()
            if now >= deadline:
                return {
                    "tier": "PROCESS",
                    "condition": cond,
                    "satisfied": False,
                    "timed_out": True,
                    "elapsed_ms": round((now - started) * 1000.0, 1),
                    "process": matched_rec,
                }
            time.sleep(min(bounded_poll_s, max(0.01, deadline - now)))

    def terminate_process(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        pid: int,
        expected_process_name: str,
        expected_create_time_filetime: str | int | None = None,
        force: bool = False,
        confirm_force: bool = False,
        graceful_timeout_seconds: float = 5.0,
    ) -> dict[str, Any]:
        """Safely terminate an authorized process with strict identity revalidation and PID-reuse fencing."""
        self._kill_switch.assert_not_engaged()
        target_pid = int(pid)
        if target_pid <= 0:
            raise CompanionOperationError(
                "pid must be a positive integer",
                error_code="PROCESS_INVALID_PID",
                status_code=400,
            )
        exp_name = Path(str(expected_process_name or "").strip()).name.lower()
        if not exp_name:
            raise CompanionOperationError(
                "expected_process_name is required to prevent accidental termination",
                error_code="PROCESS_IDENTITY_REQUIRED",
                status_code=400,
            )
        if not exp_name.endswith(".exe"):
            exp_name = f"{exp_name}.exe"
        exp_ct = _normalize_filetime_str(expected_create_time_filetime)

        if force:
            if not confirm_force:
                raise CompanionSecurityError(
                    "Forced termination requires explicit confirm_force=True",
                    error_code="PROCESS_FORCE_CONFIRMATION_REQUIRED",
                    status_code=403,
                )
            if exp_ct is None:
                raise CompanionSecurityError(
                    "Forced termination requires expected_create_time_filetime to prevent PID-reuse kills",
                    error_code="PROCESS_CREATE_TIME_REQUIRED_FOR_FORCE",
                    status_code=403,
                )

        table = _snapshot_process_table()
        protected_pids = self._protected_pids(table)
        row = table.get(target_pid)
        if row is None:
            raise CompanionOperationError(
                f"Process pid={target_pid} does not exist or has already exited",
                error_code="PROCESS_NOT_FOUND",
                status_code=404,
            )

        owned_by_me, owned_by_other = self._is_owned_by_caller(
            pid=target_pid, tenant_id=tenant_id, user_id=user_id
        )
        if owned_by_other:
            raise CompanionSecurityError(
                f"Access denied: process pid={target_pid} belongs to another tenant or user session",
                error_code="PROCESS_SESSION_FORBIDDEN",
                status_code=403,
            )

        live_name = str(row["process_name"]).lower()
        is_prot, prot_reason = self._is_protected_process(
            pid=target_pid, process_name=live_name, protected_pids=protected_pids
        )
        if is_prot:
            raise CompanionSecurityError(
                f"Refusing to terminate protected process {live_name!r} (pid={target_pid}): {prot_reason}",
                error_code="PROCESS_PROTECTED_DENIED",
                status_code=403,
            )

        if live_name != exp_name:
            raise CompanionSecurityError(
                f"Process identity mismatch for pid={target_pid}: expected {exp_name!r}, found {live_name!r}",
                error_code="PROCESS_IDENTITY_MISMATCH",
                status_code=409,
            )

        # Open a live OS handle BEFORE revalidating creation time, exe path, and authorization so
        # the OS guarantees the PID cannot be recycled to a different process while we hold the handle.
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        desired_access = _PROCESS_QUERY_LIMITED_INFORMATION | _SYNCHRONIZE
        if force:
            desired_access |= _PROCESS_TERMINATE

        ctypes.set_last_error(0)
        handle = kernel32.OpenProcess(desired_access, False, target_pid)
        if not handle:
            err = ctypes.get_last_error()
            if err == _ERROR_ACCESS_DENIED:
                raise CompanionSecurityError(
                    f"Permission denied opening process pid={target_pid} ({live_name!r}) for termination",
                    error_code="PROCESS_ACCESS_DENIED",
                    status_code=403,
                )
            raise CompanionOperationError(
                f"Process pid={target_pid} exited before termination (error={err})",
                error_code="PROCESS_NOT_FOUND",
                status_code=404,
            )

        try:
            live_meta = _query_handle_metadata(handle)
            if live_meta.get("status") == "exited":
                return {
                    "tier": "PROCESS",
                    "pid": target_pid,
                    "process_name": live_name,
                    "terminated": True,
                    "already_exited": True,
                    "method": "already_exited",
                    "force_used": False,
                }

            live_exe = str(live_meta.get("executable_path") or "")
            live_exe_name = Path(live_exe).name.lower() if live_exe else live_name
            if live_exe_name != exp_name:
                raise CompanionSecurityError(
                    f"Process executable identity mismatch for pid={target_pid}: expected {exp_name!r}, found {live_exe_name!r}",
                    error_code="PROCESS_IDENTITY_MISMATCH",
                    status_code=409,
                )

            live_ct = live_meta.get("create_time_filetime")
            if exp_ct is not None and (live_ct is None or str(live_ct) != exp_ct):
                raise CompanionSecurityError(
                    f"PID reuse detected for pid={target_pid}: process creation timestamp changed",
                    error_code="PROCESS_PID_REUSED",
                    status_code=409,
                )

            # Enforce strict allowlist/ownership authorization before ANY termination signal.
            if not owned_by_me and not self._policy.is_process_allowed(
                process_name=live_exe_name,
                executable_path=live_exe or None,
            ):
                raise CompanionSecurityError(
                    f"Process {live_exe_name!r} (pid={target_pid}) is neither session-owned nor in the companion allowlist",
                    error_code="PROCESS_NOT_AUTHORIZED",
                    status_code=403,
                )

            # Step 1: Attempt graceful termination first via WM_CLOSE on top-level windows.
            grace_s = max(0.5, min(float(graceful_timeout_seconds), 15.0))
            hwnds = _enumerate_top_level_hwnds_for_pid(target_pid)
            graceful_sent = False
            if hwnds:
                user32 = ctypes.windll.user32
                for h in hwnds:
                    user32.PostMessageW(h, _WM_CLOSE, 0, 0)
                graceful_sent = True
                wait_rc = int(kernel32.WaitForSingleObject(handle, int(grace_s * 1000)))
                if wait_rc == _WAIT_OBJECT_0:
                    return {
                        "tier": "PROCESS",
                        "pid": target_pid,
                        "process_name": live_exe_name,
                        "create_time_filetime": live_ct,
                        "terminated": True,
                        "already_exited": False,
                        "method": "graceful_wm_close",
                        "force_used": False,
                    }

            if not force:
                return {
                    "tier": "PROCESS",
                    "pid": target_pid,
                    "process_name": live_exe_name,
                    "create_time_filetime": live_ct,
                    "terminated": False,
                    "already_exited": False,
                    "method": "graceful_wm_close_timeout" if graceful_sent else "no_graceful_window_available",
                    "force_used": False,
                    "requires_force": True,
                }

            # Step 2: Explicit force termination on the already-validated OS handle (PID-reuse immune).
            self._kill_switch.assert_not_engaged()
            ctypes.set_last_error(0)
            ok = bool(kernel32.TerminateProcess(handle, 1))
            if not ok:
                err = ctypes.get_last_error()
                raise CompanionOperationError(
                    f"Win32 TerminateProcess failed for pid={target_pid} (error={err})",
                    error_code="PROCESS_TERMINATE_FAILED",
                    status_code=500,
                )
            wait_rc = int(kernel32.WaitForSingleObject(handle, 5000))
            terminated = wait_rc == _WAIT_OBJECT_0
            return {
                "tier": "PROCESS",
                "pid": target_pid,
                "process_name": live_exe_name,
                "create_time_filetime": live_ct,
                "terminated": terminated,
                "already_exited": False,
                "method": "forced_terminate_process",
                "force_used": True,
            }
        finally:
            kernel32.CloseHandle(handle)
