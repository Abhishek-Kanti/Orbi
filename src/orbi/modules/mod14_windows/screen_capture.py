"""MOD-14: Governed Windows desktop, window, and region screenshots with owner-scoped artifact store.

Security and context-hygiene guarantees:
- Kill-switch enforced before every capture and artifact retrieval.
- Full image bytes and base64 payloads are NEVER returned in normal LLM tool outputs.
- Captured PNGs are stored as bounded, TTL-expiring artifacts bound strictly to ``(tenant_id, user_id)``.
- Cross-tenant and cross-user artifact retrieval is rejected fail-closed (HTTP 403).
- Window capture enforces full NativeWindowsController authorization (allowlist, sensitive-window
  denylist, ownership, accessibility), rejects minimized/hidden/cloaked windows explicitly, and
  NEVER silently falls back to an unrelated desktop screenshot.
"""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wintypes
import hashlib
import io
import tempfile
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from orbi.modules.mod14_windows.native_win32 import NativeWindowInfo, NativeWindowsController
from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
    KillSwitchState,
)
from orbi.modules.mod14_windows.vision_engine import _enable_dpi_awareness

DEFAULT_SCREEN_ARTIFACT_TTL_SECONDS = 300.0
DEFAULT_SCREEN_MAX_ARTIFACTS = 64
_MAX_DESKTOP_WIDTH = 7680
_MAX_DESKTOP_HEIGHT = 4320
_MAX_REGION_WIDTH = 4096
_MAX_REGION_HEIGHT = 4096
_MAX_REGION_PIXELS = 16_777_216
_MIN_CAPTURE_DIM = 16
_MAX_IMAGE_BYTES = 10 * 1024 * 1024

_PW_RENDERFULLCONTENT = 0x00000002
_BI_RGB = 0
_DIB_RGB_COLORS = 0
_MONITORINFOF_PRIMARY = 0x00000001


class _MONITORINFOEXW(ctypes.Structure):
    _fields_ = [
        ("cbSize", wintypes.DWORD),
        ("rcMonitor", wintypes.RECT),
        ("rcWork", wintypes.RECT),
        ("dwFlags", wintypes.DWORD),
        ("szDevice", wintypes.WCHAR * 32),
    ]


class _BITMAPINFOHEADER(ctypes.Structure):
    _fields_ = [
        ("biSize", wintypes.DWORD),
        ("biWidth", wintypes.LONG),
        ("biHeight", wintypes.LONG),
        ("biPlanes", wintypes.WORD),
        ("biBitCount", wintypes.WORD),
        ("biCompression", wintypes.DWORD),
        ("biSizeImage", wintypes.DWORD),
        ("biXPelsPerMeter", wintypes.LONG),
        ("biYPelsPerMeter", wintypes.LONG),
        ("biClrUsed", wintypes.DWORD),
        ("biClrImportant", wintypes.DWORD),
    ]


class _BITMAPINFO(ctypes.Structure):
    _fields_ = [
        ("bmiHeader", _BITMAPINFOHEADER),
        ("bmiColors", wintypes.DWORD * 3),
    ]


@dataclass(frozen=True)
class _ScreenArtifactRecord:
    artifact_id: str
    tenant_id: UUID
    user_id: UUID
    capture_kind: str
    content_type: str
    width: int
    height: int
    bytes_size: int
    sha256: str
    captured_at_utc: datetime
    expires_at_utc: datetime
    expires_at_mono: float
    file_path: Path
    source_metadata: dict[str, Any]

    def to_artifact_ref(self) -> dict[str, Any]:
        return {
            "artifact_id": self.artifact_id,
            "retrieval_path": f"/v1/screen/artifacts/{self.artifact_id}",
            "capture_kind": self.capture_kind,
            "content_type": self.content_type,
            "width": self.width,
            "height": self.height,
            "bytes_size": self.bytes_size,
            "sha256": self.sha256,
            "captured_at": self.captured_at_utc.isoformat(),
            "expires_at": self.expires_at_utc.isoformat(),
        }


def _enumerate_win32_monitors() -> list[dict[str, Any]]:
    """Query Win32 display monitors with device names, primary flag, and work areas."""
    user32 = ctypes.windll.user32
    monitors: list[dict[str, Any]] = []
    enum_proc = ctypes.WINFUNCTYPE(
        wintypes.BOOL,
        wintypes.HMONITOR,
        wintypes.HDC,
        ctypes.POINTER(wintypes.RECT),
        wintypes.LPARAM,
    )

    def _cb(hmon: int, _hdc: int, _lprect: Any, _lparam: int) -> bool:
        mi = _MONITORINFOEXW()
        mi.cbSize = ctypes.sizeof(_MONITORINFOEXW)
        if user32.GetMonitorInfoW(hmon, ctypes.byref(mi)):
            r = mi.rcMonitor
            w = mi.rcWork
            monitors.append(
                {
                    "device_name": str(mi.szDevice or ""),
                    "is_primary": bool(mi.dwFlags & _MONITORINFOF_PRIMARY),
                    "rect": {
                        "left": int(r.left),
                        "top": int(r.top),
                        "right": int(r.right),
                        "bottom": int(r.bottom),
                        "width": max(0, int(r.right - r.left)),
                        "height": max(0, int(r.bottom - r.top)),
                    },
                    "work_area": {
                        "left": int(w.left),
                        "top": int(w.top),
                        "right": int(w.right),
                        "bottom": int(w.bottom),
                        "width": max(0, int(w.right - w.left)),
                        "height": max(0, int(w.bottom - w.top)),
                    },
                }
            )
        return True

    user32.EnumDisplayMonitors(0, 0, enum_proc(_cb), 0)
    return monitors


def _capture_hwnd_via_print_window(hwnd: int, width: int, height: int) -> bytes | None:
    """Capture a specific window directly using Win32 ``PrintWindow(..., PW_RENDERFULLCONTENT)``."""
    from PIL import Image

    if width < _MIN_CAPTURE_DIM or height < _MIN_CAPTURE_DIM:
        return None
    user32 = ctypes.windll.user32
    gdi32 = ctypes.windll.gdi32

    hwnd_dc = user32.GetWindowDC(int(hwnd))
    if not hwnd_dc:
        return None
    mem_dc = 0
    hbmp = 0
    old_obj = 0
    try:
        mem_dc = gdi32.CreateCompatibleDC(hwnd_dc)
        if not mem_dc:
            return None
        hbmp = gdi32.CreateCompatibleBitmap(hwnd_dc, int(width), int(height))
        if not hbmp:
            return None
        old_obj = gdi32.SelectObject(mem_dc, hbmp)

        ok = bool(user32.PrintWindow(int(hwnd), mem_dc, _PW_RENDERFULLCONTENT))
        if not ok:
            ok = bool(user32.PrintWindow(int(hwnd), mem_dc, 0))
        if not ok:
            return None

        bmi = _BITMAPINFO()
        bmi.bmiHeader.biSize = ctypes.sizeof(_BITMAPINFOHEADER)
        bmi.bmiHeader.biWidth = int(width)
        bmi.bmiHeader.biHeight = -int(height)  # top-down DIB
        bmi.bmiHeader.biPlanes = 1
        bmi.bmiHeader.biBitCount = 32
        bmi.bmiHeader.biCompression = _BI_RGB

        buf_size = int(width) * int(height) * 4
        raw_buf = ctypes.create_string_buffer(buf_size)
        lines = int(
            gdi32.GetDIBits(
                mem_dc,
                hbmp,
                0,
                int(height),
                raw_buf,
                ctypes.byref(bmi),
                _DIB_RGB_COLORS,
            )
        )
        if lines != int(height):
            return None

        img = Image.frombuffer("RGB", (int(width), int(height)), raw_buf.raw, "raw", "BGRX", 0, 1)
        # Reject completely empty black bitmaps from apps that refuse PrintWindow rendering.
        if img.getbbox() is None:
            return None
        out = io.BytesIO()
        img.save(out, format="PNG")
        return out.getvalue()
    except Exception:
        return None
    finally:
        if old_obj and mem_dc:
            gdi32.SelectObject(mem_dc, old_obj)
        if hbmp:
            gdi32.DeleteObject(hbmp)
        if mem_dc:
            gdi32.DeleteDC(mem_dc)
        if hwnd_dc:
            user32.ReleaseDC(int(hwnd), hwnd_dc)


class WindowsScreenCaptureEngine:
    """Governed screenshot engine with bounded, TTL-expiring, owner-scoped PNG artifact store."""

    def __init__(
        self,
        *,
        native: NativeWindowsController,
        kill_switch: KillSwitchState,
        artifact_dir: str | Path | None = None,
        artifact_ttl_seconds: float = DEFAULT_SCREEN_ARTIFACT_TTL_SECONDS,
        max_artifacts: int = DEFAULT_SCREEN_MAX_ARTIFACTS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        _enable_dpi_awareness()
        self._native = native
        self._kill_switch = kill_switch
        self._ttl_seconds = max(1.0, float(artifact_ttl_seconds))
        self._max_artifacts = max(1, int(max_artifacts))
        self._clock = clock
        self._lock = threading.Lock()
        self._artifacts: OrderedDict[str, _ScreenArtifactRecord] = OrderedDict()
        self._owns_temp_dir = artifact_dir is None
        if artifact_dir is not None:
            self._artifact_dir = Path(artifact_dir).expanduser().resolve()
            self._artifact_dir.mkdir(parents=True, exist_ok=True)
        else:
            self._artifact_dir = Path(tempfile.mkdtemp(prefix="orbi_screen_artifacts_")).resolve()

    @property
    def artifact_dir(self) -> Path:
        return self._artifact_dir

    def _unlink_quietly(self, path: Path) -> None:
        try:
            if path.exists():
                path.unlink()
        except OSError:
            pass

    def cleanup_expired(self) -> int:
        """Remove expired artifacts from index and disk."""
        now_mono = self._clock()
        removed = 0
        with self._lock:
            expired_ids = [
                aid
                for aid, rec in self._artifacts.items()
                if now_mono >= rec.expires_at_mono
            ]
            for aid in expired_ids:
                rec = self._artifacts.pop(aid, None)
                if rec is not None:
                    self._unlink_quietly(rec.file_path)
                    removed += 1
        return removed

    def close(self) -> None:
        """Delete all retained temporary artifacts on shutdown."""
        with self._lock:
            for rec in self._artifacts.values():
                self._unlink_quietly(rec.file_path)
            self._artifacts.clear()
        if self._owns_temp_dir:
            try:
                if self._artifact_dir.exists():
                    for leftover in self._artifact_dir.iterdir():
                        self._unlink_quietly(leftover)
                    self._artifact_dir.rmdir()
            except OSError:
                pass

    def _store_artifact(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        capture_kind: str,
        png_bytes: bytes,
        width: int,
        height: int,
        source_metadata: dict[str, Any],
    ) -> _ScreenArtifactRecord:
        self.cleanup_expired()
        if len(png_bytes) > _MAX_IMAGE_BYTES:
            raise CompanionOperationError(
                f"Captured screenshot ({len(png_bytes)} bytes) exceeds maximum artifact size ({_MAX_IMAGE_BYTES} bytes)",
                error_code="SCREEN_CAPTURE_TOO_LARGE",
                status_code=413,
            )

        artifact_id = f"scr-{uuid4().hex[:16]}"
        digest = hashlib.sha256(png_bytes).hexdigest()
        now_mono = self._clock()
        now_utc = datetime.now(timezone.utc)
        expires_utc = now_utc + timedelta(seconds=self._ttl_seconds)

        self._artifact_dir.mkdir(parents=True, exist_ok=True)
        fname = f"{tenant_id.hex[:8]}_{user_id.hex[:8]}_{artifact_id}.png"
        out_path = (self._artifact_dir / fname).resolve()
        if self._artifact_dir not in out_path.parents:
            raise CompanionSecurityError(
                "Resolved artifact path escaped artifact directory",
                error_code="SCREEN_ARTIFACT_PATH_INVALID",
                status_code=500,
            )
        out_path.write_bytes(png_bytes)

        rec = _ScreenArtifactRecord(
            artifact_id=artifact_id,
            tenant_id=tenant_id,
            user_id=user_id,
            capture_kind=capture_kind,
            content_type="image/png",
            width=int(width),
            height=int(height),
            bytes_size=len(png_bytes),
            sha256=digest,
            captured_at_utc=now_utc,
            expires_at_utc=expires_utc,
            expires_at_mono=now_mono + self._ttl_seconds,
            file_path=out_path,
            source_metadata=dict(source_metadata),
        )
        with self._lock:
            self._artifacts[artifact_id] = rec
            while len(self._artifacts) > self._max_artifacts:
                _, oldest = self._artifacts.popitem(last=False)
                self._unlink_quietly(oldest.file_path)
        return rec

    def retrieve_artifact(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        artifact_id: str,
    ) -> tuple[bytes, dict[str, Any]]:
        """Authenticate owner, enforce TTL, and return raw PNG bytes + metadata."""
        self._kill_switch.assert_not_engaged()
        self.cleanup_expired()
        cleaned_id = str(artifact_id or "").strip()
        if not cleaned_id:
            raise CompanionOperationError(
                "artifact_id is required",
                error_code="SCREEN_ARTIFACT_NOT_FOUND",
                status_code=404,
            )

        with self._lock:
            rec = self._artifacts.get(cleaned_id)
        if rec is None:
            raise CompanionOperationError(
                f"Screenshot artifact {cleaned_id!r} not found or expired",
                error_code="SCREEN_ARTIFACT_NOT_FOUND",
                status_code=404,
            )
        if rec.tenant_id != tenant_id or rec.user_id != user_id:
            raise CompanionSecurityError(
                "Access denied: screenshot artifact belongs to another tenant or user",
                error_code="SCREEN_ARTIFACT_FORBIDDEN",
                status_code=403,
            )
        if not rec.file_path.is_file():
            with self._lock:
                self._artifacts.pop(cleaned_id, None)
            raise CompanionOperationError(
                f"Screenshot artifact {cleaned_id!r} backing file is no longer available",
                error_code="SCREEN_ARTIFACT_NOT_FOUND",
                status_code=404,
            )
        data = rec.file_path.read_bytes()
        if hashlib.sha256(data).hexdigest() != rec.sha256:
            raise CompanionOperationError(
                f"Screenshot artifact {cleaned_id!r} integrity check failed",
                error_code="SCREEN_ARTIFACT_CORRUPTED",
                status_code=500,
            )
        return data, rec.to_artifact_ref()

    def get_monitors(self) -> dict[str, Any]:
        """Enumerate physical display monitors and virtual desktop bounds."""
        self._kill_switch.assert_not_engaged()
        import mss

        win32_mons = _enumerate_win32_monitors()
        with mss.MSS() as sct:
            raw_mons = list(sct.monitors)
        if not raw_mons:
            raise CompanionOperationError(
                "No display monitors are currently available",
                error_code="SCREEN_NO_MONITORS",
                status_code=503,
            )
        virt = raw_mons[0]
        virtual_screen = {
            "left": int(virt["left"]),
            "top": int(virt["top"]),
            "right": int(virt["left"]) + int(virt["width"]),
            "bottom": int(virt["top"]) + int(virt["height"]),
            "width": int(virt["width"]),
            "height": int(virt["height"]),
        }

        win32_by_origin = {
            (m["rect"]["left"], m["rect"]["top"], m["rect"]["width"], m["rect"]["height"]): m
            for m in win32_mons
        }
        physical: list[dict[str, Any]] = []
        for idx, mon in enumerate(raw_mons[1:], start=1):
            rect = {
                "left": int(mon["left"]),
                "top": int(mon["top"]),
                "right": int(mon["left"]) + int(mon["width"]),
                "bottom": int(mon["top"]) + int(mon["height"]),
                "width": int(mon["width"]),
                "height": int(mon["height"]),
            }
            matched = win32_by_origin.get((rect["left"], rect["top"], rect["width"], rect["height"]))
            physical.append(
                {
                    "monitor_index": idx,
                    "device_name": matched["device_name"] if matched else f"DISPLAY{idx}",
                    "is_primary": bool(matched["is_primary"]) if matched else (idx == 1),
                    "rect": rect,
                    "work_area": matched["work_area"] if matched else dict(rect),
                }
            )
        return {
            "tier": "SCREEN",
            "monitors": physical,
            "monitor_count": len(physical),
            "virtual_screen": virtual_screen,
        }

    def capture_desktop(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        monitor_index: int | None = None,
    ) -> dict[str, Any]:
        """Capture a specific monitor (1..N) or full virtual desktop (0) into an owner-scoped artifact."""
        self._kill_switch.assert_not_engaged()
        import mss
        from PIL import Image

        mon_info = self.get_monitors()
        monitors = mon_info["monitors"]
        if not monitors:
            raise CompanionOperationError(
                "No display monitors are currently available for desktop capture",
                error_code="SCREEN_NO_MONITORS",
                status_code=503,
            )

        if monitor_index is None:
            primary = next((m for m in monitors if m["is_primary"]), monitors[0])
            chosen_idx = int(primary["monitor_index"])
        else:
            chosen_idx = int(monitor_index)

        if chosen_idx < 0 or chosen_idx > len(monitors):
            raise CompanionOperationError(
                f"Monitor index {chosen_idx} is unavailable or disconnected (available: 0 for virtual desktop, or 1..{len(monitors)})",
                error_code="SCREEN_MONITOR_NOT_FOUND",
                status_code=404,
            )

        if chosen_idx == 0:
            target_rect = dict(mon_info["virtual_screen"])
            monitor_meta: dict[str, Any] = {
                "monitor_index": 0,
                "device_name": "VIRTUAL_DESKTOP",
                "is_primary": False,
                "rect": target_rect,
            }
        else:
            monitor_meta = dict(monitors[chosen_idx - 1])
            target_rect = dict(monitor_meta["rect"])

        if target_rect["width"] < _MIN_CAPTURE_DIM or target_rect["height"] < _MIN_CAPTURE_DIM:
            raise CompanionOperationError(
                f"Monitor {chosen_idx} has invalid dimensions ({target_rect['width']}x{target_rect['height']})",
                error_code="SCREEN_CAPTURE_FAILED",
                status_code=409,
            )
        if target_rect["width"] > _MAX_DESKTOP_WIDTH or target_rect["height"] > _MAX_DESKTOP_HEIGHT:
            raise CompanionOperationError(
                f"Monitor {chosen_idx} dimensions ({target_rect['width']}x{target_rect['height']}) exceed capture ceiling ({_MAX_DESKTOP_WIDTH}x{_MAX_DESKTOP_HEIGHT})",
                error_code="SCREEN_CAPTURE_TOO_LARGE",
                status_code=400,
            )

        try:
            with mss.MSS() as sct:
                raw = sct.grab(
                    {
                        "left": target_rect["left"],
                        "top": target_rect["top"],
                        "width": target_rect["width"],
                        "height": target_rect["height"],
                    }
                )
                img = Image.frombytes("RGB", raw.size, raw.bgra, "raw", "BGRX")
        except Exception as exc:
            raise CompanionOperationError(
                f"Desktop screenshot capture failed: {type(exc).__name__}",
                error_code="SCREEN_CAPTURE_FAILED",
                status_code=500,
            ) from exc

        buf = io.BytesIO()
        img.save(buf, format="PNG")
        rec = self._store_artifact(
            tenant_id=tenant_id,
            user_id=user_id,
            capture_kind="desktop",
            png_bytes=buf.getvalue(),
            width=int(img.width),
            height=int(img.height),
            source_metadata={"monitor": monitor_meta},
        )
        return {
            "tier": "SCREEN",
            "capture_kind": "desktop",
            "monitor": monitor_meta,
            "artifact": rec.to_artifact_ref(),
        }

    def capture_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
    ) -> dict[str, Any]:
        """Capture an authorized visible window specifically (never an unrelated desktop image)."""
        self._kill_switch.assert_not_engaged()
        win_info: NativeWindowInfo = self._native.resolve_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=hwnd,
        )
        if win_info.is_minimized:
            raise CompanionOperationError(
                f"Window handle {win_info.hwnd} ({win_info.title!r}) is minimized; restore it before capturing",
                error_code="SCREEN_WINDOW_MINIMIZED",
                status_code=409,
            )
        if not win_info.is_visible or win_info.is_cloaked:
            raise CompanionOperationError(
                f"Window handle {win_info.hwnd} ({win_info.title!r}) is {win_info.window_state} and cannot be captured",
                error_code="SCREEN_WINDOW_NOT_VISIBLE",
                status_code=409,
            )

        rect = win_info.rect
        w = int(rect["width"])
        h = int(rect["height"])
        if w < _MIN_CAPTURE_DIM or h < _MIN_CAPTURE_DIM:
            raise CompanionOperationError(
                f"Window handle {win_info.hwnd} has invalid dimensions ({w}x{h})",
                error_code="SCREEN_WINDOW_NOT_VISIBLE",
                status_code=409,
            )
        if w > _MAX_DESKTOP_WIDTH or h > _MAX_DESKTOP_HEIGHT:
            raise CompanionOperationError(
                f"Window handle {win_info.hwnd} dimensions ({w}x{h}) exceed capture ceiling",
                error_code="SCREEN_CAPTURE_TOO_LARGE",
                status_code=400,
            )

        capture_method = "print_window"
        png_bytes = _capture_hwnd_via_print_window(win_info.hwnd, w, h)
        img_w, img_h = w, h

        if png_bytes is None:
            # Strict fallback: ONLY allow mss window-rect grab when the target window is verified
            # foreground both before AND after grab so an unrelated desktop image is NEVER returned.
            import mss
            from PIL import Image

            if not win_info.is_foreground:
                raise CompanionOperationError(
                    (
                        f"Direct PrintWindow capture failed for hwnd={win_info.hwnd} ({win_info.title!r}) "
                        "and window is not foreground; refusing to capture potentially occluded desktop pixels"
                    ),
                    error_code="SCREEN_WINDOW_CAPTURE_FAILED",
                    status_code=409,
                )
            with mss.MSS() as sct:
                virt = sct.monitors[0]
                cap_left = max(int(virt["left"]), int(rect["left"]))
                cap_top = max(int(virt["top"]), int(rect["top"]))
                cap_right = min(int(virt["left"]) + int(virt["width"]), int(rect["right"]))
                cap_bottom = min(int(virt["top"]) + int(virt["height"]), int(rect["bottom"]))
                cw = cap_right - cap_left
                ch = cap_bottom - cap_top
                if cw < _MIN_CAPTURE_DIM or ch < _MIN_CAPTURE_DIM:
                    raise CompanionOperationError(
                        f"Window handle {win_info.hwnd} is outside visible screen bounds",
                        error_code="SCREEN_WINDOW_NOT_VISIBLE",
                        status_code=409,
                    )
                raw = sct.grab({"left": cap_left, "top": cap_top, "width": cw, "height": ch})
                post = self._native.resolve_authorized_window(
                    tenant_id=tenant_id, user_id=user_id, hwnd=win_info.hwnd
                )
                if not post.is_foreground or post.pid != win_info.pid or post.is_minimized:
                    raise CompanionOperationError(
                        f"Target window hwnd={win_info.hwnd} lost foreground or changed during capture",
                        error_code="SCREEN_WINDOW_CAPTURE_FAILED",
                        status_code=409,
                    )
                img = Image.frombytes("RGB", raw.size, raw.bgra, "raw", "BGRX")
                buf = io.BytesIO()
                img.save(buf, format="PNG")
                png_bytes = buf.getvalue()
                img_w, img_h = int(img.width), int(img.height)
                capture_method = "foreground_mss_crop"

        rec = self._store_artifact(
            tenant_id=tenant_id,
            user_id=user_id,
            capture_kind="window",
            png_bytes=png_bytes,
            width=img_w,
            height=img_h,
            source_metadata={"hwnd": win_info.hwnd, "process_name": win_info.process_name},
        )
        return {
            "tier": "SCREEN",
            "capture_kind": "window",
            "capture_method": capture_method,
            "window": win_info.to_dict(automation_allowed=True),
            "artifact": rec.to_artifact_ref(),
        }

    def capture_region(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        left: int,
        top: int,
        width: int,
        height: int,
    ) -> dict[str, Any]:
        """Capture a strictly validated screen region within virtual desktop bounds."""
        self._kill_switch.assert_not_engaged()
        import mss
        from PIL import Image

        rl, rt, rw, rh = int(left), int(top), int(width), int(height)
        if rw < _MIN_CAPTURE_DIM or rh < _MIN_CAPTURE_DIM:
            raise CompanionOperationError(
                f"Region dimensions ({rw}x{rh}) must be at least {_MIN_CAPTURE_DIM}x{_MIN_CAPTURE_DIM}",
                error_code="SCREEN_INVALID_REGION",
                status_code=400,
            )
        if rw > _MAX_REGION_WIDTH or rh > _MAX_REGION_HEIGHT or (rw * rh) > _MAX_REGION_PIXELS:
            raise CompanionOperationError(
                f"Region dimensions ({rw}x{rh}) exceed maximum allowed bounds ({_MAX_REGION_WIDTH}x{_MAX_REGION_HEIGHT})",
                error_code="SCREEN_INVALID_REGION",
                status_code=400,
            )

        mon_info = self.get_monitors()
        virt = mon_info["virtual_screen"]
        if (
            rl < virt["left"]
            or rt < virt["top"]
            or (rl + rw) > virt["right"]
            or (rt + rh) > virt["bottom"]
        ):
            raise CompanionOperationError(
                (
                    f"Region ({rl},{rt},{rw}x{rh}) falls outside virtual screen bounds "
                    f"[{virt['left']}..{virt['right']}, {virt['top']}..{virt['bottom']}]"
                ),
                error_code="SCREEN_INVALID_REGION",
                status_code=400,
            )

        try:
            with mss.MSS() as sct:
                raw = sct.grab({"left": rl, "top": rt, "width": rw, "height": rh})
                img = Image.frombytes("RGB", raw.size, raw.bgra, "raw", "BGRX")
        except Exception as exc:
            raise CompanionOperationError(
                f"Screen region capture failed: {type(exc).__name__}",
                error_code="SCREEN_CAPTURE_FAILED",
                status_code=500,
            ) from exc

        buf = io.BytesIO()
        img.save(buf, format="PNG")
        region_meta = {
            "left": rl,
            "top": rt,
            "right": rl + rw,
            "bottom": rt + rh,
            "width": rw,
            "height": rh,
        }
        rec = self._store_artifact(
            tenant_id=tenant_id,
            user_id=user_id,
            capture_kind="region",
            png_bytes=buf.getvalue(),
            width=int(img.width),
            height=int(img.height),
            source_metadata={"region": region_meta},
        )
        return {
            "tier": "SCREEN",
            "capture_kind": "region",
            "region": region_meta,
            "artifact": rec.to_artifact_ref(),
        }
