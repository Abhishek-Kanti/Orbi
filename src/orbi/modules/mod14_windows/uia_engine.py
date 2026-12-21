"""MOD-14 Tier 2: Windows UI Automation (UIA) engine via pywinauto on a dedicated STA thread."""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from orbi.logging_config import log_event
from orbi.modules.mod14_windows.native_win32 import NativeWindowsController
from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
    KillSwitchState,
)

_LOGGER = logging.getLogger("orbi.mod14_windows.uia")

_MAX_INSPECT_CONTROLS = 120
_MAX_READ_TEXT_CHARS = 2000
_MAX_SNAPSHOTS = 64
_SNAPSHOT_TTL_SECONDS = 300.0
_EDITABLE_CONTROL_TYPES: frozenset[str] = frozenset(
    {"Edit", "Document", "ComboBox", "Spinner"}
)
_SELECTABLE_ITEM_TYPES: frozenset[str] = frozenset(
    {"ListItem", "MenuItem", "TabItem", "TreeItem", "DataItem"}
)


@dataclass(frozen=True)
class _ControlFingerprint:
    ref_id: str
    runtime_id: tuple[int, ...]
    control_type: str
    automation_id: str
    name: str
    class_name: str
    is_password: bool
    enabled: bool
    visible: bool
    rect: dict[str, int]
    tree_index: int

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "ref_id": self.ref_id,
            "control_type": self.control_type,
            "name": self.name,
            "automation_id": self.automation_id,
            "class_name": self.class_name,
            "enabled": self.enabled,
            "visible": self.visible,
            "is_password": self.is_password,
            "rect": dict(self.rect),
        }


@dataclass
class _ControlSnapshot:
    snapshot_id: str
    tenant_id: UUID
    user_id: UUID
    hwnd: int
    pid: int
    process_name: str
    window_title: str
    created_at: float
    controls: dict[str, _ControlFingerprint]


def _extract_rect(wrapper: Any) -> dict[str, int]:
    try:
        r = wrapper.rectangle()
        left, top, right, bottom = int(r.left), int(r.top), int(r.right), int(r.bottom)
        return {
            "left": left,
            "top": top,
            "right": right,
            "bottom": bottom,
            "width": max(0, right - left),
            "height": max(0, bottom - top),
        }
    except Exception:
        return {"left": 0, "top": 0, "right": 0, "bottom": 0, "width": 0, "height": 0}


def _extract_runtime_id(wrapper: Any) -> tuple[int, ...]:
    try:
        rid = wrapper.element_info.runtime_id
        if rid:
            return tuple(int(x) for x in rid)
    except Exception:
        pass
    return ()


def _is_password_element(wrapper: Any) -> bool:
    try:
        raw_elem = getattr(wrapper.element_info, "element", None)
        if raw_elem is not None:
            return bool(raw_elem.CurrentIsPassword)
    except Exception:
        pass
    return False


def _safe_iface(wrapper: Any, attr_name: str) -> Any:
    """Safely retrieve a pywinauto UIA pattern interface, returning None if unsupported."""
    try:
        return getattr(wrapper, attr_name, None)
    except Exception:
        return None


def _escape_pywinauto_type_keys(text: str) -> str:
    """Escape pywinauto ``type_keys`` special syntax characters so text is typed literally."""
    out: list[str] = []
    for ch in text:
        if ch in ("{", "}", "+", "^", "%", "~", "(", ")"):
            out.append("{" + ch + "}")
        else:
            out.append(ch)
    return "".join(out)


def _normalize_control_text(text: str) -> str:
    """Normalize Win32/RichEdit line endings (``\\r\\n`` / ``\\r``) to ``\\n`` for verification."""
    return str(text or "").replace("\r\n", "\n").replace("\r", "\n")


def _verify_control_value_matches(expected: str, read_back: str) -> tuple[bool, str | None]:
    """Compare live read-back text against expected text (exact up to read cap, prefix beyond)."""
    exp_norm = _normalize_control_text(expected)
    rb_norm = _normalize_control_text(read_back)
    if len(exp_norm) <= _MAX_READ_TEXT_CHARS:
        if rb_norm == exp_norm:
            return True, None
        return (
            False,
            f"Control text mismatch after write (expected_length={len(exp_norm)}, read_back_length={len(rb_norm)})",
        )
    exp_prefix = exp_norm[:_MAX_READ_TEXT_CHARS]
    if rb_norm == exp_prefix:
        return True, None
    return (
        False,
        f"Control text prefix mismatch after write (expected_prefix_length={len(exp_prefix)}, read_back_length={len(rb_norm)})",
    )


def _has_keyboard_focus(wrapper: Any) -> bool | None:
    """Query UIA ``CurrentHasKeyboardFocus`` when exposed; returns ``None`` if unsupported."""
    try:
        raw_elem = getattr(wrapper.element_info, "element", None)
        if raw_elem is not None:
            return bool(raw_elem.CurrentHasKeyboardFocus)
    except Exception:
        pass
    return None


def _read_wrapper_text(wrapper: Any) -> str:
    """Safely extract accessible text/value from a UIA wrapper (never raw password)."""
    if _is_password_element(wrapper):
        raise CompanionSecurityError(
            "Access denied: reading password controls is forbidden",
            error_code="DESKTOP_SENSITIVE_CONTROL_DENIED",
            status_code=403,
        )
    # 1. ValuePattern (Edit, ComboBox, etc.)
    try:
        val_iface = _safe_iface(wrapper, "iface_value")
        if val_iface is not None:
            val = val_iface.CurrentValue
            if val is not None:
                return str(val)[:_MAX_READ_TEXT_CHARS]
    except Exception:
        pass
    # 2. TextPattern (Document / Win11 Notepad / RichEdit)
    try:
        txt_iface = _safe_iface(wrapper, "iface_text")
        if txt_iface is not None:
            doc_range = txt_iface.DocumentRange
            if doc_range is not None:
                txt = doc_range.GetText(_MAX_READ_TEXT_CHARS)
                if txt is not None:
                    return str(txt)[:_MAX_READ_TEXT_CHARS]
    except Exception:
        pass
    # 3. Legacy / window_text fallback
    try:
        wt = wrapper.window_text()
        if wt:
            return str(wt)[:_MAX_READ_TEXT_CHARS]
    except Exception:
        pass
    try:
        texts = wrapper.texts()
        if texts:
            joined = "\n".join(str(t) for t in texts if t is not None and str(t).strip())
            if joined:
                return joined[:_MAX_READ_TEXT_CHARS]
    except Exception:
        pass
    return ""


class WindowsUIAEngine:
    """Tier 2 UIA inspection and interaction engine running on a dedicated COM STA thread."""

    def __init__(
        self,
        *,
        native: NativeWindowsController,
        kill_switch: KillSwitchState,
        action_timeout_seconds: float = 10.0,
    ) -> None:
        self._native = native
        self._kill_switch = kill_switch
        self._action_timeout_seconds = max(1.0, float(action_timeout_seconds))

        self._lifecycle_lock = threading.Lock()
        self._queue: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None] | None = None
        self._thread: threading.Thread | None = None
        self._closed = False

        # Accessed exclusively on the dedicated UIA COM thread:
        self._snapshots: OrderedDict[str, _ControlSnapshot] = OrderedDict()
        self._latest_snapshot_by_owner_hwnd: dict[tuple[UUID, UUID, int], str] = {}

    def _ensure_worker_thread(self) -> queue.Queue[tuple[Callable[[], Any], Future[Any]] | None]:
        with self._lifecycle_lock:
            if self._closed:
                raise CompanionOperationError(
                    "Windows UIA engine has been shut down",
                    error_code="COMPANION_SHUTTING_DOWN",
                    status_code=503,
                )
            if self._queue is not None and self._thread is not None and self._thread.is_alive():
                return self._queue
            q: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None] = queue.Queue()
            self._queue = q
            self._thread = threading.Thread(
                target=self._worker_loop,
                args=(q,),
                name="orbi-mod14-uia",
                daemon=True,
            )
            self._thread.start()
            return q

    def _worker_loop(
        self,
        q: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None],
    ) -> None:
        com_initialized = False
        try:
            import comtypes

            comtypes.CoInitializeEx(comtypes.COINIT_MULTITHREADED)
            com_initialized = True
        except Exception:
            try:
                import comtypes

                comtypes.CoInitialize()
                com_initialized = True
            except Exception:
                pass
        try:
            while True:
                item = q.get()
                if item is None:
                    self._snapshots.clear()
                    self._latest_snapshot_by_owner_hwnd.clear()
                    return
                fn, fut = item
                try:
                    res = fn()
                except BaseException as exc:
                    fut.set_exception(exc)
                else:
                    fut.set_result(res)
        finally:
            if com_initialized:
                try:
                    import comtypes

                    comtypes.CoUninitialize()
                except Exception:
                    pass

    def _submit(self, fn: Callable[[], Any], *, timeout_seconds: float | None = None) -> Any:
        q = self._ensure_worker_thread()
        fut: Future[Any] = Future()
        q.put((fn, fut))
        wait_s = timeout_seconds if timeout_seconds is not None else self._action_timeout_seconds
        try:
            return fut.result(timeout=wait_s)
        except TimeoutError as exc:
            raise CompanionOperationError(
                f"Windows UIA operation timed out after {wait_s:.1f}s",
                error_code="DESKTOP_UIA_TIMEOUT",
                status_code=504,
                retryable=True,
            ) from exc

    def close(self) -> None:
        """Cleanly shut down the dedicated UIA COM thread."""
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            q = self._queue
            thread = self._thread
            self._queue = None
            self._thread = None
        if q is not None:
            q.put(None)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=10.0)

    def _prune_expired_snapshots_on_thread(self) -> None:
        now = time.monotonic()
        expired = [
            sid
            for sid, snap in self._snapshots.items()
            if (now - snap.created_at) >= _SNAPSHOT_TTL_SECONDS
        ]
        for sid in expired:
            self._snapshots.pop(sid, None)
        while len(self._snapshots) > _MAX_SNAPSHOTS:
            self._snapshots.popitem(last=False)

    def _get_uia_window_on_thread(self, hwnd: int) -> Any:
        from pywinauto import Desktop

        desktop = Desktop(backend="uia")
        win = desktop.window(handle=int(hwnd))
        if not win.exists(timeout=1.5):
            raise CompanionOperationError(
                f"UIA window handle {hwnd} no longer exists",
                error_code="DESKTOP_WINDOW_NOT_FOUND",
                status_code=404,
            )
        return win.wrapper_object()

    def _collect_descendants_on_thread(self, win_wrapper: Any, *, max_controls: int) -> list[Any]:
        try:
            descendants = list(win_wrapper.descendants())
        except Exception as exc:
            raise CompanionOperationError(
                f"Failed to inspect UIA descendants: {type(exc).__name__}",
                error_code="DESKTOP_UIA_INSPECT_FAILED",
                status_code=500,
            ) from exc
        return descendants[:max_controls]

    def inspect_controls(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
        max_controls: int = 80,
        control_type: str | None = None,
    ) -> dict[str, Any]:
        """Inspect accessible UIA controls in an authorized window and emit a fresh snapshot."""
        self._kill_switch.assert_not_engaged()
        bounded_max = max(1, min(int(max_controls), _MAX_INSPECT_CONTROLS))
        type_filter = (control_type or "").strip().lower() or None

        def _op() -> dict[str, Any]:
            self._kill_switch.assert_not_engaged()
            win_info = self._native.resolve_authorized_window(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
            )
            win_wrapper = self._get_uia_window_on_thread(win_info.hwnd)
            descendants = self._collect_descendants_on_thread(
                win_wrapper,
                max_controls=bounded_max * 2,
            )

            self._prune_expired_snapshots_on_thread()
            snapshot_id = f"snap-{uuid4().hex[:16]}"
            controls_map: dict[str, _ControlFingerprint] = {}
            public_controls: list[dict[str, Any]] = []

            for idx, elem in enumerate(descendants):
                if len(public_controls) >= bounded_max:
                    break
                try:
                    info = elem.element_info
                    ctype = str(getattr(info, "control_type", "") or "")
                    if type_filter and ctype.lower() != type_filter:
                        continue
                    name = str(getattr(info, "name", "") or "").strip()[:160]
                    auto_id = str(getattr(info, "automation_id", "") or "").strip()[:120]
                    cls_name = str(getattr(info, "class_name", "") or "").strip()[:120]
                    enabled = bool(getattr(info, "enabled", True))
                    visible = bool(getattr(info, "visible", True))
                    rect = _extract_rect(elem)
                    rid = _extract_runtime_id(elem)
                    is_pw = _is_password_element(elem)
                except Exception:
                    continue

                ref_id = f"ctrl_{len(public_controls) + 1:03d}"
                fp = _ControlFingerprint(
                    ref_id=ref_id,
                    runtime_id=rid,
                    control_type=ctype,
                    automation_id=auto_id,
                    name=name,
                    class_name=cls_name,
                    is_password=is_pw,
                    enabled=enabled,
                    visible=visible,
                    rect=rect,
                    tree_index=idx,
                )
                controls_map[ref_id] = fp
                public_controls.append(fp.to_public_dict())

            snap = _ControlSnapshot(
                snapshot_id=snapshot_id,
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=win_info.hwnd,
                pid=win_info.pid,
                process_name=win_info.process_name,
                window_title=win_info.title,
                created_at=time.monotonic(),
                controls=controls_map,
            )
            self._snapshots[snapshot_id] = snap
            self._latest_snapshot_by_owner_hwnd[(tenant_id, user_id, win_info.hwnd)] = snapshot_id

            return {
                "tier": "UIA",
                "snapshot_id": snapshot_id,
                "window": win_info.to_dict(),
                "controls": public_controls,
                "count": len(public_controls),
            }

        return self._submit(_op)

    def _resolve_control_on_thread(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> tuple[Any, Any, str]:
        """Resolve a live UIA control strictly inside the authorized window, rejecting stale/ambiguous refs."""
        self._kill_switch.assert_not_engaged()
        self._prune_expired_snapshots_on_thread()

        win_info = self._native.resolve_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=hwnd,
        )
        win_wrapper = self._get_uia_window_on_thread(win_info.hwnd)
        live_descendants = self._collect_descendants_on_thread(
            win_wrapper,
            max_controls=_MAX_INSPECT_CONTROLS * 3,
        )

        cleaned_ref = (ref_id or "").strip() or None
        cleaned_snap = (snapshot_id or "").strip() or None

        if cleaned_ref is not None:
            if cleaned_snap is None:
                raise CompanionOperationError(
                    "snapshot_id is required when referencing a control by ref_id",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            snap = self._snapshots.get(cleaned_snap)
            if snap is None:
                raise CompanionOperationError(
                    f"Control snapshot {cleaned_snap!r} is expired or unknown; call desktop.inspect_controls again",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            if snap.tenant_id != tenant_id or snap.user_id != user_id:
                raise CompanionSecurityError(
                    "Access denied: control snapshot belongs to another tenant or user",
                    error_code="DESKTOP_SESSION_FORBIDDEN",
                    status_code=403,
                )
            if snap.hwnd != win_info.hwnd or snap.pid != win_info.pid:
                raise CompanionOperationError(
                    "Control snapshot does not match target window handle or process",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            latest_sid = self._latest_snapshot_by_owner_hwnd.get((tenant_id, user_id, win_info.hwnd))
            if latest_sid is not None and latest_sid != cleaned_snap:
                raise CompanionOperationError(
                    f"Control snapshot {cleaned_snap!r} has been superseded by a newer UI snapshot",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            fp = snap.controls.get(cleaned_ref)
            if fp is None:
                raise CompanionOperationError(
                    f"Control reference {cleaned_ref!r} does not exist in snapshot {cleaned_snap!r}",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            if fp.is_password:
                raise CompanionSecurityError(
                    "Access denied: interacting with password controls is forbidden",
                    error_code="DESKTOP_SENSITIVE_CONTROL_DENIED",
                    status_code=403,
                )

            # Match by exact UIA runtime_id first (most reliable unique live handle).
            rid_matches: list[Any] = []
            if fp.runtime_id:
                for elem in live_descendants:
                    if _extract_runtime_id(elem) == fp.runtime_id:
                        rid_matches.append(elem)
            if len(rid_matches) == 1:
                chosen = rid_matches[0]
                if _is_password_element(chosen):
                    raise CompanionSecurityError(
                        "Access denied: target resolved to a password control",
                        error_code="DESKTOP_SENSITIVE_CONTROL_DENIED",
                        status_code=403,
                    )
                # Confirm control_type has not mutated out from under us.
                live_type = str(getattr(chosen.element_info, "control_type", "") or "")
                if fp.control_type and live_type and live_type != fp.control_type:
                    raise CompanionOperationError(
                        f"Control {cleaned_ref!r} changed type from {fp.control_type!r} to {live_type!r}; re-inspect required",
                        error_code="DESKTOP_STALE_CONTROL_REF",
                        status_code=409,
                    )
                return win_info, chosen, cleaned_ref

            # Structural fallback ONLY if unique (reject 0 as stale, >1 as ambiguous!).
            struct_matches: list[Any] = []
            for elem in live_descendants:
                try:
                    ei = elem.element_info
                    if (
                        str(getattr(ei, "control_type", "") or "") == fp.control_type
                        and str(getattr(ei, "automation_id", "") or "").strip() == fp.automation_id
                        and str(getattr(ei, "name", "") or "").strip() == fp.name
                        and str(getattr(ei, "class_name", "") or "").strip() == fp.class_name
                    ):
                        struct_matches.append(elem)
                except Exception:
                    continue

            if len(struct_matches) == 0:
                raise CompanionOperationError(
                    f"Control reference {cleaned_ref!r} is stale and no longer present in the live UI tree",
                    error_code="DESKTOP_STALE_CONTROL_REF",
                    status_code=409,
                )
            if len(struct_matches) > 1:
                raise CompanionOperationError(
                    f"STOP_INSUFFICIENT_CONFIDENCE: Control reference {cleaned_ref!r} matched {len(struct_matches)} live elements ambiguously",
                    error_code="DESKTOP_AMBIGUOUS_CONTROL_REF",
                    status_code=409,
                )
            chosen = struct_matches[0]
            if _is_password_element(chosen):
                raise CompanionSecurityError(
                    "Access denied: target resolved to a password control",
                    error_code="DESKTOP_SENSITIVE_CONTROL_DENIED",
                    status_code=403,
                )
            return win_info, chosen, cleaned_ref

        # Explicit UIA selector resolution (strictly requires unique match; rejects ambiguous >1).
        c_name = (control_name or "").strip() or None
        c_type = (control_type or "").strip() or None
        c_aid = (automation_id or "").strip() or None
        if not (c_name or c_type or c_aid):
            raise CompanionOperationError(
                "Must specify snapshot_id+ref_id or at least one UIA control selector (automation_id, control_name, control_type)",
                error_code="DESKTOP_INVALID_CONTROL_SELECTOR",
                status_code=400,
            )

        matches: list[Any] = []
        for elem in live_descendants:
            try:
                ei = elem.element_info
                if c_type and str(getattr(ei, "control_type", "") or "").lower() != c_type.lower():
                    continue
                if c_aid and str(getattr(ei, "automation_id", "") or "").strip() != c_aid:
                    continue
                if c_name and str(getattr(ei, "name", "") or "").strip().lower() != c_name.lower():
                    continue
                matches.append(elem)
            except Exception:
                continue

        if len(matches) == 0:
            raise CompanionOperationError(
                "No live UIA control matched the provided selector in the authorized window",
                error_code="DESKTOP_CONTROL_NOT_FOUND",
                status_code=404,
            )
        if len(matches) > 1:
            raise CompanionOperationError(
                f"STOP_INSUFFICIENT_CONFIDENCE: Selector matched {len(matches)} controls ambiguously; inspect controls and use a unique ref_id",
                error_code="DESKTOP_AMBIGUOUS_CONTROL_REF",
                status_code=409,
            )
        chosen = matches[0]
        if _is_password_element(chosen):
            raise CompanionSecurityError(
                "Access denied: target resolved to a password control",
                error_code="DESKTOP_SENSITIVE_CONTROL_DENIED",
                status_code=403,
            )
        label = c_aid or c_name or c_type or "selector"
        return win_info, chosen, f"selector:{label}"

    def click_control(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        """Click/invoke a uniquely resolved UIA control inside an authorized window."""
        self._kill_switch.assert_not_engaged()

        def _op() -> dict[str, Any]:
            win_info, target, target_ref = self._resolve_control_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            )
            if not bool(getattr(target.element_info, "enabled", True)):
                raise CompanionOperationError(
                    f"Target control {target_ref!r} is disabled",
                    error_code="DESKTOP_CONTROL_DISABLED",
                    status_code=409,
                )

            method_used = "invoke"
            try:
                inv = _safe_iface(target, "iface_invoke")
                if inv is not None:
                    inv.Invoke()
                else:
                    tog = _safe_iface(target, "iface_toggle")
                    sel = _safe_iface(target, "iface_selection_item")
                    if tog is not None:
                        tog.Toggle()
                        method_used = "toggle"
                    elif sel is not None:
                        sel.Select()
                        method_used = "select"
                    else:
                        # Controlled UIA wrapper click only when element is inside the authorized window bounds.
                        rect = _extract_rect(target)
                        wrect = win_info.rect
                        if (
                            rect["width"] <= 0
                            or rect["height"] <= 0
                            or rect["left"] < wrect["left"] - 2
                            or rect["top"] < wrect["top"] - 2
                            or rect["right"] > wrect["right"] + 2
                            or rect["bottom"] > wrect["bottom"] + 2
                        ):
                            raise CompanionOperationError(
                                "STOP_INSUFFICIENT_CONFIDENCE: Control lacks UIA Invoke pattern and bounding rect is outside authorized window",
                                error_code="DESKTOP_CONTROL_OUT_OF_BOUNDS",
                                status_code=409,
                            )
                        target.click_input()
                        method_used = "uia_click_input"
            except CompanionOperationError:
                raise
            except Exception as exc:
                raise CompanionOperationError(
                    f"Failed to click control {target_ref!r}: {type(exc).__name__}",
                    error_code="DESKTOP_UIA_CLICK_FAILED",
                    status_code=500,
                ) from exc

            return {
                "tier": "UIA",
                "clicked": True,
                "method": method_used,
                "hwnd": win_info.hwnd,
                "process_name": win_info.process_name,
                "target_ref": target_ref,
                "control_type": str(getattr(target.element_info, "control_type", "") or ""),
                "control_name": str(getattr(target.element_info, "name", "") or "")[:160],
            }

        return self._submit(_op)

    def focus_control(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        """Set keyboard focus on a uniquely resolved UIA control."""
        self._kill_switch.assert_not_engaged()

        def _op() -> dict[str, Any]:
            win_info, target, target_ref = self._resolve_control_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            )
            try:
                target.set_focus()
            except Exception as exc:
                raise CompanionOperationError(
                    f"Failed to focus control {target_ref!r}: {type(exc).__name__}",
                    error_code="DESKTOP_UIA_FOCUS_FAILED",
                    status_code=500,
                ) from exc

            time.sleep(0.03)
            has_focus = _has_keyboard_focus(target)
            verified = bool(has_focus) if has_focus is not None else False
            verification_status = (
                "VERIFIED"
                if has_focus is True
                else ("FAILED" if has_focus is False else "UNVERIFIED")
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "desktop.action.verified",
                f"Verified desktop.focus_control ({verification_status})",
                module="MOD-14",
                metadata={
                    "tool_id": "desktop.focus_control",
                    "hwnd": win_info.hwnd,
                    "process_name": win_info.process_name,
                    "control_type": str(getattr(target.element_info, "control_type", "") or ""),
                    "verified": verified,
                    "verification_status": verification_status,
                },
            )
            return {
                "tier": "UIA",
                "focused": True,
                "verified": verified,
                "verification_status": verification_status,
                "hwnd": win_info.hwnd,
                "process_name": win_info.process_name,
                "target_ref": target_ref,
                "control_type": str(getattr(target.element_info, "control_type", "") or ""),
                "control_name": str(getattr(target.element_info, "name", "") or "")[:160],
            }

        return self._submit(_op)

    def read_control(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        """Read accessible value/text from a uniquely resolved non-password UIA control."""
        self._kill_switch.assert_not_engaged()

        def _op() -> dict[str, Any]:
            win_info, target, target_ref = self._resolve_control_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            )
            value = _read_wrapper_text(target)
            return {
                "tier": "UIA",
                "hwnd": win_info.hwnd,
                "process_name": win_info.process_name,
                "target_ref": target_ref,
                "control_type": str(getattr(target.element_info, "control_type", "") or ""),
                "control_name": str(getattr(target.element_info, "name", "") or "")[:160],
                "value": value,
                "value_length": len(value),
            }

        return self._submit(_op)

    def set_control_value(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        value: str,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        """Set text/value on a uniquely resolved editable UIA control (never password inputs)."""
        self._kill_switch.assert_not_engaged()
        text_val = str(value)
        if len(text_val) > 4000:
            raise CompanionOperationError(
                "Control value exceeds maximum length of 4000 characters",
                error_code="DESKTOP_VALUE_TOO_LONG",
                status_code=400,
            )

        def _op() -> dict[str, Any]:
            win_info, target, target_ref = self._resolve_control_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            )
            ctype = str(getattr(target.element_info, "control_type", "") or "")
            if ctype and ctype not in _EDITABLE_CONTROL_TYPES:
                raise CompanionOperationError(
                    f"Control {target_ref!r} has non-editable type {ctype!r}",
                    error_code="DESKTOP_CONTROL_NOT_EDITABLE",
                    status_code=400,
                )
            if not bool(getattr(target.element_info, "enabled", True)):
                raise CompanionOperationError(
                    f"Target control {target_ref!r} is disabled",
                    error_code="DESKTOP_CONTROL_DISABLED",
                    status_code=409,
                )

            def _type_replace_control() -> None:
                try:
                    self._native.activate_window(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        hwnd=win_info.hwnd,
                    )
                except Exception:
                    pass
                target.set_focus()
                time.sleep(0.03)
                target.type_keys("^a{BACKSPACE}", pause=0.02)
                if text_val:
                    target.type_keys(
                        _escape_pywinauto_type_keys(text_val),
                        with_spaces=True,
                        with_newlines=True,
                        pause=0.01,
                    )

            method_used = "value_pattern"
            fallback_used = False
            try:
                val_iface = _safe_iface(target, "iface_value")
                if val_iface is not None and not bool(val_iface.CurrentIsReadOnly):
                    val_iface.SetValue(text_val)
                elif hasattr(target, "set_edit_text"):
                    target.set_edit_text(text_val)
                    method_used = "set_edit_text"
                else:
                    _type_replace_control()
                    method_used = "focused_type_keys"
            except Exception as exc:
                # Fallback for Document controls (e.g. Windows 11 Notepad RichEdit) where ValuePattern is absent.
                try:
                    _type_replace_control()
                    method_used = "focused_type_keys"
                    fallback_used = True
                except Exception as exc2:
                    raise CompanionOperationError(
                        f"Failed to set value on control {target_ref!r}: {type(exc2).__name__}",
                        error_code="DESKTOP_UIA_SET_VALUE_FAILED",
                        status_code=500,
                    ) from (exc2 or exc)

            # Verify live post-mutation control state before ever reporting success.
            time.sleep(0.04)
            try:
                read_back = _read_wrapper_text(target)
            except CompanionSecurityError:
                raise
            except Exception as rb_exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "desktop.action.verified",
                    "Post-write verification read-back failed (uncertain outcome)",
                    module="MOD-14",
                    metadata={
                        "tool_id": "desktop.set_control_value",
                        "hwnd": win_info.hwnd,
                        "process_name": win_info.process_name,
                        "method": method_used,
                        "expected_length": len(text_val),
                        "verified": False,
                        "verification_status": "UNCERTAIN",
                        "error_type": type(rb_exc).__name__,
                    },
                )
                raise CompanionOperationError(
                    f"Write dispatched via {method_used}, but post-write state verification could not read control {target_ref!r}",
                    error_code="DESKTOP_STATE_VERIFICATION_UNCERTAIN",
                    status_code=504,
                    retryable=False,
                ) from rb_exc

            matched, mismatch_reason = _verify_control_value_matches(text_val, read_back)
            if not matched and method_used != "focused_type_keys":
                # ValuePattern/set_edit_text silently failed to replace or clear: retry once via focused select-all+type.
                try:
                    _type_replace_control()
                    method_used = "focused_type_keys"
                    fallback_used = True
                    time.sleep(0.05)
                    read_back = _read_wrapper_text(target)
                except CompanionSecurityError:
                    raise
                except Exception as fb_exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "desktop.action.verified",
                        "Fallback write/verification encountered uncertain outcome",
                        module="MOD-14",
                        metadata={
                            "tool_id": "desktop.set_control_value",
                            "hwnd": win_info.hwnd,
                            "process_name": win_info.process_name,
                            "method": method_used,
                            "expected_length": len(text_val),
                            "verified": False,
                            "verification_status": "UNCERTAIN",
                            "fallback_used": True,
                            "error_type": type(fb_exc).__name__,
                        },
                    )
                    raise CompanionOperationError(
                        f"Fallback write verification uncertain for control {target_ref!r}: {type(fb_exc).__name__}",
                        error_code="DESKTOP_STATE_VERIFICATION_UNCERTAIN",
                        status_code=504,
                        retryable=False,
                    ) from fb_exc
                matched, mismatch_reason = _verify_control_value_matches(text_val, read_back)

            log_event(
                _LOGGER,
                logging.INFO if matched else logging.WARNING,
                "desktop.action.verified",
                f"Verified desktop.set_control_value ({'VERIFIED' if matched else 'FAILED'})",
                module="MOD-14",
                metadata={
                    "tool_id": "desktop.set_control_value",
                    "hwnd": win_info.hwnd,
                    "process_name": win_info.process_name,
                    "control_type": ctype,
                    "method": method_used,
                    "fallback_used": fallback_used,
                    "expected_length": len(text_val),
                    "read_back_length": len(read_back),
                    "verified": matched,
                    "verification_status": "VERIFIED" if matched else "FAILED",
                },
            )
            if not matched:
                raise CompanionOperationError(
                    mismatch_reason
                    or f"Post-write verification failed for control {target_ref!r}",
                    error_code="DESKTOP_SET_VALUE_VERIFICATION_FAILED",
                    status_code=409,
                    retryable=False,
                )

            return {
                "tier": "UIA",
                "updated": True,
                "verified": True,
                "verification_status": "VERIFIED",
                "fallback_used": fallback_used,
                "method": method_used,
                "hwnd": win_info.hwnd,
                "process_name": win_info.process_name,
                "target_ref": target_ref,
                "control_type": ctype,
                "value_length": len(text_val),
                "read_back_length": len(read_back),
            }

        return self._submit(_op)

    def select_item(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        item_name: str | None = None,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        """Select a uniquely resolved item inside a ComboBox/List/Menu/Tab or select an item ref directly."""
        self._kill_switch.assert_not_engaged()
        cleaned_item = (item_name or "").strip() or None

        def _op() -> dict[str, Any]:
            win_info, target, target_ref = self._resolve_control_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            )
            ctype = str(getattr(target.element_info, "control_type", "") or "")

            # Case 1: Direct selection of a ListItem / MenuItem / TabItem / TreeItem ref.
            if cleaned_item is None:
                if ctype not in _SELECTABLE_ITEM_TYPES:
                    raise CompanionOperationError(
                        f"item_name is required when selecting within container control type {ctype!r}",
                        error_code="DESKTOP_ITEM_NAME_REQUIRED",
                        status_code=400,
                    )
                sel = _safe_iface(target, "iface_selection_item")
                inv = _safe_iface(target, "iface_invoke")
                if sel is not None:
                    sel.Select()
                elif inv is not None:
                    inv.Invoke()
                else:
                    target.select()
                selected_label = str(getattr(target.element_info, "name", "") or "")[:160]
                return {
                    "tier": "UIA",
                    "selected": True,
                    "hwnd": win_info.hwnd,
                    "process_name": win_info.process_name,
                    "target_ref": target_ref,
                    "selected_item": selected_label,
                }

            # Case 2: Container control (ComboBox, List, Menu, TabControl, Tree) with explicit item_name.
            # Expand ComboBox if collapsed so its UIA children materialize.
            expanded = False
            exp_iface = _safe_iface(target, "iface_expand_collapse")
            if exp_iface is not None and ctype == "ComboBox":
                try:
                    exp_iface.Expand()
                    expanded = True
                    time.sleep(0.08)
                except Exception:
                    pass

            try:
                children = list(target.descendants())
            except Exception:
                children = []

            exact_matches: list[Any] = []
            for ch in children:
                try:
                    ei = ch.element_info
                    ch_name = str(getattr(ei, "name", "") or "").strip()
                    if ch_name.lower() == cleaned_item.lower():
                        exact_matches.append(ch)
                except Exception:
                    continue

            if len(exact_matches) == 0:
                # Try pywinauto's native select(item_name) for ComboBox/ListBox wrappers if UIA children weren't exposed.
                if hasattr(target, "select"):
                    try:
                        target.select(cleaned_item)
                        return {
                            "tier": "UIA",
                            "selected": True,
                            "hwnd": win_info.hwnd,
                            "process_name": win_info.process_name,
                            "target_ref": target_ref,
                            "selected_item": cleaned_item,
                        }
                    except Exception:
                        pass
                if expanded and exp_iface is not None:
                    try:
                        exp_iface.Collapse()
                    except Exception:
                        pass
                raise CompanionOperationError(
                    f"Item {cleaned_item!r} not found in control {target_ref!r}",
                    error_code="DESKTOP_ITEM_NOT_FOUND",
                    status_code=404,
                )

            if len(exact_matches) > 1:
                if expanded and exp_iface is not None:
                    try:
                        exp_iface.Collapse()
                    except Exception:
                        pass
                raise CompanionOperationError(
                    f"STOP_INSUFFICIENT_CONFIDENCE: Item {cleaned_item!r} matched {len(exact_matches)} items ambiguously",
                    error_code="DESKTOP_AMBIGUOUS_CONTROL_REF",
                    status_code=409,
                )

            item_elem = exact_matches[0]
            try:
                sel = _safe_iface(item_elem, "iface_selection_item")
                inv = _safe_iface(item_elem, "iface_invoke")
                if sel is not None:
                    sel.Select()
                elif inv is not None:
                    inv.Invoke()
                else:
                    item_elem.select()
            except Exception as exc:
                raise CompanionOperationError(
                    f"Failed to select item {cleaned_item!r}: {type(exc).__name__}",
                    error_code="DESKTOP_UIA_SELECT_FAILED",
                    status_code=500,
                ) from exc
            finally:
                if expanded and exp_iface is not None:
                    try:
                        exp_iface.Collapse()
                    except Exception:
                        pass

            return {
                "tier": "UIA",
                "selected": True,
                "hwnd": win_info.hwnd,
                "process_name": win_info.process_name,
                "target_ref": target_ref,
                "selected_item": cleaned_item,
            }

        return self._submit(_op)
