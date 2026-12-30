"""MOD-14: Authenticated localhost HTTP client connecting Zone 1 (MOD-08) to Zone 3 Companion."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

import httpx

from orbi.modules.mod14_windows.security import (
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionSecurityError,
    sign_companion_request,
    validate_companion_secret,
    validate_loopback_base_url,
)


class CompanionUnavailableError(CompanionOperationError):
    """Raised when the standalone local Windows Companion could not be reached before dispatch."""

    def __init__(self, message: str) -> None:
        super().__init__(
            message,
            error_code="COMPANION_UNAVAILABLE",
            status_code=503,
            retryable=True,
        )


class CompanionUncertainOutcomeError(CompanionOperationError):
    """Raised when a companion request was transmitted but timed out or dropped mid-execution."""

    def __init__(self, message: str, *, error_code: str = "DESKTOP_OUTCOME_UNCERTAIN") -> None:
        super().__init__(
            message,
            error_code=error_code,
            status_code=504,
            retryable=True,
        )


class WindowsCompanionClient:
    """HMAC-authenticated localhost-only HTTP client for the standalone MOD-14 companion."""

    def __init__(
        self,
        *,
        base_url: str,
        secret: str | bytes,
        timeout_seconds: float = 15.0,
        transport: httpx.BaseTransport | None = None,
        desktop_ownership: Any | None = None,
        canonical_desktop_id: str | None = None,
    ) -> None:
        self._base_url = validate_loopback_base_url(base_url)
        self._secret = validate_companion_secret(secret)
        self._timeout_seconds = max(1.0, float(timeout_seconds))
        self._transport = transport
        self._desktop_ownership: Any | None = desktop_ownership
        self._canonical_desktop_id: str | None = canonical_desktop_id

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def desktop_ownership(self) -> Any | None:
        return self._desktop_ownership

    @property
    def canonical_desktop_id(self) -> str | None:
        return self._canonical_desktop_id

    def configure_desktop_ownership(
        self,
        desktop_ownership: Any | None,
        *,
        canonical_desktop_id: str | None = None,
    ) -> None:
        """Bind or clear shared desktop ownership coordinator (P3-0B MOD-14 <-> MOD-19 fencing)."""
        self._desktop_ownership = desktop_ownership
        self._canonical_desktop_id = canonical_desktop_id

    def _new_http_client(self) -> httpx.Client:
        return httpx.Client(
            base_url=self._base_url,
            timeout=self._timeout_seconds,
            transport=self._transport,
        )

    def healthz(self) -> dict[str, Any]:
        """Query companion liveness endpoint without mutating state."""
        try:
            with self._new_http_client() as client:
                resp = client.get("/healthz")
            resp.raise_for_status()
            return dict(resp.json())
        except Exception as exc:
            raise CompanionUnavailableError(
                f"Windows Companion unreachable at {self._base_url}: {type(exc).__name__}"
            ) from exc

    def _request(
        self,
        *,
        method: str,
        path: str,
        tenant_id: UUID,
        user_id: UUID,
        payload: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        body = (
            json.dumps(dict(payload), separators=(",", ":"), sort_keys=True).encode("utf-8")
            if payload is not None
            else b""
        )
        headers = sign_companion_request(
            secret=self._secret,
            method=method,
            path=path,
            tenant_id=tenant_id,
            user_id=user_id,
            body=body,
        )
        if body:
            headers["Content-Type"] = "application/json"

        try:
            with self._new_http_client() as client:
                resp = client.request(method, path, content=body, headers=headers)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise CompanionUnavailableError(
                f"Windows Companion unreachable at {self._base_url}: {type(exc).__name__}"
            ) from exc
        except httpx.TimeoutException as exc:
            raise CompanionUncertainOutcomeError(
                f"Windows Companion request timed out after dispatch ({path})",
                error_code="DESKTOP_ACTION_TIMEOUT",
            ) from exc
        except (httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError) as exc:
            raise CompanionUncertainOutcomeError(
                f"Windows Companion connection dropped mid-request ({path}): {type(exc).__name__}",
                error_code="COMPANION_MIDFLIGHT_DISCONNECT",
            ) from exc
        except httpx.HTTPError as exc:
            raise CompanionUnavailableError(
                f"Windows Companion unreachable at {self._base_url}: {type(exc).__name__}"
            ) from exc

        try:
            data = resp.json()
        except ValueError:
            data = {"message": resp.text[:300]}

        if resp.status_code == 200 and isinstance(data, dict):
            return data

        detail = data.get("detail") if isinstance(data, dict) and isinstance(data.get("detail"), dict) else data
        err_code = str(
            (detail.get("error_code") if isinstance(detail, dict) else None)
            or f"COMPANION_HTTP_{resp.status_code}"
        )
        err_msg = str(
            (detail.get("message") if isinstance(detail, dict) else None)
            or f"Companion returned HTTP {resp.status_code}"
        )
        retryable = bool(detail.get("retryable")) if isinstance(detail, dict) else False

        if resp.status_code == 423 or err_code == "COMPANION_KILL_SWITCH_ACTIVE":
            raise CompanionKillSwitchError(err_msg)
        if resp.status_code in (401, 403):
            raise CompanionSecurityError(
                err_msg,
                error_code=err_code,
                status_code=resp.status_code,
            )
        if resp.status_code == 504 or err_code in (
            "DESKTOP_ACTION_TIMEOUT",
            "DESKTOP_UIA_TIMEOUT",
            "DESKTOP_STATE_VERIFICATION_UNCERTAIN",
        ):
            raise CompanionUncertainOutcomeError(err_msg, error_code=err_code)
        raise CompanionOperationError(
            err_msg,
            error_code=err_code,
            status_code=resp.status_code,
            retryable=retryable,
        )

    def get_status(self, *, tenant_id: UUID, user_id: UUID) -> dict[str, Any]:
        return self._request(method="GET", path="/v1/status", tenant_id=tenant_id, user_id=user_id)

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
        payload: dict[str, Any] = {
            "include_hidden": bool(include_hidden),
            "include_minimized": bool(include_minimized),
            "automation_only": bool(automation_only),
        }
        if app_name is not None:
            payload["app_name"] = app_name
        if title_contains is not None:
            payload["title_contains"] = title_contains
        return self._request(
            method="POST",
            path="/v1/windows/list",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def inspect_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if hwnd is not None:
            payload["hwnd"] = int(hwnd)
        return self._request(
            method="POST",
            path="/v1/windows/inspect",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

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
        payload: dict[str, Any] = {
            "app_name": app_name,
            "wait_timeout_seconds": float(wait_timeout_seconds),
        }
        if file_path is not None:
            payload["file_path"] = file_path
        if extra_args:
            payload["extra_args"] = list(extra_args)
        return self._request(
            method="POST",
            path="/v1/windows/launch",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def activate_window(self, *, tenant_id: UUID, user_id: UUID, hwnd: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/activate",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd)},
        )

    def minimize_window(self, *, tenant_id: UUID, user_id: UUID, hwnd: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/minimize",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd)},
        )

    def maximize_window(self, *, tenant_id: UUID, user_id: UUID, hwnd: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/maximize",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd)},
        )

    def restore_window(self, *, tenant_id: UUID, user_id: UUID, hwnd: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/restore",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd)},
        )

    def move_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        x: int,
        y: int,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/move",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd), "x": int(x), "y": int(y)},
        )

    def resize_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        width: int,
        height: int,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/resize",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd), "width": int(width), "height": int(height)},
        )

    def close_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        wait_timeout_seconds: float = 3.0,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/windows/close",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"hwnd": int(hwnd), "wait_timeout_seconds": float(wait_timeout_seconds)},
        )

    def inspect_controls(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
        max_controls: int = 80,
        control_type: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"max_controls": int(max_controls)}
        if hwnd is not None:
            payload["hwnd"] = int(hwnd)
        if control_type is not None:
            payload["control_type"] = control_type
        return self._request(
            method="POST",
            path="/v1/uia/inspect",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def _control_payload(
        self,
        *,
        hwnd: int,
        snapshot_id: str | None = None,
        ref_id: str | None = None,
        control_name: str | None = None,
        control_type: str | None = None,
        automation_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"hwnd": int(hwnd)}
        if snapshot_id is not None:
            payload["snapshot_id"] = snapshot_id
        if ref_id is not None:
            payload["ref_id"] = ref_id
        if control_name is not None:
            payload["control_name"] = control_name
        if control_type is not None:
            payload["control_type"] = control_type
        if automation_id is not None:
            payload["automation_id"] = automation_id
        return payload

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
        return self._request(
            method="POST",
            path="/v1/uia/click",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=self._control_payload(
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            ),
        )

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
        return self._request(
            method="POST",
            path="/v1/uia/focus",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=self._control_payload(
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            ),
        )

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
        return self._request(
            method="POST",
            path="/v1/uia/read",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=self._control_payload(
                hwnd=hwnd,
                snapshot_id=snapshot_id,
                ref_id=ref_id,
                control_name=control_name,
                control_type=control_type,
                automation_id=automation_id,
            ),
        )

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
        payload = self._control_payload(
            hwnd=hwnd,
            snapshot_id=snapshot_id,
            ref_id=ref_id,
            control_name=control_name,
            control_type=control_type,
            automation_id=automation_id,
        )
        payload["value"] = value
        return self._request(
            method="POST",
            path="/v1/uia/set-value",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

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
        payload = self._control_payload(
            hwnd=hwnd,
            snapshot_id=snapshot_id,
            ref_id=ref_id,
            control_name=control_name,
            control_type=control_type,
            automation_id=automation_id,
        )
        if item_name is not None:
            payload["item_name"] = item_name
        return self._request(
            method="POST",
            path="/v1/uia/select-item",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def inspect_visual_target(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        target_description: str,
        hwnd: int | None = None,
        min_confidence: float | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"target_description": str(target_description)}
        if hwnd is not None:
            payload["hwnd"] = int(hwnd)
        if min_confidence is not None:
            payload["min_confidence"] = float(min_confidence)
        return self._request(
            method="POST",
            path="/v1/vision/inspect",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def click_visual_target(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str,
        target_id: str,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/vision/click",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={
                "hwnd": int(hwnd),
                "snapshot_id": str(snapshot_id),
                "target_id": str(target_id),
            },
        )

    def fs_list_directory(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str = "downloads",
        relative_path: str | None = None,
        sort_by: str = "modified_desc",
        entry_type: str = "all",
        extension: str | None = None,
        name_contains: str | None = None,
        offset: int = 0,
        limit: int = 25,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "root": str(root or "downloads"),
            "sort_by": str(sort_by or "modified_desc"),
            "entry_type": str(entry_type or "all"),
            "offset": int(offset),
            "limit": int(limit),
        }
        if relative_path is not None:
            payload["relative_path"] = relative_path
        if extension is not None:
            payload["extension"] = extension
        if name_contains is not None:
            payload["name_contains"] = name_contains
        return self._request(
            method="POST",
            path="/v1/fs/list",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_search(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str = "downloads",
        relative_path: str | None = None,
        name_contains: str | None = None,
        exact_name: str | None = None,
        extension: str | None = None,
        entry_type: str = "all",
        modified_after: str | None = None,
        modified_before: str | None = None,
        max_depth: int = 4,
        limit: int = 50,
        timeout_seconds: float = 5.0,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "root": str(root or "downloads"),
            "entry_type": str(entry_type or "all"),
            "max_depth": int(max_depth),
            "limit": int(limit),
            "timeout_seconds": float(timeout_seconds),
        }
        if relative_path is not None:
            payload["relative_path"] = relative_path
        if name_contains is not None:
            payload["name_contains"] = name_contains
        if exact_name is not None:
            payload["exact_name"] = exact_name
        if extension is not None:
            payload["extension"] = extension
        if modified_after is not None:
            payload["modified_after"] = modified_after
        if modified_before is not None:
            payload["modified_before"] = modified_before
        return self._request(
            method="POST",
            path="/v1/fs/search",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_get_file_metadata(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/fs/metadata",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"root": str(root), "relative_path": str(relative_path)},
        )

    def fs_get_latest_file(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str = "downloads",
        relative_path: str | None = None,
        extension: str | None = None,
        include_directories: bool = False,
        limit: int = 1,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "root": str(root or "downloads"),
            "include_directories": bool(include_directories),
            "limit": int(limit),
        }
        if relative_path is not None:
            payload["relative_path"] = relative_path
        if extension is not None:
            payload["extension"] = extension
        return self._request(
            method="POST",
            path="/v1/fs/latest",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_read_file(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        max_bytes: int = 16384,
        max_chars: int = 24000,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/fs/read",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={
                "root": str(root),
                "relative_path": str(relative_path),
                "max_bytes": int(max_bytes),
                "max_chars": int(max_chars),
            },
        )

    def fs_read_file_range(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        offset_bytes: int | None = None,
        max_bytes: int = 16384,
        start_line: int | None = None,
        max_lines: int = 120,
        expected_target_fingerprint: str | None = None,
        expected_content_sha256: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "root": str(root),
            "relative_path": str(relative_path),
            "max_bytes": int(max_bytes),
            "max_lines": int(max_lines),
        }
        if offset_bytes is not None:
            payload["offset_bytes"] = int(offset_bytes)
        if start_line is not None:
            payload["start_line"] = int(start_line)
        if expected_target_fingerprint is not None:
            payload["expected_target_fingerprint"] = str(expected_target_fingerprint)
        if expected_content_sha256 is not None:
            payload["expected_content_sha256"] = str(expected_content_sha256)
        return self._request(
            method="POST",
            path="/v1/fs/read-range",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_preview_operation(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        operation: str,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/fs/preview",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"operation": str(operation), "arguments": dict(arguments)},
        )

    def fs_copy(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        source_root: str,
        source_relative_path: str,
        destination_relative_path: str,
        destination_root: str | None = None,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "source_root": str(source_root),
            "source_relative_path": str(source_relative_path),
            "destination_relative_path": str(destination_relative_path),
            "overwrite": bool(overwrite),
        }
        if destination_root is not None:
            payload["destination_root"] = str(destination_root)
        if expected_target_fingerprint is not None:
            payload["expected_target_fingerprint"] = str(expected_target_fingerprint)
        if expected_destination_fingerprint is not None:
            payload["expected_destination_fingerprint"] = str(expected_destination_fingerprint)
        return self._request(
            method="POST",
            path="/v1/fs/copy",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_move(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        source_root: str,
        source_relative_path: str,
        destination_relative_path: str,
        destination_root: str | None = None,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "source_root": str(source_root),
            "source_relative_path": str(source_relative_path),
            "destination_relative_path": str(destination_relative_path),
            "overwrite": bool(overwrite),
        }
        if destination_root is not None:
            payload["destination_root"] = str(destination_root)
        if expected_target_fingerprint is not None:
            payload["expected_target_fingerprint"] = str(expected_target_fingerprint)
        if expected_destination_fingerprint is not None:
            payload["expected_destination_fingerprint"] = str(expected_destination_fingerprint)
        return self._request(
            method="POST",
            path="/v1/fs/move",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_rename(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        new_name: str,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "root": str(root),
            "relative_path": str(relative_path),
            "new_name": str(new_name),
            "overwrite": bool(overwrite),
        }
        if expected_target_fingerprint is not None:
            payload["expected_target_fingerprint"] = str(expected_target_fingerprint)
        if expected_destination_fingerprint is not None:
            payload["expected_destination_fingerprint"] = str(expected_destination_fingerprint)
        return self._request(
            method="POST",
            path="/v1/fs/rename",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def fs_delete_file(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        expected_target_fingerprint: str,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/fs/delete-file",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={
                "root": str(root),
                "relative_path": str(relative_path),
                "expected_target_fingerprint": str(expected_target_fingerprint),
            },
        )

    def fs_delete_directory(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        recursive: bool,
        expected_target_fingerprint: str,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/fs/delete-directory",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={
                "root": str(root),
                "relative_path": str(relative_path),
                "recursive": bool(recursive),
                "expected_target_fingerprint": str(expected_target_fingerprint),
            },
        )

    def fs_restore_from_recycle_bin(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        recycle_record_id: str | None = None,
        root: str | None = None,
        relative_path: str | None = None,
        expected_target_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if recycle_record_id is not None:
            payload["recycle_record_id"] = str(recycle_record_id)
        if root is not None:
            payload["root"] = str(root)
        if relative_path is not None:
            payload["relative_path"] = str(relative_path)
        if expected_target_fingerprint is not None:
            payload["expected_target_fingerprint"] = str(expected_target_fingerprint)
        return self._request(
            method="POST",
            path="/v1/fs/restore",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def process_list(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        name_contains: str | None = None,
        status: str | None = None,
        offset: int = 0,
        limit: int = 40,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"offset": int(offset), "limit": int(limit)}
        if name_contains is not None:
            payload["name_contains"] = name_contains
        if status is not None:
            payload["status"] = status
        return self._request(
            method="POST",
            path="/v1/process/list",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def process_inspect(self, *, tenant_id: UUID, user_id: UUID, pid: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/process/inspect",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"pid": int(pid)},
        )

    def process_find_by_name(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        name: str,
        match_mode: str = "contains",
        limit: int = 25,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/process/find",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"name": str(name), "match_mode": str(match_mode), "limit": int(limit)},
        )

    def process_get_metrics(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        pid: int,
        sample_interval_ms: int = 200,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/process/metrics",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"pid": int(pid), "sample_interval_ms": int(sample_interval_ms)},
        )

    def process_wait(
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
        payload: dict[str, Any] = {
            "condition": str(condition),
            "timeout_seconds": float(timeout_seconds),
            "poll_interval_ms": int(poll_interval_ms),
        }
        if pid is not None:
            payload["pid"] = int(pid)
        if process_name is not None:
            payload["process_name"] = str(process_name)
        if expected_create_time_filetime is not None:
            payload["expected_create_time_filetime"] = str(expected_create_time_filetime)
        return self._request(
            method="POST",
            path="/v1/process/wait",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def process_terminate(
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
        payload: dict[str, Any] = {
            "pid": int(pid),
            "expected_process_name": str(expected_process_name),
            "force": bool(force),
            "confirm_force": bool(confirm_force),
            "graceful_timeout_seconds": float(graceful_timeout_seconds),
        }
        if expected_create_time_filetime is not None:
            payload["expected_create_time_filetime"] = str(expected_create_time_filetime)
        return self._request(
            method="POST",
            path="/v1/process/terminate",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def screen_get_monitors(self, *, tenant_id: UUID, user_id: UUID) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/screen/monitors",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={},
        )

    def screen_capture(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        monitor_index: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if monitor_index is not None:
            payload["monitor_index"] = int(monitor_index)
        return self._request(
            method="POST",
            path="/v1/screen/capture",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def screen_capture_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if hwnd is not None:
            payload["hwnd"] = int(hwnd)
        return self._request(
            method="POST",
            path="/v1/screen/capture-window",
            tenant_id=tenant_id,
            user_id=user_id,
            payload=payload,
        )

    def screen_capture_region(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        left: int,
        top: int,
        width: int,
        height: int,
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/screen/capture-region",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={
                "left": int(left),
                "top": int(top),
                "width": int(width),
                "height": int(height),
            },
        )

    def fetch_screen_artifact(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        artifact_id: str,
    ) -> tuple[bytes, dict[str, str]]:
        """Authenticated owner-scoped binary retrieval of a stored screenshot artifact."""
        path = f"/v1/screen/artifacts/{str(artifact_id).strip()}"
        headers = sign_companion_request(
            secret=self._secret,
            method="GET",
            path=path,
            tenant_id=tenant_id,
            user_id=user_id,
            body=b"",
        )
        try:
            with self._new_http_client() as client:
                resp = client.get(path, headers=headers)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise CompanionUnavailableError(
                f"Windows Companion unreachable at {self._base_url}: {type(exc).__name__}"
            ) from exc
        except httpx.TimeoutException as exc:
            raise CompanionUncertainOutcomeError(
                f"Windows Companion artifact request timed out ({path})",
                error_code="DESKTOP_ACTION_TIMEOUT",
            ) from exc
        except httpx.HTTPError as exc:
            raise CompanionUnavailableError(
                f"Windows Companion unreachable at {self._base_url}: {type(exc).__name__}"
            ) from exc

        if resp.status_code == 200:
            meta_headers = {
                "content_type": resp.headers.get("content-type", "image/png"),
                "artifact_id": resp.headers.get("x-orbi-artifact-id", str(artifact_id)),
                "sha256": resp.headers.get("x-orbi-artifact-sha256", ""),
                "width": resp.headers.get("x-orbi-artifact-width", ""),
                "height": resp.headers.get("x-orbi-artifact-height", ""),
            }
            return resp.content, meta_headers

        try:
            data = resp.json()
        except ValueError:
            data = {"message": resp.text[:300]}
        detail = data.get("detail") if isinstance(data, dict) and isinstance(data.get("detail"), dict) else data
        err_code = str(
            (detail.get("error_code") if isinstance(detail, dict) else None)
            or f"COMPANION_HTTP_{resp.status_code}"
        )
        err_msg = str(
            (detail.get("message") if isinstance(detail, dict) else None)
            or f"Companion returned HTTP {resp.status_code}"
        )
        if resp.status_code == 423 or err_code == "COMPANION_KILL_SWITCH_ACTIVE":
            raise CompanionKillSwitchError(err_msg)
        if resp.status_code in (401, 403):
            raise CompanionSecurityError(err_msg, error_code=err_code, status_code=resp.status_code)
        raise CompanionOperationError(err_msg, error_code=err_code, status_code=resp.status_code)

    def engage_kill_switch(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        reason: str = "Emergency kill-switch engaged",
    ) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/kill-switch",
            tenant_id=tenant_id,
            user_id=user_id,
            payload={"reason": reason},
        )
