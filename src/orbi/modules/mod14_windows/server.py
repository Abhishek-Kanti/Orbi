"""MOD-14: Standalone local Windows Companion FastAPI/Uvicorn service (Zone 3)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from dotenv import dotenv_values
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field

from orbi.config import OrbiSettings
from orbi.logging_config import configure_logging, log_event, register_log_secrets
from orbi.modules.mod14_windows.filesystem import GovernedFilesystemInspector
from orbi.modules.mod14_windows.native_win32 import NativeWindowsController
from orbi.modules.mod14_windows.process_manager import WindowsProcessManager
from orbi.modules.mod14_windows.screen_capture import (
    DEFAULT_SCREEN_ARTIFACT_TTL_SECONDS,
    DEFAULT_SCREEN_MAX_ARTIFACTS,
    WindowsScreenCaptureEngine,
)
from orbi.modules.mod14_windows.security import (
    MAX_COMPANION_REQUEST_BYTES,
    AuthenticatedCaller,
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionPolicy,
    CompanionRequestAuthenticator,
    CompanionSecurityError,
    KillSwitchState,
    validate_companion_secret,
    validate_loopback_bind_host,
)
from orbi.modules.mod14_windows.uia_engine import WindowsUIAEngine
from orbi.modules.mod14_windows.vision_engine import (
    DEFAULT_VISION_MIN_CONFIDENCE,
    DEFAULT_VISION_SNAPSHOT_TTL_SECONDS,
    VisionPerceptionBackend,
    WindowsVisionEngine,
    build_vision_backend,
)

_LOGGER = logging.getLogger("orbi.mod14_windows")


class _ListWindowsReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    app_name: str | None = Field(default=None, max_length=128)
    title_contains: str | None = Field(default=None, max_length=200)
    include_hidden: bool = Field(default=False)
    include_minimized: bool = Field(default=True)
    automation_only: bool = Field(default=False)


class _InspectWindowReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int | None = Field(default=None, ge=1)


class _LaunchAppReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    app_name: str = Field(..., min_length=1, max_length=128)
    file_path: str | None = Field(default=None, max_length=512)
    extra_args: list[str] = Field(default_factory=list, max_length=4)
    wait_timeout_seconds: float = Field(default=10.0, ge=1.0, le=20.0)


class _FsListDirectoryReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(default="downloads", min_length=1, max_length=64)
    relative_path: str | None = Field(default=None, max_length=512)
    sort_by: str = Field(default="modified_desc", min_length=1, max_length=32)
    entry_type: str = Field(default="all", min_length=1, max_length=32)
    extension: str | None = Field(default=None, max_length=32)
    name_contains: str | None = Field(default=None, max_length=160)
    offset: int = Field(default=0, ge=0, le=10000)
    limit: int = Field(default=25, ge=1, le=100)


class _FsSearchReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(default="downloads", min_length=1, max_length=64)
    relative_path: str | None = Field(default=None, max_length=512)
    name_contains: str | None = Field(default=None, max_length=160)
    exact_name: str | None = Field(default=None, max_length=255)
    extension: str | None = Field(default=None, max_length=32)
    entry_type: str = Field(default="all", min_length=1, max_length=32)
    modified_after: str | None = Field(default=None, max_length=64)
    modified_before: str | None = Field(default=None, max_length=64)
    max_depth: int = Field(default=4, ge=0, le=8)
    limit: int = Field(default=50, ge=1, le=100)
    timeout_seconds: float = Field(default=5.0, ge=0.2, le=10.0)


class _FsGetMetadataReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(default="downloads", min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)


class _FsGetLatestFileReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(default="downloads", min_length=1, max_length=64)
    relative_path: str | None = Field(default=None, max_length=512)
    extension: str | None = Field(default=None, max_length=32)
    include_directories: bool = Field(default=False)
    limit: int = Field(default=1, ge=1, le=20)


class _FsReadFileReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(..., min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)
    max_bytes: int = Field(default=16384, ge=256, le=32768)
    max_chars: int = Field(default=24000, ge=256, le=24000)


class _FsReadFileRangeReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(..., min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)
    offset_bytes: int | None = Field(default=None, ge=0)
    max_bytes: int = Field(default=16384, ge=256, le=65536)
    start_line: int | None = Field(default=None, ge=1)
    max_lines: int = Field(default=120, ge=1, le=400)
    expected_target_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)
    expected_content_sha256: str | None = Field(default=None, min_length=16, max_length=128)


class _FsPreviewReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    operation: str = Field(..., min_length=1, max_length=64)
    arguments: dict[str, Any] = Field(default_factory=dict)


class _FsCopyMoveReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_root: str = Field(..., min_length=1, max_length=64)
    source_relative_path: str = Field(..., min_length=1, max_length=512)
    destination_root: str | None = Field(default=None, min_length=1, max_length=64)
    destination_relative_path: str = Field(..., min_length=1, max_length=512)
    overwrite: bool = Field(default=False)
    expected_target_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)
    expected_destination_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)


class _FsRenameReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(..., min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)
    new_name: str = Field(..., min_length=1, max_length=255)
    overwrite: bool = Field(default=False)
    expected_target_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)
    expected_destination_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)


class _FsDeleteFileReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(..., min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)
    expected_target_fingerprint: str = Field(..., min_length=16, max_length=128)


class _FsDeleteDirectoryReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root: str = Field(..., min_length=1, max_length=64)
    relative_path: str = Field(..., min_length=1, max_length=512)
    recursive: bool = Field(default=False)
    expected_target_fingerprint: str = Field(..., min_length=16, max_length=128)


class _FsRestoreReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    recycle_record_id: str | None = Field(default=None, min_length=1, max_length=64)
    root: str | None = Field(default=None, min_length=1, max_length=64)
    relative_path: str | None = Field(default=None, min_length=1, max_length=512)
    expected_target_fingerprint: str | None = Field(default=None, min_length=16, max_length=128)


class _WindowHandleReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    wait_timeout_seconds: float = Field(default=3.0, ge=0.3, le=10.0)


class _MoveWindowReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    x: int
    y: int


class _ResizeWindowReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    width: int = Field(..., ge=100, le=7680)
    height: int = Field(..., ge=100, le=4320)


class _ProcessListReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name_contains: str | None = Field(default=None, max_length=128)
    status: str | None = Field(default=None, max_length=32)
    offset: int = Field(default=0, ge=0, le=10000)
    limit: int = Field(default=40, ge=1, le=100)


class _ProcessInspectReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pid: int = Field(..., ge=1)


class _ProcessFindByNameReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(..., min_length=1, max_length=128)
    match_mode: str = Field(default="contains", min_length=1, max_length=16)
    limit: int = Field(default=25, ge=1, le=50)


class _ProcessMetricsReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pid: int = Field(..., ge=1)
    sample_interval_ms: int = Field(default=200, ge=0, le=2000)


class _ProcessWaitReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    condition: str = Field(..., min_length=1, max_length=16)
    pid: int | None = Field(default=None, ge=1)
    process_name: str | None = Field(default=None, max_length=128)
    expected_create_time_filetime: str | int | None = Field(default=None)
    timeout_seconds: float = Field(default=10.0, ge=0.2, le=20.0)
    poll_interval_ms: int = Field(default=150, ge=50, le=1000)


class _ProcessTerminateReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pid: int = Field(..., ge=1)
    expected_process_name: str = Field(..., min_length=1, max_length=128)
    expected_create_time_filetime: str | int | None = Field(default=None)
    force: bool = Field(default=False)
    confirm_force: bool = Field(default=False)
    graceful_timeout_seconds: float = Field(default=5.0, ge=0.5, le=15.0)


class _ScreenMonitorsReq(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _ScreenCaptureDesktopReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    monitor_index: int | None = Field(default=None, ge=0, le=32)


class _ScreenCaptureWindowReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int | None = Field(default=None, ge=1)


class _ScreenCaptureRegionReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    left: int
    top: int
    width: int = Field(..., ge=16, le=4096)
    height: int = Field(..., ge=16, le=4096)


class _InspectControlsReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int | None = Field(default=None, ge=1)
    max_controls: int = Field(default=80, ge=1, le=120)
    control_type: str | None = Field(default=None, max_length=64)


class _ControlTargetReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    snapshot_id: str | None = Field(default=None, max_length=64)
    ref_id: str | None = Field(default=None, max_length=64)
    control_name: str | None = Field(default=None, max_length=200)
    control_type: str | None = Field(default=None, max_length=64)
    automation_id: str | None = Field(default=None, max_length=160)


class _SetControlValueReq(_ControlTargetReq):
    value: str = Field(..., max_length=4000)


class _SelectItemReq(_ControlTargetReq):
    item_name: str | None = Field(default=None, max_length=200)


class _KillSwitchReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str = Field(default="Emergency kill-switch engaged", min_length=1, max_length=300)


class _InspectVisualTargetReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target_description: str = Field(..., min_length=1, max_length=200)
    hwnd: int | None = Field(default=None, ge=1)
    min_confidence: float | None = Field(default=None, ge=0.5, le=0.99)


class _ClickVisualTargetReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    snapshot_id: str = Field(..., min_length=1, max_length=64)
    target_id: str = Field(..., min_length=1, max_length=64)


class WindowsCompanionService:
    """Container holding MOD-14 policy, kill-switch, native controller, UIA engine, and Vision engine."""

    def __init__(
        self,
        *,
        secret: str | bytes,
        policy: CompanionPolicy,
        action_timeout_seconds: float = 10.0,
        vision_backend: VisionPerceptionBackend | None = None,
        vision_min_confidence: float = DEFAULT_VISION_MIN_CONFIDENCE,
        vision_snapshot_ttl_seconds: float = DEFAULT_VISION_SNAPSHOT_TTL_SECONDS,
        vision_retention_dir: str | None = None,
        fs_approved_roots: dict[str, Path | str] | None = None,
        screen_artifact_dir: str | Path | None = None,
        screen_artifact_ttl_seconds: float = DEFAULT_SCREEN_ARTIFACT_TTL_SECONDS,
        screen_max_artifacts: int = DEFAULT_SCREEN_MAX_ARTIFACTS,
    ) -> None:
        validate_companion_secret(secret)
        self.authenticator = CompanionRequestAuthenticator(secret)
        self.policy = policy
        self.kill_switch = KillSwitchState()
        self.native = NativeWindowsController(policy=policy, kill_switch=self.kill_switch)
        self.process = WindowsProcessManager(
            policy=policy,
            kill_switch=self.kill_switch,
            native=self.native,
        )
        self.screen = WindowsScreenCaptureEngine(
            native=self.native,
            kill_switch=self.kill_switch,
            artifact_dir=screen_artifact_dir,
            artifact_ttl_seconds=screen_artifact_ttl_seconds,
            max_artifacts=screen_max_artifacts,
        )
        self.fs = GovernedFilesystemInspector(
            kill_switch=self.kill_switch,
            approved_roots=fs_approved_roots,
        )
        self.uia = WindowsUIAEngine(
            native=self.native,
            kill_switch=self.kill_switch,
            action_timeout_seconds=action_timeout_seconds,
        )
        self.vision = WindowsVisionEngine(
            native=self.native,
            kill_switch=self.kill_switch,
            backend=vision_backend,
            min_confidence=vision_min_confidence,
            snapshot_ttl_seconds=vision_snapshot_ttl_seconds,
            provider_timeout_seconds=action_timeout_seconds,
            screenshot_retention_dir=vision_retention_dir,
        )
        self.action_timeout_seconds = max(1.0, float(action_timeout_seconds))

    def close(self) -> None:
        self.screen.close()
        self.vision.close()
        self.uia.close()


def create_companion_app(service: WindowsCompanionService) -> FastAPI:
    """Build the authenticated localhost-only MOD-14 FastAPI application."""

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        log_event(
            _LOGGER,
            logging.INFO,
            "companion.started",
            "Started MOD-14 Windows Companion service",
            module="MOD-14",
            metadata={
                "allowed_apps": list(service.policy.allowed_app_names),
                "allowed_folder_count": len(service.policy.allowed_folders),
            },
        )
        try:
            yield
        finally:
            service.close()
            log_event(
                _LOGGER,
                logging.INFO,
                "companion.stopped",
                "Stopped MOD-14 Windows Companion service",
                module="MOD-14",
            )

    app = FastAPI(
        title="Orbi Windows Companion (MOD-14)",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.state.companion = service

    async def _authenticate(request: Request) -> tuple[AuthenticatedCaller, bytes]:
        # Enforce strict request body size ceiling before JSON parsing.
        content_len = request.headers.get("content-length")
        if content_len is not None:
            try:
                if int(content_len) > MAX_COMPANION_REQUEST_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail={
                            "error_code": "COMPANION_PAYLOAD_TOO_LARGE",
                            "message": f"Request exceeds maximum size of {MAX_COMPANION_REQUEST_BYTES} bytes",
                        },
                    )
            except ValueError:
                pass
        body = await request.body()
        if len(body) > MAX_COMPANION_REQUEST_BYTES:
            raise HTTPException(
                status_code=413,
                detail={
                    "error_code": "COMPANION_PAYLOAD_TOO_LARGE",
                    "message": f"Request exceeds maximum size of {MAX_COMPANION_REQUEST_BYTES} bytes",
                },
            )
        try:
            caller = service.authenticator.verify(
                method=request.method,
                path=request.url.path,
                headers=request.headers,
                body=body,
            )
        except CompanionSecurityError as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "companion.auth.rejected",
                f"Rejected companion request ({exc.error_code})",
                module="MOD-14",
                metadata={"path": request.url.path, "error_code": exc.error_code},
            )
            raise HTTPException(
                status_code=exc.status_code,
                detail={"error_code": exc.error_code, "message": str(exc)},
            ) from None
        return caller, body

    async def _execute_action(
        request: Request,
        action_name: str,
        model_cls: type[BaseModel],
        handler: Callable[[AuthenticatedCaller, Any], dict[str, Any]],
    ) -> JSONResponse:
        caller, body = await _authenticate(request)
        try:
            payload = model_cls.model_validate_json(body or b"{}")
        except Exception as exc:
            raise HTTPException(
                status_code=422,
                detail={"error_code": "COMPANION_INVALID_REQUEST", "message": str(exc)},
            ) from None

        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(handler, caller, payload),
                timeout=service.action_timeout_seconds + 5.0,
            )
        except asyncio.TimeoutError:
            log_event(
                _LOGGER,
                logging.WARNING,
                f"companion.{action_name}.timeout",
                f"Companion action {action_name} timed out",
                module="MOD-14",
                metadata={"tenant_id": str(caller.tenant_id), "user_id": str(caller.user_id)},
            )
            return JSONResponse(
                status_code=504,
                content={
                    "error_code": "DESKTOP_ACTION_TIMEOUT",
                    "message": f"Companion action {action_name} timed out",
                    "retryable": True,
                },
            )
        except (CompanionKillSwitchError, CompanionSecurityError) as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                f"companion.{action_name}.denied",
                f"Denied companion action {action_name} ({exc.error_code})",
                module="MOD-14",
                metadata={
                    "tenant_id": str(caller.tenant_id),
                    "user_id": str(caller.user_id),
                    "error_code": exc.error_code,
                },
            )
            return JSONResponse(
                status_code=exc.status_code,
                content={
                    "error_code": exc.error_code,
                    "message": str(exc),
                    "retryable": False,
                },
            )
        except CompanionOperationError as exc:
            log_event(
                _LOGGER,
                logging.INFO,
                f"companion.{action_name}.error",
                f"Companion action {action_name} failed ({exc.error_code})",
                module="MOD-14",
                metadata={
                    "tenant_id": str(caller.tenant_id),
                    "user_id": str(caller.user_id),
                    "error_code": exc.error_code,
                    "retryable": exc.retryable,
                },
            )
            return JSONResponse(
                status_code=exc.status_code,
                content={
                    "error_code": exc.error_code,
                    "message": str(exc),
                    "retryable": exc.retryable,
                },
            )

        # Audit metadata strictly without logging raw control text or secrets.
        audit_meta: dict[str, Any] = {
            "tenant_id": str(caller.tenant_id),
            "user_id": str(caller.user_id),
            "tier": result.get("tier"),
        }
        if "hwnd" in result:
            audit_meta["hwnd"] = result["hwnd"]
        elif isinstance(result.get("window"), dict):
            audit_meta["hwnd"] = result["window"].get("hwnd")
            audit_meta["process_name"] = result["window"].get("process_name")
        if "target_ref" in result:
            audit_meta["target_ref"] = result["target_ref"]
        if "value_length" in result:
            audit_meta["value_length"] = result["value_length"]
        if isinstance(result.get("artifact"), dict):
            art = result["artifact"]
            audit_meta["artifact_id"] = art.get("artifact_id")
            audit_meta["width"] = art.get("width")
            audit_meta["height"] = art.get("height")
            audit_meta["bytes_size"] = art.get("bytes_size")
            audit_meta["sha256"] = art.get("sha256")
        if "pid" in result:
            audit_meta["pid"] = result["pid"]
        if "operation" in result:
            audit_meta["operation"] = result["operation"]
        if "recycle_record_id" in result:
            audit_meta["recycle_record_id"] = result["recycle_record_id"]
        if isinstance(result.get("file_ref"), dict):
            audit_meta["root"] = result["file_ref"].get("root")
            audit_meta["relative_path"] = result["file_ref"].get("relative_path")
            audit_meta["returned_bytes"] = result.get("returned_bytes")
        log_event(
            _LOGGER,
            logging.INFO,
            f"companion.{action_name}.ok",
            f"Executed companion action {action_name}",
            module="MOD-14",
            metadata=audit_meta,
        )
        return JSONResponse(status_code=200, content=result)

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "orbi-companion",
            "kill_switch_active": service.kill_switch.snapshot()["active"],
        }

    @app.get("/v1/status")
    async def status(request: Request) -> dict[str, Any]:
        await _authenticate(request)
        tiers = ["NATIVE", "UIA"]
        if service.vision.is_enabled:
            tiers.append("VISION")
        return {
            "status": "ok",
            "service": "orbi-companion",
            "tiers_enabled": tiers,
            "kill_switch": service.kill_switch.snapshot(),
            "allowed_apps": list(service.policy.allowed_app_names),
            "allowed_folder_count": len(service.policy.allowed_folders),
            "owned_window_count": service.native.owned_window_count(),
            "vision": service.vision.status_summary(),
        }

    @app.post("/v1/windows/list")
    async def list_windows(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "list_windows",
            _ListWindowsReq,
            lambda c, p: service.native.list_windows(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                app_name=p.app_name,
                title_contains=p.title_contains,
                include_hidden=p.include_hidden,
                include_minimized=p.include_minimized,
                automation_only=p.automation_only,
            ),
        )

    @app.post("/v1/windows/inspect")
    async def inspect_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "inspect_window",
            _InspectWindowReq,
            lambda c, p: service.native.inspect_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/windows/launch")
    async def launch_app(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "launch_app",
            _LaunchAppReq,
            lambda c, p: service.native.launch_app(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                app_name=p.app_name,
                file_path=p.file_path,
                extra_args=p.extra_args,
                wait_timeout_seconds=p.wait_timeout_seconds,
            ),
        )

    @app.post("/v1/windows/activate")
    async def activate_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "activate_window",
            _WindowHandleReq,
            lambda c, p: service.native.activate_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/windows/minimize")
    async def minimize_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "minimize_window",
            _WindowHandleReq,
            lambda c, p: service.native.minimize_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/windows/maximize")
    async def maximize_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "maximize_window",
            _WindowHandleReq,
            lambda c, p: service.native.maximize_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/windows/restore")
    async def restore_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "restore_window",
            _WindowHandleReq,
            lambda c, p: service.native.restore_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/windows/move")
    async def move_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "move_window",
            _MoveWindowReq,
            lambda c, p: service.native.move_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                x=p.x,
                y=p.y,
            ),
        )

    @app.post("/v1/windows/resize")
    async def resize_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "resize_window",
            _ResizeWindowReq,
            lambda c, p: service.native.resize_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                width=p.width,
                height=p.height,
            ),
        )

    @app.post("/v1/windows/close")
    async def close_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "close_window",
            _WindowHandleReq,
            lambda c, p: service.native.close_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                wait_timeout_seconds=p.wait_timeout_seconds,
            ),
        )

    @app.post("/v1/uia/inspect")
    async def inspect_controls(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "inspect_controls",
            _InspectControlsReq,
            lambda c, p: service.uia.inspect_controls(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                max_controls=p.max_controls,
                control_type=p.control_type,
            ),
        )

    @app.post("/v1/uia/click")
    async def click_control(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "click_control",
            _ControlTargetReq,
            lambda c, p: service.uia.click_control(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                snapshot_id=p.snapshot_id,
                ref_id=p.ref_id,
                control_name=p.control_name,
                control_type=p.control_type,
                automation_id=p.automation_id,
            ),
        )

    @app.post("/v1/uia/focus")
    async def focus_control(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "focus_control",
            _ControlTargetReq,
            lambda c, p: service.uia.focus_control(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                snapshot_id=p.snapshot_id,
                ref_id=p.ref_id,
                control_name=p.control_name,
                control_type=p.control_type,
                automation_id=p.automation_id,
            ),
        )

    @app.post("/v1/uia/read")
    async def read_control(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "read_control",
            _ControlTargetReq,
            lambda c, p: service.uia.read_control(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                snapshot_id=p.snapshot_id,
                ref_id=p.ref_id,
                control_name=p.control_name,
                control_type=p.control_type,
                automation_id=p.automation_id,
            ),
        )

    @app.post("/v1/uia/set-value")
    async def set_control_value(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "set_control_value",
            _SetControlValueReq,
            lambda c, p: service.uia.set_control_value(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                value=p.value,
                snapshot_id=p.snapshot_id,
                ref_id=p.ref_id,
                control_name=p.control_name,
                control_type=p.control_type,
                automation_id=p.automation_id,
            ),
        )

    @app.post("/v1/uia/select-item")
    async def select_item(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "select_item",
            _SelectItemReq,
            lambda c, p: service.uia.select_item(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                item_name=p.item_name,
                snapshot_id=p.snapshot_id,
                ref_id=p.ref_id,
                control_name=p.control_name,
                control_type=p.control_type,
                automation_id=p.automation_id,
            ),
        )

    @app.post("/v1/vision/inspect")
    async def inspect_visual_target(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "inspect_visual_target",
            _InspectVisualTargetReq,
            lambda c, p: service.vision.inspect_visual_target(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                target_description=p.target_description,
                hwnd=p.hwnd,
                min_confidence=p.min_confidence,
            ),
        )

    @app.post("/v1/vision/click")
    async def click_visual_target(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "click_visual_target",
            _ClickVisualTargetReq,
            lambda c, p: service.vision.click_visual_target(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
                snapshot_id=p.snapshot_id,
                target_id=p.target_id,
            ),
        )

    @app.post("/v1/fs/list")
    async def fs_list_directory(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_list_directory",
            _FsListDirectoryReq,
            lambda _c, p: service.fs.list_directory(
                root=p.root,
                relative_path=p.relative_path,
                sort_by=p.sort_by,
                entry_type=p.entry_type,
                extension=p.extension,
                name_contains=p.name_contains,
                offset=p.offset,
                limit=p.limit,
            ),
        )

    @app.post("/v1/fs/search")
    async def fs_search(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_search",
            _FsSearchReq,
            lambda _c, p: service.fs.search(
                root=p.root,
                relative_path=p.relative_path,
                name_contains=p.name_contains,
                exact_name=p.exact_name,
                extension=p.extension,
                entry_type=p.entry_type,
                modified_after=p.modified_after,
                modified_before=p.modified_before,
                max_depth=p.max_depth,
                limit=p.limit,
                timeout_seconds=p.timeout_seconds,
            ),
        )

    @app.post("/v1/fs/metadata")
    async def fs_get_file_metadata(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_get_file_metadata",
            _FsGetMetadataReq,
            lambda _c, p: service.fs.get_file_metadata(
                root=p.root,
                relative_path=p.relative_path,
            ),
        )

    @app.post("/v1/fs/latest")
    async def fs_get_latest_file(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_get_latest_file",
            _FsGetLatestFileReq,
            lambda _c, p: service.fs.get_latest_file(
                root=p.root,
                relative_path=p.relative_path,
                extension=p.extension,
                include_directories=p.include_directories,
                limit=p.limit,
            ),
        )

    @app.post("/v1/fs/read")
    async def fs_read_file(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_read_file",
            _FsReadFileReq,
            lambda _c, p: service.fs.read_file(
                root=p.root,
                relative_path=p.relative_path,
                max_bytes=p.max_bytes,
                max_chars=p.max_chars,
            ),
        )

    @app.post("/v1/fs/read-range")
    async def fs_read_file_range(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_read_file_range",
            _FsReadFileRangeReq,
            lambda _c, p: service.fs.read_file_range(
                root=p.root,
                relative_path=p.relative_path,
                offset_bytes=p.offset_bytes,
                max_bytes=p.max_bytes,
                start_line=p.start_line,
                max_lines=p.max_lines,
                expected_target_fingerprint=p.expected_target_fingerprint,
                expected_content_sha256=p.expected_content_sha256,
            ),
        )

    @app.post("/v1/fs/preview")
    async def fs_preview_operation(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_preview_operation",
            _FsPreviewReq,
            lambda c, p: service.fs.preview_operation(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                operation=p.operation,
                arguments=p.arguments,
            ),
        )

    @app.post("/v1/fs/copy")
    async def fs_copy(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_copy",
            _FsCopyMoveReq,
            lambda _c, p: service.fs.copy_entry(
                source_root=p.source_root,
                source_relative_path=p.source_relative_path,
                destination_root=p.destination_root,
                destination_relative_path=p.destination_relative_path,
                overwrite=p.overwrite,
                expected_target_fingerprint=p.expected_target_fingerprint,
                expected_destination_fingerprint=p.expected_destination_fingerprint,
            ),
        )

    @app.post("/v1/fs/move")
    async def fs_move(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_move",
            _FsCopyMoveReq,
            lambda _c, p: service.fs.move_entry(
                source_root=p.source_root,
                source_relative_path=p.source_relative_path,
                destination_root=p.destination_root,
                destination_relative_path=p.destination_relative_path,
                overwrite=p.overwrite,
                expected_target_fingerprint=p.expected_target_fingerprint,
                expected_destination_fingerprint=p.expected_destination_fingerprint,
            ),
        )

    @app.post("/v1/fs/rename")
    async def fs_rename(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_rename",
            _FsRenameReq,
            lambda _c, p: service.fs.rename_entry(
                root=p.root,
                relative_path=p.relative_path,
                new_name=p.new_name,
                overwrite=p.overwrite,
                expected_target_fingerprint=p.expected_target_fingerprint,
                expected_destination_fingerprint=p.expected_destination_fingerprint,
            ),
        )

    @app.post("/v1/fs/delete-file")
    async def fs_delete_file(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_delete_file",
            _FsDeleteFileReq,
            lambda c, p: service.fs.delete_file(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                root=p.root,
                relative_path=p.relative_path,
                expected_target_fingerprint=p.expected_target_fingerprint,
            ),
        )

    @app.post("/v1/fs/delete-directory")
    async def fs_delete_directory(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_delete_directory",
            _FsDeleteDirectoryReq,
            lambda c, p: service.fs.delete_directory(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                root=p.root,
                relative_path=p.relative_path,
                recursive=p.recursive,
                expected_target_fingerprint=p.expected_target_fingerprint,
            ),
        )

    @app.post("/v1/fs/restore")
    async def fs_restore_from_recycle_bin(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "fs_restore_from_recycle_bin",
            _FsRestoreReq,
            lambda c, p: service.fs.restore_from_recycle_bin(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                recycle_record_id=p.recycle_record_id,
                root=p.root,
                relative_path=p.relative_path,
                expected_target_fingerprint=p.expected_target_fingerprint,
            ),
        )

    @app.post("/v1/process/list")
    async def process_list(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_list",
            _ProcessListReq,
            lambda c, p: service.process.list_processes(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                name_contains=p.name_contains,
                status=p.status,
                offset=p.offset,
                limit=p.limit,
            ),
        )

    @app.post("/v1/process/inspect")
    async def process_inspect(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_inspect",
            _ProcessInspectReq,
            lambda c, p: service.process.inspect_process(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                pid=p.pid,
            ),
        )

    @app.post("/v1/process/find")
    async def process_find_by_name(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_find_by_name",
            _ProcessFindByNameReq,
            lambda c, p: service.process.find_by_name(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                name=p.name,
                match_mode=p.match_mode,
                limit=p.limit,
            ),
        )

    @app.post("/v1/process/metrics")
    async def process_get_metrics(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_get_metrics",
            _ProcessMetricsReq,
            lambda c, p: service.process.get_metrics(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                pid=p.pid,
                sample_interval_ms=p.sample_interval_ms,
            ),
        )

    @app.post("/v1/process/wait")
    async def process_wait(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_wait",
            _ProcessWaitReq,
            lambda c, p: service.process.wait_for_process(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                condition=p.condition,
                pid=p.pid,
                process_name=p.process_name,
                expected_create_time_filetime=p.expected_create_time_filetime,
                timeout_seconds=p.timeout_seconds,
                poll_interval_ms=p.poll_interval_ms,
            ),
        )

    @app.post("/v1/process/terminate")
    async def process_terminate(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "process_terminate",
            _ProcessTerminateReq,
            lambda c, p: service.process.terminate_process(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                pid=p.pid,
                expected_process_name=p.expected_process_name,
                expected_create_time_filetime=p.expected_create_time_filetime,
                force=p.force,
                confirm_force=p.confirm_force,
                graceful_timeout_seconds=p.graceful_timeout_seconds,
            ),
        )

    @app.post("/v1/screen/monitors")
    async def screen_get_monitors(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "screen_get_monitors",
            _ScreenMonitorsReq,
            lambda _c, _p: service.screen.get_monitors(),
        )

    @app.post("/v1/screen/capture")
    async def screen_capture_desktop(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "screen_capture",
            _ScreenCaptureDesktopReq,
            lambda c, p: service.screen.capture_desktop(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                monitor_index=p.monitor_index,
            ),
        )

    @app.post("/v1/screen/capture-window")
    async def screen_capture_window(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "screen_capture_window",
            _ScreenCaptureWindowReq,
            lambda c, p: service.screen.capture_window(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                hwnd=p.hwnd,
            ),
        )

    @app.post("/v1/screen/capture-region")
    async def screen_capture_region(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "screen_capture_region",
            _ScreenCaptureRegionReq,
            lambda c, p: service.screen.capture_region(
                tenant_id=c.tenant_id,
                user_id=c.user_id,
                left=p.left,
                top=p.top,
                width=p.width,
                height=p.height,
            ),
        )

    @app.get("/v1/screen/artifacts/{artifact_id}")
    async def screen_retrieve_artifact(artifact_id: str, request: Request) -> Response:
        caller, _ = await _authenticate(request)
        try:
            data, meta = await asyncio.to_thread(
                service.screen.retrieve_artifact,
                tenant_id=caller.tenant_id,
                user_id=caller.user_id,
                artifact_id=artifact_id,
            )
        except (CompanionKillSwitchError, CompanionSecurityError) as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={"error_code": exc.error_code, "message": str(exc), "retryable": False},
            )
        except CompanionOperationError as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={"error_code": exc.error_code, "message": str(exc), "retryable": exc.retryable},
            )
        log_event(
            _LOGGER,
            logging.INFO,
            "companion.screen_artifact.retrieved",
            "Retrieved owner-scoped screenshot artifact",
            module="MOD-14",
            metadata={
                "tenant_id": str(caller.tenant_id),
                "user_id": str(caller.user_id),
                "artifact_id": meta["artifact_id"],
                "bytes_size": meta["bytes_size"],
                "sha256": meta["sha256"],
            },
        )
        return Response(
            content=data,
            media_type=str(meta.get("content_type") or "image/png"),
            headers={
                "X-Orbi-Artifact-Id": str(meta["artifact_id"]),
                "X-Orbi-Artifact-Sha256": str(meta["sha256"]),
                "X-Orbi-Artifact-Width": str(meta["width"]),
                "X-Orbi-Artifact-Height": str(meta["height"]),
            },
        )

    @app.post("/v1/kill-switch")
    async def engage_kill_switch(request: Request) -> JSONResponse:
        return await _execute_action(
            request,
            "kill_switch",
            _KillSwitchReq,
            lambda c, p: {
                "tier": "NATIVE",
                "kill_switch": service.kill_switch.engage(
                    reason=p.reason,
                    activated_by=f"user:{c.user_id}",
                ),
            },
        )

    return app


def run_companion_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    secret: str,
    allowed_apps: str | None = None,
    allowed_folders: str | None = None,
    action_timeout_seconds: float = 10.0,
    allow_python_test_harness_scripts: bool = False,
    vision_provider: str = "disabled",
    vision_model: str | None = None,
    vision_base_url: str | None = None,
    vision_api_key: str | None = None,
    vision_allow_external: bool = False,
    vision_min_confidence: float = DEFAULT_VISION_MIN_CONFIDENCE,
    vision_snapshot_ttl_seconds: float = DEFAULT_VISION_SNAPSHOT_TTL_SECONDS,
    vision_retention_dir: str | None = None,
    fs_approved_roots: dict[str, Path | str] | None = None,
) -> None:
    """Validate localhost bind and launch the standalone uvicorn companion server."""
    import uvicorn

    bind_host = validate_loopback_bind_host(host)
    validate_companion_secret(secret)
    policy = CompanionPolicy(
        allowed_apps=allowed_apps,
        allowed_folders=allowed_folders,
        allow_python_test_harness_scripts=allow_python_test_harness_scripts,
    )
    vision_backend = build_vision_backend(
        provider=vision_provider,
        model=vision_model,
        base_url=vision_base_url,
        api_key=vision_api_key,
        allow_external=vision_allow_external,
    )
    service = WindowsCompanionService(
        secret=secret,
        policy=policy,
        action_timeout_seconds=action_timeout_seconds,
        vision_backend=vision_backend,
        vision_min_confidence=vision_min_confidence,
        vision_snapshot_ttl_seconds=vision_snapshot_ttl_seconds,
        vision_retention_dir=vision_retention_dir,
        fs_approved_roots=fs_approved_roots,
    )
    app = create_companion_app(service)
    log_event(
        _LOGGER,
        logging.INFO,
        "companion.started",
        f"Windows Companion listening on http://{bind_host}:{int(port)}",
        module="MOD-14",
        metadata={
            "host": bind_host,
            "port": int(port),
            "allowed_apps": list(policy.allowed_app_names),
            "vision_provider": vision_backend.provider_name,
        },
    )
    uvicorn.run(app, host=bind_host, port=int(port), log_level="warning")


def _load_companion_env(env_file: str | None) -> dict[str, str]:
    """Load non-empty key/value defaults from ``.env`` (``os.environ`` always takes precedence)."""
    merged: dict[str, str] = {}
    if env_file:
        path = Path(env_file)
        if path.is_file():
            for k, v in dotenv_values(path).items():
                if k and v is not None:
                    merged[str(k)] = str(v)
    for k, v in os.environ.items():
        merged[k] = v
    return merged


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``orbi-companion``."""
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument("--env-file", default=".env")
    pre_parser.add_argument("--no-env-file", action="store_true", default=False)
    pre_args, _ = pre_parser.parse_known_args(argv)
    env = _load_companion_env(None if pre_args.no_env_file else pre_args.env_file)

    parser = argparse.ArgumentParser(
        prog="orbi-companion",
        description="Orbi MOD-14 standalone local Windows Companion (Zone 3: Native + UIA).",
    )
    parser.add_argument(
        "--env-file",
        default=".env",
        help="Path to .env file for defaults (default: .env in working directory; os.environ overrides).",
    )
    parser.add_argument(
        "--no-env-file",
        action="store_true",
        default=False,
        help="Do not load defaults from .env; read only process environment and CLI flags.",
    )
    parser.add_argument(
        "--host",
        default=env.get("ORBI_WINDOWS_COMPANION_HOST", "127.0.0.1"),
        help="Local loopback bind host (default: 127.0.0.1; non-loopback rejected).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(env.get("ORBI_WINDOWS_COMPANION_PORT", "8765")),
        help="Local TCP port (default: 8765).",
    )
    parser.add_argument(
        "--secret",
        default=env.get("ORBI_WINDOWS_COMPANION_SECRET", ""),
        help="Shared HMAC secret (>=16 chars; defaults to ORBI_WINDOWS_COMPANION_SECRET).",
    )
    parser.add_argument(
        "--allowed-apps",
        default=env.get("ORBI_WINDOWS_ALLOWED_APPS"),
        help="Comma-separated allowlisted apps (e.g. 'notepad.exe,calc.exe').",
    )
    parser.add_argument(
        "--allowed-folders",
        default=env.get("ORBI_WINDOWS_ALLOWED_FOLDERS"),
        help="Semicolon-separated allowlisted folder roots.",
    )
    parser.add_argument(
        "--action-timeout",
        type=float,
        default=float(env.get("ORBI_WINDOWS_ACTION_TIMEOUT_SECONDS", "10.0")),
        help="Per-action UIA/Vision timeout in seconds (default: 10.0).",
    )
    parser.add_argument(
        "--vision-provider",
        default=env.get("ORBI_WINDOWS_VISION_PROVIDER", "disabled"),
        help="Tier-3 vision backend ('disabled', 'ollama', 'openai_compatible', 'google_genai', 'local_color_region').",
    )
    parser.add_argument(
        "--vision-model",
        default=env.get("ORBI_WINDOWS_VISION_MODEL"),
        help="Model name for the configured Tier-3 vision provider.",
    )
    parser.add_argument(
        "--vision-base-url",
        default=env.get("ORBI_WINDOWS_VISION_BASE_URL"),
        help="Base URL for Ollama or OpenAI-compatible vision provider.",
    )
    parser.add_argument(
        "--vision-min-confidence",
        type=float,
        default=float(env.get("ORBI_WINDOWS_VISION_MIN_CONFIDENCE", "0.85")),
        help="Minimum confidence floor for Vision clicks (default: 0.85).",
    )
    parser.add_argument(
        "--vision-snapshot-ttl",
        type=float,
        default=float(env.get("ORBI_WINDOWS_VISION_SNAPSHOT_TTL_SECONDS", "30.0")),
        help="Maximum screenshot freshness lifetime in seconds (default: 30.0).",
    )
    parser.add_argument(
        "--vision-retention-dir",
        default=env.get("ORBI_WINDOWS_VISION_RETENTION_DIR"),
        help="Optional bounded directory for temporary vision screenshots (default: memory-only).",
    )
    parser.add_argument(
        "--vision-allow-external",
        action="store_true",
        default=env.get("ORBI_WINDOWS_VISION_ALLOW_EXTERNAL", "").strip().lower()
        in ("1", "true", "yes"),
        help="Explicit opt-in permitting screenshots to be sent to a configured remote vision provider.",
    )
    parser.add_argument(
        "--allow-test-harness-scripts",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--fs-roots-override",
        default=None,
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args(argv)

    fs_roots_map: dict[str, Path | str] | None = None
    if args.fs_roots_override:
        parsed_roots: dict[str, Path | str] = {}
        for item in str(args.fs_roots_override).split(";"):
            if "=" in item:
                k, v = item.split("=", 1)
                if k.strip() and v.strip():
                    parsed_roots[k.strip().lower()] = v.strip()
        if parsed_roots:
            fs_roots_map = parsed_roots

    vision_api_key = env.get("ORBI_WINDOWS_VISION_API_KEY", "").strip() or None
    secrets_to_mask = tuple(s for s in (args.secret, vision_api_key) if s)
    configure_logging(
        OrbiSettings(_env_file=None, log_to_file=False, log_to_console=True),
        extra_secrets=secrets_to_mask,
    )
    if secrets_to_mask:
        register_log_secrets(secrets_to_mask)
    try:
        run_companion_server(
            host=args.host,
            port=args.port,
            secret=args.secret,
            allowed_apps=args.allowed_apps,
            allowed_folders=args.allowed_folders,
            action_timeout_seconds=args.action_timeout,
            allow_python_test_harness_scripts=bool(args.allow_test_harness_scripts),
            vision_provider=args.vision_provider,
            vision_model=args.vision_model,
            vision_base_url=args.vision_base_url,
            vision_api_key=vision_api_key,
            vision_allow_external=bool(args.vision_allow_external),
            vision_min_confidence=args.vision_min_confidence,
            vision_snapshot_ttl_seconds=args.vision_snapshot_ttl,
            vision_retention_dir=args.vision_retention_dir,
            fs_approved_roots=fs_roots_map,
        )
    except CompanionSecurityError as exc:
        print(f"ERROR [{exc.error_code}]: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
