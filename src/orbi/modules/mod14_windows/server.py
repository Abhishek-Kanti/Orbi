"""MOD-14: Standalone local Windows Companion FastAPI/Uvicorn service (Zone 3)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from orbi.config import OrbiSettings
from orbi.logging_config import configure_logging, log_event, register_log_secrets
from orbi.modules.mod14_windows.native_win32 import NativeWindowsController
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

_LOGGER = logging.getLogger("orbi.mod14_windows")


class _ListWindowsReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    app_name: str | None = Field(default=None, max_length=128)
    title_contains: str | None = Field(default=None, max_length=200)


class _InspectWindowReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int | None = Field(default=None, ge=1)


class _LaunchAppReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    app_name: str = Field(..., min_length=1, max_length=128)
    file_path: str | None = Field(default=None, max_length=512)
    extra_args: list[str] = Field(default_factory=list, max_length=4)
    wait_timeout_seconds: float = Field(default=8.0, ge=1.0, le=20.0)


class _WindowHandleReq(BaseModel):
    model_config = ConfigDict(extra="forbid")
    hwnd: int = Field(..., ge=1)
    wait_timeout_seconds: float = Field(default=3.0, ge=0.3, le=10.0)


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


class WindowsCompanionService:
    """Container holding MOD-14 policy, kill-switch, native controller, and UIA engine."""

    def __init__(
        self,
        *,
        secret: str | bytes,
        policy: CompanionPolicy,
        action_timeout_seconds: float = 10.0,
    ) -> None:
        validate_companion_secret(secret)
        self.authenticator = CompanionRequestAuthenticator(secret)
        self.policy = policy
        self.kill_switch = KillSwitchState()
        self.native = NativeWindowsController(policy=policy, kill_switch=self.kill_switch)
        self.uia = WindowsUIAEngine(
            native=self.native,
            kill_switch=self.kill_switch,
            action_timeout_seconds=action_timeout_seconds,
        )
        self.action_timeout_seconds = max(1.0, float(action_timeout_seconds))

    def close(self) -> None:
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
        return {
            "status": "ok",
            "service": "orbi-companion",
            "tiers_enabled": ["NATIVE", "UIA"],
            "kill_switch": service.kill_switch.snapshot(),
            "allowed_apps": list(service.policy.allowed_app_names),
            "allowed_folder_count": len(service.policy.allowed_folders),
            "owned_window_count": service.native.owned_window_count(),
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
    service = WindowsCompanionService(
        secret=secret,
        policy=policy,
        action_timeout_seconds=action_timeout_seconds,
    )
    app = create_companion_app(service)
    uvicorn.run(app, host=bind_host, port=int(port), log_level="warning")


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``orbi-companion``."""
    parser = argparse.ArgumentParser(
        prog="orbi-companion",
        description="Orbi MOD-14 standalone local Windows Companion (Zone 3: Native + UIA).",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("ORBI_WINDOWS_COMPANION_HOST", "127.0.0.1"),
        help="Local loopback bind host (default: 127.0.0.1; non-loopback rejected).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("ORBI_WINDOWS_COMPANION_PORT", "8765")),
        help="Local TCP port (default: 8765).",
    )
    parser.add_argument(
        "--secret",
        default=os.environ.get("ORBI_WINDOWS_COMPANION_SECRET", ""),
        help="Shared HMAC secret (>=16 chars; defaults to ORBI_WINDOWS_COMPANION_SECRET).",
    )
    parser.add_argument(
        "--allowed-apps",
        default=os.environ.get("ORBI_WINDOWS_ALLOWED_APPS"),
        help="Comma-separated allowlisted apps (e.g. 'notepad.exe,calc.exe').",
    )
    parser.add_argument(
        "--allowed-folders",
        default=os.environ.get("ORBI_WINDOWS_ALLOWED_FOLDERS"),
        help="Semicolon-separated allowlisted folder roots.",
    )
    parser.add_argument(
        "--action-timeout",
        type=float,
        default=float(os.environ.get("ORBI_WINDOWS_ACTION_TIMEOUT_SECONDS", "10.0")),
        help="Per-action UIA timeout in seconds (default: 10.0).",
    )
    parser.add_argument(
        "--allow-test-harness-scripts",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args(argv)

    configure_logging(
        OrbiSettings(_env_file=None, log_to_file=False, log_to_console=True),
        extra_secrets=(args.secret,) if args.secret else (),
    )
    if args.secret:
        register_log_secrets((args.secret,))
    try:
        run_companion_server(
            host=args.host,
            port=args.port,
            secret=args.secret,
            allowed_apps=args.allowed_apps,
            allowed_folders=args.allowed_folders,
            action_timeout_seconds=args.action_timeout,
            allow_python_test_harness_scripts=bool(args.allow_test_harness_scripts),
        )
    except CompanionSecurityError as exc:
        print(f"ERROR [{exc.error_code}]: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
