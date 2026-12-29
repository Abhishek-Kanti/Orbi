"""FastAPI entry point, owner-scoped local API, Telegram webhook, and CLI for Orbi v0.1."""

from __future__ import annotations

import asyncio
import hmac
import sys
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any, Literal
from uuid import UUID

import uvicorn
from aiogram.types import Update
from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError

from orbi.app.cli import run_cli
from orbi.app.container import OrbiRuntimeContainer
from orbi.app.local_chat import (
    LocalChatAuthzUnavailableError,
    LocalChatNotFoundError,
    LocalChatService,
    LocalChatUnauthorizedError,
    LocalChatValidationError,
)
from orbi.config import OrbiSettings, get_settings
from orbi.logging_config import configure_logging
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod03_tasks import (
    TERMINAL_TASK_STATUSES,
    InteractionAuthorizationError,
    InteractionNotFoundError,
    InvalidTaskStateTransitionError,
    OptimisticLockError,
    TaskStatus,
)
from orbi.modules.mod04_runtime import ModelAdapterPort
from orbi.modules.mod13_browser import PlaywrightBrowserManager
from orbi.modules.mod14_windows import WindowsCompanionClient
from orbi.modules.mod18_delivery import ChannelSenderPort
from orbi.modules.mod19_noca import NocaCommandTransport

_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})
_TERMINAL_OR_WAITING_VALUES: frozenset[str] = frozenset(
    {*(s.value for s in TERMINAL_TASK_STATUSES), TaskStatus.WAITING_FOR_USER.value}
)


class LocalChatRequest(BaseModel):
    """Request payload for ``POST /api/v1/chat``."""

    message: str = Field(min_length=1, max_length=32_000)
    session_id: str | None = Field(default="default", max_length=128)
    wait: bool = Field(default=True)
    timeout_seconds: float = Field(default=60.0, gt=0.0, le=180.0)


class LocalInteractionRespondRequest(BaseModel):
    """Request payload for ``POST /api/v1/interactions/{interaction_id}/respond``."""

    decision: Literal["APPROVE", "REJECT"] | None = Field(default=None)
    selected_option_id: str | None = Field(default=None, max_length=64)
    answer: str | None = Field(default=None, max_length=8000)
    response_payload: dict[str, Any] | None = Field(default=None)
    expected_interaction_version: int | None = Field(default=None, ge=1)
    wait: bool = Field(default=False)
    timeout_seconds: float = Field(default=60.0, gt=0.0, le=180.0)


def _is_loopback_host(host: str | None) -> bool:
    return (host or "").strip().lower() in _LOOPBACK_HOSTS


def _enforce_local_api_access(request: Request, settings: OrbiSettings) -> None:
    """Enforce bearer token (if configured or non-loopback) and loopback-only local access."""
    expected_token = (
        settings.local_api_token.get_secret_value().strip()
        if settings.local_api_token is not None
        else ""
    )
    if expected_token:
        auth_header = request.headers.get("Authorization", "")
        scheme, _, provided = auth_header.partition(" ")
        if (
            scheme.lower() != "bearer"
            or not provided
            or not hmac.compare_digest(provided.strip(), expected_token)
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing local API bearer token",
            )
        return

    if not _is_loopback_host(settings.api_host):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="ORBI_LOCAL_API_TOKEN is required when api_host is non-loopback",
        )

    client_host = request.client.host if request.client is not None else ""
    if client_host not in (*_LOOPBACK_HOSTS, "testclient"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Local API accepts loopback clients only unless ORBI_LOCAL_API_TOKEN is set",
        )


def _require_local_chat_service(runtime_container: OrbiRuntimeContainer) -> LocalChatService:
    if runtime_container.local_chat_service is None or not runtime_container.is_started:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Orbi local chat service is not initialized",
        )
    return runtime_container.local_chat_service


async def _wait_for_task_settlement(
    local_chat: LocalChatService,
    *,
    task_id: UUID,
    timeout_seconds: float,
    baseline_delivery_count: int = 0,
    expected_min_receipts: int = 1,
) -> tuple[dict[str, Any], bool]:
    """Poll owner-scoped task view until terminal/WAITING_FOR_USER and MOD-18 local receipt."""
    deadline = time.monotonic() + float(timeout_seconds)
    delivery_grace_deadline: float | None = None
    view = await asyncio.to_thread(local_chat.get_task_view, task_id)

    while True:
        status_val = view["status"]
        local_sent = [
            d
            for d in view["deliveries"]
            if d["channel"] == "local" and d["status"] == "SENT"
        ]
        settled = status_val in _TERMINAL_OR_WAITING_VALUES
        has_new_delivery = len(local_sent) >= max(expected_min_receipts, baseline_delivery_count + 1)
        if settled:
            if has_new_delivery:
                return view, False
            now = time.monotonic()
            if delivery_grace_deadline is None:
                delivery_grace_deadline = min(deadline, now + 1.5)
            if now >= delivery_grace_deadline:
                return view, False
        if time.monotonic() >= deadline:
            return view, True
        await asyncio.sleep(0.05)
        view = await asyncio.to_thread(local_chat.get_task_view, task_id)


def create_app(
    *,
    settings: OrbiSettings | None = None,
    model_adapter: ModelAdapterPort | None = None,
    channel_sender: ChannelSenderPort | None = None,
    browser_manager: PlaywrightBrowserManager | None = None,
    windows_companion_client: WindowsCompanionClient | None = None,
    noca_transport: NocaCommandTransport | None = None,
    container: OrbiRuntimeContainer | None = None,
) -> FastAPI:
    """Construct the FastAPI v0.1 Orbi Core application with clean lifecycle management."""
    resolved_settings = settings or get_settings()
    runtime_container = container or OrbiRuntimeContainer(
        resolved_settings,
        model_adapter=model_adapter,
        channel_sender=channel_sender,
        browser_manager=browser_manager,
        windows_companion_client=windows_companion_client,
        noca_transport=noca_transport,
    )

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
        await runtime_container.start()
        app.state.container = runtime_container
        try:
            yield
        finally:
            await runtime_container.stop()

    app = FastAPI(
        title="Orbi Core v0.1",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.state.container = runtime_container

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "orbi"}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        report = await asyncio.to_thread(runtime_container.check_readiness)
        code = status.HTTP_200_OK if report["ready"] else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(status_code=code, content=report)

    @app.get("/api/v1/status")
    async def local_status(request: Request) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        report = await asyncio.to_thread(runtime_container.get_status_report)
        code = status.HTTP_200_OK if report["ready"] else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(status_code=code, content=report)

    @app.post("/api/v1/chat")
    async def local_chat_submit(
        body: LocalChatRequest,
        request: Request,
    ) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        try:
            submission = await asyncio.to_thread(
                local_chat.submit_message,
                body.message,
                session_id=body.session_id,
            )
        except LocalChatValidationError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None
        except LocalChatUnauthorizedError as exc:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from None
        except LocalChatAuthzUnavailableError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from None

        if not body.wait:
            view = await asyncio.to_thread(local_chat.get_task_view, submission.task.task_id)
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content={
                    **view,
                    "correlation_id": str(submission.correlation_id),
                    "timed_out": False,
                },
            )

        view, timed_out = await _wait_for_task_settlement(
            local_chat,
            task_id=submission.task.task_id,
            timeout_seconds=body.timeout_seconds,
            baseline_delivery_count=0,
            expected_min_receipts=1,
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                **view,
                "correlation_id": str(submission.correlation_id),
                "timed_out": timed_out,
            },
        )

    @app.get("/api/v1/tasks/{task_id}")
    async def local_get_task(task_id: UUID, request: Request) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        try:
            view = await asyncio.to_thread(local_chat.get_task_view, task_id)
        except LocalChatNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from None
        return JSONResponse(status_code=status.HTTP_200_OK, content=view)

    @app.get("/api/v1/interactions")
    async def local_list_interactions(
        request: Request,
        session_id: str | None = Query(default=None, max_length=128),
        task_id: UUID | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        items = await asyncio.to_thread(
            local_chat.list_pending_interactions,
            session_id=session_id,
            task_id=task_id,
            limit=limit,
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"interactions": items, "count": len(items)},
        )

    @app.post("/api/v1/interactions/{interaction_id}/respond")
    async def local_respond_interaction(
        interaction_id: UUID,
        body: LocalInteractionRespondRequest,
        request: Request,
    ) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)

        baseline_deliveries = 0
        if body.wait:
            try:
                existing_inter = (
                    await asyncio.to_thread(
                        runtime_container.task_manager.get_interaction, interaction_id
                    )
                    if runtime_container.task_manager is not None
                    else None
                )
                if (
                    existing_inter is not None
                    and existing_inter.tenant_id == local_chat.owner.tenant_id
                ):
                    prior_view = await asyncio.to_thread(
                        local_chat.get_task_view, existing_inter.task_id
                    )
                    baseline_deliveries = sum(
                        1
                        for d in prior_view["deliveries"]
                        if d["channel"] == "local" and d["status"] == "SENT"
                    )
            except LocalChatNotFoundError:
                pass

        try:
            result = await asyncio.to_thread(
                local_chat.respond_to_interaction,
                interaction_id=interaction_id,
                decision=body.decision,
                selected_option_id=body.selected_option_id,
                answer=body.answer,
                response_payload=body.response_payload,
                expected_interaction_version=body.expected_interaction_version,
            )
        except (LocalChatNotFoundError, InteractionNotFoundError) as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from None
        except InteractionAuthorizationError as exc:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from None
        except (LocalChatValidationError, ValueError) as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None
        except (OptimisticLockError, InvalidTaskStateTransitionError) as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from None

        if body.wait and result.get("resume_event_id") is not None:
            task_view, timed_out = await _wait_for_task_settlement(
                local_chat,
                task_id=UUID(result["task_id"]),
                timeout_seconds=body.timeout_seconds,
                baseline_delivery_count=baseline_deliveries,
                expected_min_receipts=baseline_deliveries + 1,
            )
            result["task"] = task_view
            result["timed_out"] = timed_out

        return JSONResponse(status_code=status.HTTP_200_OK, content=result)

    @app.post("/webhooks/telegram")
    async def telegram_webhook(request: Request) -> JSONResponse:
        expected_secret = (
            runtime_container.settings.telegram_webhook_secret.get_secret_value()
            if runtime_container.settings.telegram_webhook_secret is not None
            else None
        )
        if expected_secret:
            provided = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
            if not provided or not hmac.compare_digest(provided, expected_secret):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Invalid webhook secret token",
                )

        if runtime_container.telegram_ingress is None or not runtime_container.is_started:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Orbi runtime not initialized",
            )

        try:
            raw_payload: Any = await request.json()
            update = Update.model_validate(raw_payload)
        except (ValueError, ValidationError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid Telegram update payload",
            ) from None

        result = await asyncio.to_thread(
            runtime_container.telegram_ingress.handle_update,
            update,
        )
        if result.outcome == IngressOutcome.AUTHZ_UNAVAILABLE:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "ok": False,
                    "outcome": result.outcome.value,
                    "update_id": result.update_id,
                    "trace_id": str(result.trace_id) if result.trace_id else None,
                    "correlation_id": str(result.correlation_id),
                },
            )

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "ok": result.outcome == IngressOutcome.ACCEPTED or result.duplicate_update,
                "outcome": result.outcome.value,
                "update_id": result.update_id,
                "duplicate": result.duplicate_update,
                "task_id": str(result.task_id) if result.task_id else None,
                "trace_id": str(result.trace_id) if result.trace_id else None,
                "correlation_id": str(result.correlation_id),
            },
        )

    return app


def _serve_runtime() -> None:
    """Start the FastAPI + MOD-03/04/18 workers + optional Telegram bot server."""
    settings = get_settings()
    configure_logging(settings)
    app = create_app(settings=settings)
    uvicorn.run(
        app,
        host=settings.api_host,
        port=settings.api_port,
        log_level=settings.log_level.lower(),
        log_config=None,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entry point supporting ``orbi [serve|status|chat]`` (defaults to ``serve``)."""
    code = run_cli(argv=argv, serve_fn=_serve_runtime)
    if code != 0:
        sys.exit(code)


if __name__ == "__main__":
    main()
