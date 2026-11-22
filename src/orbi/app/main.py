"""FastAPI entry point and Telegram webhook/health HTTP endpoints for Orbi v0.1."""

from __future__ import annotations

import asyncio
import hmac
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from aiogram.types import Update
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings, get_settings
from orbi.logging_config import configure_logging
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod04_runtime import ModelAdapterPort
from orbi.modules.mod18_delivery import ChannelSenderPort


def create_app(
    *,
    settings: OrbiSettings | None = None,
    model_adapter: ModelAdapterPort | None = None,
    channel_sender: ChannelSenderPort | None = None,
    container: OrbiRuntimeContainer | None = None,
) -> FastAPI:
    """Construct the FastAPI v0.1 Orbi Core application with clean lifecycle management."""
    resolved_settings = settings or get_settings()
    runtime_container = container or OrbiRuntimeContainer(
        resolved_settings,
        model_adapter=model_adapter,
        channel_sender=channel_sender,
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


def main() -> None:
    """CLI entry point starting FastAPI + MOD-03/04/18 workers + optional Telegram bot."""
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


if __name__ == "__main__":
    main()
