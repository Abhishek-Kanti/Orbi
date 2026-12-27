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


class DreamingTriggerRequest(BaseModel):
    """Request payload for ``POST /api/v1/dreaming/cycles``."""

    idempotency_key: str = Field(min_length=1, max_length=256)
    window_hours: int = Field(default=24, ge=1, le=720)
    wait: bool = Field(default=False)


class DreamingConfigUpdateRequest(BaseModel):
    """Request payload for ``PUT /api/v1/dreaming/config``."""

    enabled: bool | None = Field(default=None)
    auto_schedule_enabled: bool | None = Field(default=None)
    frequency_minutes: int | None = Field(default=None, ge=15, le=10080)
    missed_window_policy: Literal["run_once", "skip"] | None = Field(default=None)
    max_cycles_per_day: int | None = Field(default=None, ge=1, le=48)
    schedule_timezone: str | None = Field(default=None, max_length=64)


class DreamingProposalDecisionRequest(BaseModel):
    """Request payload for ``POST /api/v1/dreaming/proposals/{candidate_id}/approve|reject``."""

    reason: str = Field(default="User reviewed proposal", min_length=1, max_length=500)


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

    def _dreaming_auth_ctx(local_chat: LocalChatService) -> Any:
        from orbi.modules.mod10_memory.models import MemoryAuthContext

        return MemoryAuthContext(
            tenant_id=local_chat.owner.tenant_id,
            actor_user_id=local_chat.owner.owner_user_id,
            actor_principal=local_chat.owner.owner_principal,
        )

    @app.post("/api/v1/dreaming/cycles")
    async def dreaming_trigger_cycle(
        body: DreamingTriggerRequest,
        request: Request,
    ) -> JSONResponse:
        from datetime import datetime, timedelta, timezone
        from orbi.modules.mod11_dreaming import (
            CycleInProgressError,
            DailyQuotaExceededError,
            DreamingDisabledError,
            IdempotencyConflictError,
        )

        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_activation is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Dreaming activation service is not initialized",
            )
        auth_ctx = _dreaming_auth_ctx(local_chat)
        now_utc = datetime.now(timezone.utc)
        win_start = now_utc - timedelta(hours=body.window_hours)
        try:
            res = await asyncio.to_thread(
                runtime_container.dreaming_activation.trigger_cycle,
                auth_ctx=auth_ctx,
                window_start=win_start,
                window_end=now_utc,
                idempotency_key=body.idempotency_key,
                trigger="manual",
                wait=body.wait,
                now_utc=now_utc,
                review_service=runtime_container.dreaming_review_service,
            )
        except DreamingDisabledError as exc:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from None
        except (IdempotencyConflictError, CycleInProgressError) as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from None
        except DailyQuotaExceededError as exc:
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=str(exc)) from None
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "cycle_id": str(res.cycle.cycle_id),
                "state": res.cycle.state.value,
                "trigger": res.cycle.trigger,
                "triggered_by_principal": res.triggered_by_principal,
                "idempotent_replay": res.idempotent_replay,
                "in_progress_replay": res.in_progress_replay,
            },
        )

    @app.get("/api/v1/dreaming/config")
    async def dreaming_get_config(request: Request) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_config_store is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming config not initialized")
        cfg = await asyncio.to_thread(
            runtime_container.dreaming_config_store.get_config,
            auth_ctx=_dreaming_auth_ctx(local_chat),
        )
        return JSONResponse(status_code=status.HTTP_200_OK, content=cfg.to_dict())

    @app.put("/api/v1/dreaming/config")
    async def dreaming_update_config(body: DreamingConfigUpdateRequest, request: Request) -> JSONResponse:
        from orbi.modules.mod11_dreaming import DreamingConfigUpdate

        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_config_store is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming config not initialized")
        try:
            cfg = await asyncio.to_thread(
                runtime_container.dreaming_config_store.upsert_config,
                auth_ctx=_dreaming_auth_ctx(local_chat),
                update=DreamingConfigUpdate(
                    enabled=body.enabled,
                    auto_schedule_enabled=body.auto_schedule_enabled,
                    frequency_minutes=body.frequency_minutes,
                    missed_window_policy=body.missed_window_policy,
                    max_cycles_per_day=body.max_cycles_per_day,
                    schedule_timezone=body.schedule_timezone,
                ),
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None
        return JSONResponse(status_code=status.HTTP_200_OK, content=cfg.to_dict())

    @app.get("/api/v1/dreaming/status")
    async def dreaming_status(request: Request) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_query_port is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming query port not initialized")
        summary = await asyncio.to_thread(
            runtime_container.dreaming_query_port.get_status_summary,
            auth_ctx=_dreaming_auth_ctx(local_chat),
        )
        return JSONResponse(status_code=status.HTTP_200_OK, content=summary.to_dict())

    @app.get("/api/v1/dreaming/personalization")
    async def dreaming_personalization_context(request: Request) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        provider = getattr(runtime_container, "dreaming_personalization_provider", None)
        if provider is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Dreaming personalization provider not initialized",
            )
        ctx_resp = await asyncio.to_thread(
            provider.get_personalization_context,
            auth_ctx=_dreaming_auth_ctx(local_chat),
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "tenant_id": str(ctx_resp.tenant_id),
                "actor_user_id": str(ctx_resp.actor_user_id),
                "is_baseline_fallback": ctx_resp.is_baseline_fallback,
                "failed_closed": ctx_resp.failed_closed,
                "reason": ctx_resp.reason,
                "entries": [
                    {
                        "entry_id": str(e.entry_id),
                        "dimension": e.dimension.value,
                        "key": e.key,
                        "value": "[REDACTED_SENSITIVE]" if e.is_sensitive else e.value,
                        "contextual_scope": e.contextual_scope,
                        "trust_tier": e.trust_tier.value,
                        "is_explicit": e.is_explicit,
                        "confidence": e.confidence,
                    }
                    for e in ctx_resp.profile.entries
                ],
            },
        )

    @app.get("/api/v1/dreaming/cycles")
    async def dreaming_list_cycles(
        request: Request,
        limit: int = Query(default=20, ge=1, le=100),
    ) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_query_port is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming query port not initialized")
        cycles = await asyncio.to_thread(
            runtime_container.dreaming_query_port.list_cycles,
            auth_ctx=_dreaming_auth_ctx(local_chat),
            limit=limit,
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"cycles": [c.to_dict() for c in cycles], "count": len(cycles)},
        )

    @app.get("/api/v1/dreaming/proposals")
    async def dreaming_list_proposals(
        request: Request,
        limit: int = Query(default=50, ge=1, le=200),
    ) -> JSONResponse:
        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_review_service is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming review service not initialized")
        items = await asyncio.to_thread(
            runtime_container.dreaming_review_service.list_pending_reviews,
            auth_ctx=_dreaming_auth_ctx(local_chat),
            limit=limit,
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"proposals": [r.to_dict() for r in items], "count": len(items)},
        )

    @app.get("/api/v1/dreaming/proposals/{candidate_id}")
    async def dreaming_get_proposal(candidate_id: UUID, request: Request) -> JSONResponse:
        from orbi.modules.mod11_dreaming import ProposalNotFoundError

        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_review_service is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming review service not initialized")
        try:
            rev, cand, prov = await asyncio.to_thread(
                runtime_container.dreaming_review_service.get_review_detail,
                auth_ctx=_dreaming_auth_ctx(local_chat),
                candidate_id=candidate_id,
            )
        except ProposalNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from None
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "review": rev.to_dict(),
                "candidate": cand.to_dict() if cand else None,
                "provenance": prov.to_dict() if prov else None,
            },
        )

    @app.post("/api/v1/dreaming/proposals/{candidate_id}/approve")
    async def dreaming_approve_proposal(
        candidate_id: UUID,
        body: DreamingProposalDecisionRequest,
        request: Request,
    ) -> JSONResponse:
        from orbi.modules.mod11_dreaming import ProposalConflictError, ProposalNotFoundError

        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_review_service is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming review service not initialized")
        try:
            rev = await asyncio.to_thread(
                runtime_container.dreaming_review_service.approve_proposal,
                auth_ctx=_dreaming_auth_ctx(local_chat),
                candidate_id=candidate_id,
                reason=body.reason,
            )
        except ProposalNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from None
        except ProposalConflictError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from None
        return JSONResponse(status_code=status.HTTP_200_OK, content=rev.to_dict())

    @app.post("/api/v1/dreaming/proposals/{candidate_id}/reject")
    async def dreaming_reject_proposal(
        candidate_id: UUID,
        body: DreamingProposalDecisionRequest,
        request: Request,
    ) -> JSONResponse:
        from orbi.modules.mod11_dreaming import ProposalConflictError, ProposalNotFoundError

        _enforce_local_api_access(request, runtime_container.settings)
        local_chat = _require_local_chat_service(runtime_container)
        if runtime_container.dreaming_review_service is None:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Dreaming review service not initialized")
        try:
            rev = await asyncio.to_thread(
                runtime_container.dreaming_review_service.reject_proposal,
                auth_ctx=_dreaming_auth_ctx(local_chat),
                candidate_id=candidate_id,
                reason=body.reason,
            )
        except ProposalNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from None
        except ProposalConflictError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from None
        return JSONResponse(status_code=status.HTTP_200_OK, content=rev.to_dict())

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
