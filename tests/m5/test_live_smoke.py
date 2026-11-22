"""Live external integration smoke tests for Telegram and Telegram -> Gemini -> Tool -> Telegram.

Each test explicitly calls ``pytest.skip(...)`` when required live credentials are unavailable.
"""

from __future__ import annotations

import asyncio
import os
from uuid import uuid4

import pytest
from aiogram import Bot

from orbi.app import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.modules.mod01_telegram import (
    IngressOutcome,
    resolve_telegram_bot_token,
    validate_telegram_bot,
)
from orbi.modules.mod03_tasks import TaskStatus
from orbi.modules.mod04_runtime import resolve_gemini_api_key
from orbi.modules.mod18_delivery import DeliveryStatus


def test_live_telegram_bot_connection_smoke() -> None:
    """Verify real Telegram ``getMe`` connectivity when a Telegram Bot Token is configured."""
    token = resolve_telegram_bot_token()
    if not token:
        pytest.skip(
            "Live Telegram bot token unavailable (set ORBI_TELEGRAM_BOT_TOKEN or TELEGRAM_BOT_TOKEN)"
        )

    async def _probe() -> dict[str, object]:
        bot = Bot(token=token)
        try:
            return await validate_telegram_bot(bot)
        finally:
            await bot.session.close()

    me = asyncio.run(_probe())
    assert me.get("bot_id") is not None


def test_live_telegram_gemini_end_to_end_smoke(m0_settings: OrbiSettings) -> None:
    """Execute live Telegram message -> MOD-03 -> Gemini -> MOD-08 -> live Telegram reply."""
    token = resolve_telegram_bot_token()
    owner_raw = os.environ.get("ORBI_TELEGRAM_OWNER_USER_ID", "").strip()
    gemini_key = resolve_gemini_api_key()

    if not token or not owner_raw or not owner_raw.isdigit() or not gemini_key:
        pytest.skip(
            "Live Telegram+Gemini credentials unavailable "
            "(require ORBI_TELEGRAM_BOT_TOKEN, ORBI_TELEGRAM_OWNER_USER_ID, and Gemini API key)"
        )

    tg_owner_id = int(owner_raw)
    suffix = uuid4().hex[:8]
    settings = OrbiSettings(
        _env_file=None,
        database_url=m0_settings.database_url,
        openfga_api_url=m0_settings.openfga_api_url,
        openfga_store_name=f"m5-live-{suffix}",
        model_provider="google_genai",
        model_name=os.environ.get("ORBI_MODEL_NAME", "").strip() or "gemini-3.6-flash",
        model_api_key=gemini_key,
        instance_id=f"oci-m5-live-{suffix}",
        default_agent_id=f"orbi_live_{suffix}",
        owner_tenant_slug=f"live-tenant-{suffix}",
        owner_user_handle=f"live-owner-{suffix}",
        telegram_enabled=True,
        telegram_bot_token=token,
        telegram_mode="manual",
        telegram_owner_user_id=tg_owner_id,
        enable_background_workers=False,
    )

    container = OrbiRuntimeContainer(settings)

    async def _run_e2e() -> None:
        await container.start()
        try:
            assert container.telegram_ingress is not None
            assert container.task_manager is not None
            assert container.agent_runtime is not None
            assert container.delivery_service is not None
            ingress_res = container.telegram_ingress.handle_update(
                {
                    "update_id": int(uuid4().int % 900_000_000),
                    "message": {
                        "message_id": 1,
                        "date": 1763596800,
                        "chat": {"id": tg_owner_id, "type": "private"},
                        "from": {
                            "id": tg_owner_id,
                            "is_bot": False,
                            "first_name": "Owner",
                        },
                        "text": "Check the current UTC time and answer in one short sentence.",
                    },
                }
            )
            assert ingress_res.outcome == IngressOutcome.ACCEPTED
            assert ingress_res.task_id is not None

            claimed = container.task_manager.claim_next_task(worker_id="w-live-smoke")
            assert claimed is not None
            outcome = container.agent_runtime.run_claimed_task(claimed)
            assert outcome.status == TaskStatus.COMPLETED
            assert outcome.usage.total_tokens > 0

            receipt = await asyncio.to_thread(
                container.delivery_service.deliver_next_pending,
                worker_id="w-live-delivery",
            )
            assert receipt is not None
            assert receipt.status == DeliveryStatus.SENT
            assert receipt.external_message_id is not None
        finally:
            await container.stop()

    asyncio.run(_run_e2e())
