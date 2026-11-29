"""Tests for centralized structured JSON operational logging across Orbi modules."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app import OrbiRuntimeContainer, create_app
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.logging_config import (
    FailSafeTimedRotatingFileHandler,
    clear_log_secrets,
    configure_logging,
    log_context,
    log_event,
    shutdown_logging,
)
from orbi.modules.mod01_telegram import AiogramTelegramSender
from orbi.modules.mod04_runtime import (
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
    TokenUsage,
)
from orbi.modules.mod18_delivery import ChannelDeliveryError, DeliveryStatus
from orbi.tools import NOTES_ADD_NOTE_ID, UTILITY_GET_CURRENT_TIME_ID
from tests.m5.test_telegram_and_app import (
    _FakeTelegramSender,
    _build_isolated_settings,
    _cleanup_tenant_tasks,
    _private_tg_update,
)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def test_structured_json_formatter_fields_context_and_exception_stacktrace(
    tmp_path: Path,
) -> None:
    log_dir = tmp_path / "logs"
    settings = OrbiSettings(
        _env_file=None,
        log_level="INFO",
        log_dir=str(log_dir),
        log_file_name="orbi.jsonl",
        log_to_console=False,
        log_to_file=True,
    )
    corr_id = uuid4()
    task_id = uuid4()
    trace_id = uuid4()
    logger_name = f"orbi.mod08_gateway.test_{uuid4().hex[:6]}"

    try:
        configure_logging(settings, logger_name=logger_name)
        logger = logging.getLogger(logger_name)

        log_event(
            logger,
            logging.INFO,
            "system.background.tick",
            "Log outside task and trace scope",
        )

        with log_context(correlation_id=corr_id, task_id=task_id, trace_id=trace_id):
            log_event(
                logger,
                logging.WARNING,
                "gateway.tool.blocked",
                "Blocked sample tool",
                duration_ms=12.3456,
                metadata={"tool_id": "utility.get_current_time", "error_type": "ApprovalRequiredError"},
            )
            try:
                raise RuntimeError("boom inside tool adapter")
            except RuntimeError:
                log_event(
                    logger,
                    logging.ERROR,
                    "gateway.tool.failed",
                    "Unhandled exception in adapter",
                    duration_ms=45.6,
                    exc_info=True,
                )

        shutdown_logging(logger_name=logger_name)
        records = _read_jsonl(log_dir / "orbi.jsonl")
        assert len(records) == 3

        outside, first, second = records
        assert "task_id" in outside and outside["task_id"] is None
        assert "trace_id" in outside and outside["trace_id"] is None
        assert "correlation_id" not in outside

        assert first["timestamp"].endswith("Z") and "T" in first["timestamp"]
        assert first["level"] == "WARNING"
        assert first["logger"] == logger_name
        assert first["module"] == "MOD-08"
        assert first["event"] == "gateway.tool.blocked"
        assert first["task_id"] == str(task_id)
        assert first["trace_id"] == str(trace_id)
        assert first["correlation_id"] == str(corr_id)
        assert first["duration_ms"] == 12.35
        assert first["metadata"] == {
            "tool_id": "utility.get_current_time",
            "error_type": "ApprovalRequiredError",
        }

        assert second["level"] == "ERROR"
        assert second["event"] == "gateway.tool.failed"
        assert second["task_id"] == str(task_id)
        assert second["trace_id"] == str(trace_id)
        assert second["correlation_id"] == str(corr_id)
        assert second["exception"]["type"] == "RuntimeError"
        assert second["exception"]["message"] == "boom inside tool adapter"
        assert "Traceback" in second["exception"]["stacktrace"]
        assert "test_structured_json_formatter_fields_context_and_exception_stacktrace" in second["exception"]["stacktrace"]
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()


def test_log_levels_and_debug_toggle(tmp_path: Path) -> None:
    logger_name = f"orbi.mod04_runtime.leveltest_{uuid4().hex[:6]}"
    log_dir = tmp_path / "logs"

    try:
        info_settings = OrbiSettings(
            _env_file=None,
            log_level="info",
            log_dir=str(log_dir),
            log_file_name="levels.jsonl",
            log_to_console=False,
            log_to_file=True,
        )
        assert info_settings.log_level == "INFO"
        configure_logging(info_settings, logger_name=logger_name)
        logger = logging.getLogger(logger_name)

        log_event(logger, logging.DEBUG, "debug.hidden", "Should not be logged at INFO")
        log_event(logger, logging.INFO, "info.visible", "Should be logged at INFO")
        shutdown_logging(logger_name=logger_name)

        records_info = _read_jsonl(log_dir / "levels.jsonl")
        assert [r["event"] for r in records_info] == ["info.visible"]

        debug_settings = OrbiSettings(
            _env_file=None,
            log_level="DEBUG",
            log_dir=str(log_dir),
            log_file_name="levels.jsonl",
            log_to_console=False,
            log_to_file=True,
        )
        configure_logging(debug_settings, logger_name=logger_name)
        log_event(logger, logging.DEBUG, "debug.visible", "Now visible at DEBUG")
        shutdown_logging(logger_name=logger_name)

        records_after = _read_jsonl(log_dir / "levels.jsonl")
        assert [r["event"] for r in records_after] == ["info.visible", "debug.visible"]
        assert records_after[1]["module"] == "MOD-04"
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()


def test_file_logging_size_rotation_and_retention(tmp_path: Path) -> None:
    logger_name = f"orbi.app.rot_{uuid4().hex[:6]}"
    custom_dir = tmp_path / "custom_logs"

    try:
        settings = OrbiSettings(
            _env_file=None,
            log_level="INFO",
            log_dir=str(custom_dir),
            log_file_name="orbi.jsonl",
            log_rotation_mode="size",
            log_max_bytes=1024,
            log_backup_count=2,
            log_to_console=False,
            log_to_file=True,
        )
        configure_logging(settings, logger_name=logger_name)
        logger = logging.getLogger(logger_name)

        for i in range(45):
            log_event(
                logger,
                logging.INFO,
                "rotation.tick",
                f"Structured rotation check entry {i:03d} with padding data {'x' * 120}",
                metadata={"iteration": i},
            )
        shutdown_logging(logger_name=logger_name)

        files = sorted(p.name for p in custom_dir.iterdir())
        assert "orbi.jsonl" in files
        assert "orbi.jsonl.1" in files
        assert "orbi.jsonl.2" in files
        assert "orbi.jsonl.3" not in files
        assert len(files) == 3

        for file_name in files:
            parsed = _read_jsonl(custom_dir / file_name)
            assert len(parsed) >= 1

        # Verify time rotation mode instantiates FailSafeTimedRotatingFileHandler cleanly
        time_settings = OrbiSettings(
            _env_file=None,
            log_dir=str(custom_dir),
            log_file_name="timed.jsonl",
            log_rotation_mode="time",
            log_backup_count=3,
            log_to_console=False,
            log_to_file=True,
        )
        state = configure_logging(time_settings, logger_name=logger_name)
        assert isinstance(state.file_handler, FailSafeTimedRotatingFileHandler)
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()


def test_secret_redaction_and_private_content_exclusion(tmp_path: Path) -> None:
    logger_name = f"orbi.mod01_telegram.sec_{uuid4().hex[:6]}"
    log_dir = tmp_path / "sec_logs"
    tg_token = "123456789:AAF_SecretTelegramBotToken_XYZ999"
    gemini_key = "AIzaSyFakeGeminiSecretKeyForTesting987654"
    openai_key = "sk-proj-FakeOpenAISecretKey987654321"
    pg_password = "PgSuperSecretPassword99"
    webhook_secret = "whsec_SuperSecretToken_2026"

    try:
        settings = OrbiSettings(
            _env_file=None,
            database_url=f"postgresql://orbi:{pg_password}@127.0.0.1:54329/orbi",
            model_provider="google_genai",
            model_name="gemini-3.6-flash",
            model_api_key=gemini_key,
            telegram_enabled=True,
            telegram_bot_token=tg_token,
            telegram_webhook_secret=webhook_secret,
            log_level="INFO",
            log_dir=str(log_dir),
            log_file_name="security.jsonl",
            log_to_console=False,
            log_to_file=True,
        )
        configure_logging(settings, extra_secrets=(openai_key,), logger_name=logger_name)
        logger = logging.getLogger(logger_name)

        log_event(
            logger,
            logging.INFO,
            "secret.probe",
            (
                f"URL https://api.telegram.org/bot{tg_token}/sendMessage "
                f"dsn=postgresql://orbi:{pg_password}@127.0.0.1/orbi "
                f"api_key={gemini_key} password=InlineSecretPass99"
            ),
            metadata={
                "bot_token": tg_token,
                "openai_key": openai_key,
                "prompt_tokens": 110,
                "completion_tokens": 45,
                "total_tokens": 155,
                "message_text": "Private Telegram chat message content!",
                "rendered_text": "Private Telegram reply text!",
                "memory_content": "Secret user memory entry",
                "document_content": "Confidential tax document body",
                "arguments": {"body": "Private note text that must not appear in logs"},
            },
        )
        try:
            raise ValueError(f"Failure with secret {webhook_secret} and {tg_token}")
        except ValueError:
            log_event(
                logger,
                logging.ERROR,
                "secret.exception",
                "Failed while processing credentials",
                exc_info=True,
            )

        shutdown_logging(logger_name=logger_name)
        raw_text = (log_dir / "security.jsonl").read_text(encoding="utf-8")

        for secret_val in (
            tg_token,
            gemini_key,
            openai_key,
            pg_password,
            webhook_secret,
            "InlineSecretPass99",
        ):
            assert secret_val not in raw_text

        for private_val in (
            "Private Telegram chat message content!",
            "Private Telegram reply text!",
            "Secret user memory entry",
            "Confidential tax document body",
            "Private note text that must not appear in logs",
        ):
            assert private_val not in raw_text

        records = _read_jsonl(log_dir / "security.jsonl")
        meta = records[0]["metadata"]
        assert meta["prompt_tokens"] == 110
        assert meta["completion_tokens"] == 45
        assert meta["total_tokens"] == 155
        assert meta["bot_token"] == "[REDACTED]"
        assert str(meta["message_text"]).startswith("[OMITTED_CONTENT")
        assert str(meta["arguments"]).startswith("[OMITTED_CONTENT")
        assert tg_token not in records[1]["exception"]["stacktrace"]
        assert webhook_secret not in records[1]["exception"]["message"]
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()


def test_file_write_failure_and_unwritable_dir_never_block_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    logger_name = f"orbi.mod03_tasks.failsafe_{uuid4().hex[:6]}"
    try:
        # 1. Unwritable log_dir (points to an existing file) degrades cleanly without raising
        blocking_file = tmp_path / "not_a_directory"
        blocking_file.write_text("occupied", encoding="utf-8")
        bad_dir_settings = OrbiSettings(
            _env_file=None,
            log_dir=str(blocking_file),
            log_file_name="orbi.jsonl",
            log_to_console=False,
            log_to_file=True,
        )
        bad_state = configure_logging(bad_dir_settings, logger_name=logger_name)
        assert bad_state.file_enabled is False
        assert bad_state.file_init_error is not None

        # Agent execution continues normally
        logger = logging.getLogger(logger_name)
        log_event(logger, logging.INFO, "task.created", "Must not raise on missing file handler")

        # 2. Disk-full / I/O error during write never blocks or raises into caller
        good_dir = tmp_path / "ok_logs"
        good_settings = OrbiSettings(
            _env_file=None,
            log_dir=str(good_dir),
            log_file_name="orbi.jsonl",
            log_to_console=False,
            log_to_file=True,
        )
        ok_state = configure_logging(good_settings, logger_name=logger_name)
        assert ok_state.file_enabled is True and ok_state.file_handler is not None

        def _broken_write(*args: Any, **kwargs: Any) -> int:
            raise OSError("Simulated disk full ENOSPC")

        assert ok_state.file_handler.stream is not None
        monkeypatch.setattr(ok_state.file_handler.stream, "write", _broken_write)

        log_event(logger, logging.INFO, "task.claimed", "Continues safely despite disk full")
        assert getattr(ok_state.file_handler, "write_failures", 0) >= 1
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()


def test_end_to_end_telegram_request_json_logs_across_all_modules(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    tmp_path: Path,
) -> None:
    suffix = uuid4().hex[:8]
    owner_tg_id = 3300000 + int(suffix[:4], 16)
    fake_bot_token = "987654321:AAF_EndToEndSecretTelegramToken_XYZ"
    private_user_text = "Check UTC time and save private anniversary note"
    private_note_body = "CONFIDENTIAL-BODY-DO-NOT-LOG-998877"
    log_dir = tmp_path / "e2e_logs"

    base_settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    settings = base_settings.model_copy(
        update={
            "telegram_bot_token": SecretStr(fake_bot_token),
            "log_level": "INFO",
            "log_dir": str(log_dir),
            "log_file_name": "orbi.jsonl",
            "log_to_console": False,
            "log_to_file": True,
        }
    )

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Checking UTC time",
                tool_calls=(
                    ModelToolCall(
                        call_id="c1",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            ),
            ModelGenerateResponse(
                content="Saving note",
                tool_calls=(
                    ModelToolCall(
                        call_id="c2",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={
                            "title": "Anniversary Reminder",
                            "body": private_note_body,
                            "tags": ["personal"],
                        },
                    ),
                ),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=15, total_tokens=45),
            ),
            ModelGenerateResponse(
                content="Done! Checked UTC time and saved your confidential reminder.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=35, completion_tokens=12, total_tokens=47),
            ),
        ]
    )
    sender = _FakeTelegramSender()

    try:
        configure_logging(settings)
        container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=sender)
        app = create_app(container=container)

        with TestClient(app) as client:
            assert container.owner_bootstrap is not None
            assert container.audit_service is not None
            tid = container.owner_bootstrap.tenant_id

            resp = client.post(
                "/webhooks/telegram",
                json=_private_tg_update(
                    update_id=int(suffix[:7], 16) * 100 + 88,
                    tg_user_id=owner_tg_id,
                    chat_id=owner_tg_id,
                    message_id=601,
                    text=private_user_text,
                ),
            ).json()
            assert resp["task_id"] is not None
            assert resp["trace_id"] is not None
            task_id = UUID(resp["task_id"])
            trace_id = UUID(resp["trace_id"])

            assert container.task_manager is not None
            persisted_task = container.task_manager.require_task(task_id)
            assert persisted_task.trace_id == trace_id
            assert persisted_task.parent_trace_id is None

            summary = container.process_once()
            assert summary["tasks_executed"] == 1
            assert summary["deliveries_processed"] == 1
            assert len(sender.sent_messages) == 1

            # MOD-15 security audit trail remains intact and authoritative in PostgreSQL
            with db_pools.app_connection() as conn:
                audit_rows = conn.execute(
                    """
                    SELECT event_type
                    FROM orbi_app.audit_events
                    WHERE task_id = %s
                    ORDER BY created_at ASC, audit_event_id ASC
                    """,
                    (task_id,),
                ).fetchall()
            audit_types = {r["event_type"] for r in audit_rows}
            assert {
                "telegram.ingress.accepted",
                "task.created",
                "TOOL_EXECUTED",
                "agent.turn.completed",
                "delivery.sent",
            }.issubset(audit_types)

            _cleanup_tenant_tasks(db_pools, tid)

        shutdown_logging()
        log_path = log_dir / "orbi.jsonl"
        assert log_path.exists()
        raw_log_text = log_path.read_text(encoding="utf-8")

        # Never log private user conversation, confidential note body, or secrets
        assert private_user_text not in raw_log_text
        assert private_note_body not in raw_log_text
        assert fake_bot_token not in raw_log_text

        records = _read_jsonl(log_path)
        for rec in records:
            assert "task_id" in rec
            assert "trace_id" in rec

        # Startup/shutdown logs outside any task/trace explicitly carry null task_id & trace_id
        app_lifecycle = [r for r in records if r.get("event") in ("app.started", "app.stopped")]
        assert {r["event"] for r in app_lifecycle} == {"app.started", "app.stopped"}
        for rec in app_lifecycle:
            assert rec["task_id"] is None
            assert rec["trace_id"] is None

        events_by_module: dict[str, set[str]] = {}
        for rec in records:
            events_by_module.setdefault(rec["module"], set()).add(rec.get("event", ""))

        assert "telegram.ingress.accepted" in events_by_module.get("MOD-01", set())
        assert {"task.created", "task.claimed", "task.completed"}.issubset(
            events_by_module.get("MOD-03", set())
        )
        assert {
            "agent.turn.started",
            "tool.discovery.completed",
            "model.request.completed",
            "agent.turn.completed",
        }.issubset(events_by_module.get("MOD-04", set()))
        assert "tool_registry.catalog_resolved" in events_by_module.get("MOD-07", set())
        assert "gateway.tool.executed" in events_by_module.get("MOD-08", set())
        assert "delivery.sent" in events_by_module.get("MOD-18", set())

        # Verify task_id, identical durable trace_id, and distinct per-phase correlation_id
        task_records = [r for r in records if r.get("task_id") == str(task_id)]
        assert len(task_records) >= 10
        for rec in task_records:
            assert rec.get("trace_id") == str(trace_id)
            assert rec.get("correlation_id")

        by_event = {r["event"]: r for r in task_records if r.get("event")}
        ingress_corr = by_event["telegram.ingress.accepted"]["correlation_id"]
        created_corr = by_event["task.created"]["correlation_id"]
        claim_corr = by_event["task.claimed"]["correlation_id"]
        turn_corr = by_event["agent.turn.started"]["correlation_id"]
        tool_corr = by_event["gateway.tool.executed"]["correlation_id"]
        completed_corr = by_event["task.completed"]["correlation_id"]
        delivery_corr = by_event["delivery.sent"]["correlation_id"]

        assert ingress_corr == created_corr
        assert turn_corr == tool_corr == completed_corr
        assert len({ingress_corr, claim_corr, turn_corr, delivery_corr}) == 4

        gw_logs = [r for r in task_records if r.get("event") == "gateway.tool.executed"]
        assert len(gw_logs) == 2
        for g in gw_logs:
            assert "duration_ms" in g
            assert "argument_keys" in g["metadata"]

        model_logs = [r for r in task_records if r.get("event") == "model.request.completed"]
        assert len(model_logs) == 3
        for m in model_logs:
            assert "duration_ms" in m
            assert m["metadata"]["provider"] == "stub"
            assert m["metadata"]["total_tokens"] > 0
    finally:
        shutdown_logging()
        clear_log_secrets()


def test_telegram_sender_thread_boundary_propagates_trace_and_correlation_context(
    tmp_path: Path,
) -> None:
    """Verify AiogramTelegramSender propagates task_id/trace_id/correlation_id across run_coroutine_threadsafe."""
    log_dir = tmp_path / "tg_thread_logs"
    settings = OrbiSettings(
        _env_file=None,
        log_level="INFO",
        log_dir=str(log_dir),
        log_file_name="tg_thread.jsonl",
        log_to_console=False,
        log_to_file=True,
    )

    task_id = uuid4()
    trace_id = uuid4()
    corr_ok = uuid4()
    corr_fail = uuid4()
    loop_thread_ids: list[int] = []

    class _FakeBot:
        def __init__(self) -> None:
            self.calls = 0

        async def send_message(self, *, chat_id: int, text: str, reply_parameters: Any = None) -> Any:
            self.calls += 1
            loop_thread_ids.append(threading.get_ident())
            if self.calls == 2:
                raise RuntimeError("simulated transport drop")
            return SimpleNamespace(message_id=777)

    loop_box: list[asyncio.AbstractEventLoop] = []
    loop_ready = threading.Event()
    bg_thread_id: list[int] = []

    def _run_loop() -> None:
        bg_thread_id.append(threading.get_ident())
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop_box.append(loop)
        loop_ready.set()
        loop.run_forever()
        loop.close()

    loop_thread = threading.Thread(target=_run_loop, daemon=True)
    loop_thread.start()
    assert loop_ready.wait(timeout=5.0)
    bg_loop = loop_box[0]

    try:
        configure_logging(settings, logger_name="orbi.mod01_telegram")
        sender = AiogramTelegramSender(_FakeBot(), loop=bg_loop, timeout_seconds=5.0)  # type: ignore[arg-type]

        worker_thread_id: list[int] = []
        worker_error: list[BaseException] = []

        def _worker() -> None:
            worker_thread_id.append(threading.get_ident())
            try:
                with log_context(task_id=task_id, trace_id=trace_id, correlation_id=corr_ok):
                    msg_id = sender.send_message(chat_id="12345", text="hello from worker thread")
                    assert msg_id == "777"
                with log_context(task_id=task_id, trace_id=trace_id, correlation_id=corr_fail):
                    with pytest.raises(ChannelDeliveryError):
                        sender.send_message(chat_id="12345", text="trigger failure")
            except BaseException as exc:
                worker_error.append(exc)

        worker_thread = threading.Thread(target=_worker)
        worker_thread.start()
        worker_thread.join(timeout=5.0)
        assert not worker_thread.is_alive()
        assert not worker_error

        # Confirm execution genuinely crossed OS threads (worker thread -> event-loop thread)
        assert worker_thread_id[0] != bg_thread_id[0]
        assert loop_thread_ids == [bg_thread_id[0], bg_thread_id[0]]

        shutdown_logging(logger_name="orbi.mod01_telegram")
        records = _read_jsonl(log_dir / "tg_thread.jsonl")
        assert [r["event"] for r in records] == [
            "telegram.api.send_message.succeeded",
            "telegram.api.send_message.failed",
        ]
        ok_rec, fail_rec = records
        assert ok_rec["task_id"] == str(task_id)
        assert ok_rec["trace_id"] == str(trace_id)
        assert ok_rec["correlation_id"] == str(corr_ok)

        assert fail_rec["task_id"] == str(task_id)
        assert fail_rec["trace_id"] == str(trace_id)
        assert fail_rec["correlation_id"] == str(corr_fail)
    finally:
        bg_loop.call_soon_threadsafe(bg_loop.stop)
        loop_thread.join(timeout=5.0)
        shutdown_logging(logger_name="orbi.mod01_telegram")
        clear_log_secrets()


def test_trace_id_preserved_across_lease_recovery_worker_replacement_and_delivery_retries(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    tmp_path: Path,
) -> None:
    """Verify trace_id is restored from Postgres across lease expiry, worker replacement, and retries."""
    suffix = uuid4().hex[:8]
    owner_tg_id = 3400000 + int(suffix[:4], 16)
    log_dir = tmp_path / "recovery_logs"

    base_settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    settings = base_settings.model_copy(
        update={
            "log_level": "INFO",
            "log_dir": str(log_dir),
            "log_file_name": "recovery.jsonl",
            "log_to_console": False,
            "log_to_file": True,
        }
    )

    class _FlakyOnceTelegramSender:
        channel_name = "telegram"

        def __init__(self) -> None:
            self.attempts = 0
            self.sent: list[dict[str, Any]] = []

        def send_message(
            self,
            *,
            chat_id: str,
            text: str,
            reply_to_message_id: int | None = None,
        ) -> str:
            self.attempts += 1
            if self.attempts == 1:
                raise ChannelDeliveryError("Telegram 429 retry-after", retryable=True)
            self.sent.append({"chat_id": chat_id, "text": text})
            return f"tg-msg-{self.attempts}"

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Recovered and finished cleanly.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=15, completion_tokens=8, total_tokens=23),
            )
        ]
    )
    flaky_sender = _FlakyOnceTelegramSender()

    try:
        configure_logging(settings)
        container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=flaky_sender)
        app = create_app(container=container)

        with TestClient(app) as client:
            assert container.owner_bootstrap is not None
            assert container.task_manager is not None
            assert container.agent_runtime is not None
            assert container.delivery_service is not None
            tid = container.owner_bootstrap.tenant_id

            resp = client.post(
                "/webhooks/telegram",
                json=_private_tg_update(
                    update_id=int(suffix[:7], 16) * 100 + 91,
                    tg_user_id=owner_tg_id,
                    chat_id=owner_tg_id,
                    message_id=701,
                    text="Run recovery check",
                ),
            ).json()
            task_id = UUID(resp["task_id"])
            orig_trace_id = UUID(resp["trace_id"])

            # Worker 1 claims the task then simulates a crash (lease expires without completing).
            first_claim = container.task_manager.claim_next_task(worker_id="worker-crash-1")
            assert first_claim is not None
            assert first_claim.task.task_id == task_id
            assert first_claim.task.trace_id == orig_trace_id
            assert first_claim.is_recovery is False

            with db_pools.app_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_app.tasks
                    SET lease_expires_at = now() - interval '10 seconds'
                    WHERE task_id = %s
                    """,
                    (task_id,),
                )

            # Worker 2 directly recovers the expired lease from Postgres (no ambient ContextVar).
            second_claim = container.task_manager.claim_next_task(worker_id="worker-replace-2")
            assert second_claim is not None
            assert second_claim.task.task_id == task_id
            assert second_claim.task.trace_id == orig_trace_id
            assert second_claim.is_recovery is True

            # Also expire a separate dummy task's lease and run reconciler to verify
            # task.reconciled emits task_id=null and trace_id=null.
            reconcile_dummy = container.task_manager.create_task(
                tenant_id=tid,
                owner_user_id=container.owner_bootstrap.owner_user_id,
                agent_id=container.owner_bootstrap.agent_id,
                title="Reconcile stale lease check",
                input_payload={"goal": "stale"},
                enqueue=True,
            )
            dummy_claim = container.task_manager.claim_next_task(worker_id="worker-stale-dummy")
            assert dummy_claim is not None and dummy_claim.task.task_id == reconcile_dummy.task_id
            with db_pools.app_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_app.tasks
                    SET lease_expires_at = now() - interval '10 seconds'
                    WHERE task_id = %s
                    """,
                    (reconcile_dummy.task_id,),
                )
            reconcile_summary = container.task_manager.reconcile_stale_state()
            assert reconcile_summary.released_stale_task_leases >= 1

            outcome = container.agent_runtime.run_claimed_task(second_claim)
            assert outcome.trace_id == orig_trace_id
            assert outcome.correlation_id is not None

            # Delivery attempt 1 fails transiently (retryable), attempt 2 succeeds.
            retry_receipt = container.delivery_service.deliver_next_pending(worker_id="deliv-1")
            assert retry_receipt is not None
            assert retry_receipt.status == DeliveryStatus.PENDING
            assert retry_receipt.trace_id == orig_trace_id
            assert retry_receipt.correlation_id is not None

            sent_receipt = container.delivery_service.deliver_next_pending(worker_id="deliv-2")
            assert sent_receipt is not None
            assert sent_receipt.status == DeliveryStatus.SENT
            assert sent_receipt.trace_id == orig_trace_id
            assert sent_receipt.correlation_id is not None
            assert sent_receipt.correlation_id != retry_receipt.correlation_id

            # Persisted task trace_id is immutable.
            assert container.task_manager.require_task(task_id).trace_id == orig_trace_id

            _cleanup_tenant_tasks(db_pools, tid)

        shutdown_logging()
        records = _read_jsonl(log_dir / "recovery.jsonl")

        reconciled_logs = [r for r in records if r.get("event") == "task.reconciled"]
        assert len(reconciled_logs) >= 1
        for rec in reconciled_logs:
            assert rec["task_id"] is None
            assert rec["trace_id"] is None
            assert rec.get("correlation_id")

        task_records = [r for r in records if r.get("task_id") == str(task_id)]
        events = [r.get("event") for r in task_records]
        assert "task.created" in events
        assert "task.claimed" in events
        assert "task.recovered" in events
        assert "agent.turn.started" in events
        assert "task.completed" in events
        assert "delivery.retry_scheduled" in events
        assert "delivery.sent" in events

        for rec in task_records:
            assert rec["trace_id"] == str(orig_trace_id)

        claimed_log = next(r for r in task_records if r.get("event") == "task.claimed")
        recovered_log = next(r for r in task_records if r.get("event") == "task.recovered")
        retry_log = next(r for r in task_records if r.get("event") == "delivery.retry_scheduled")
        sent_log = next(r for r in task_records if r.get("event") == "delivery.sent")
        assert len(
            {
                claimed_log["correlation_id"],
                recovered_log["correlation_id"],
                retry_log["correlation_id"],
                sent_log["correlation_id"],
            }
        ) == 4
    finally:
        shutdown_logging()
        clear_log_secrets()


def test_independent_child_task_gets_new_trace_id_and_parent_trace_linkage(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    tmp_path: Path,
) -> None:
    """Verify an independently spawned background task gets a new trace_id and optional parent_trace_id."""
    suffix = uuid4().hex[:8]
    owner_tg_id = 3500000 + int(suffix[:4], 16)
    log_dir = tmp_path / "child_trace_logs"

    base_settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    settings = base_settings.model_copy(
        update={
            "log_level": "INFO",
            "log_dir": str(log_dir),
            "log_file_name": "child_trace.jsonl",
            "log_to_console": False,
            "log_to_file": True,
        }
    )

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Parent task completed.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=8, completion_tokens=4, total_tokens=12),
            ),
            ModelGenerateResponse(
                content="Independent background task finished.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
            ),
        ]
    )
    sender = _FakeTelegramSender()

    try:
        configure_logging(settings)
        container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=sender)
        app = create_app(container=container)

        with TestClient(app):
            assert container.owner_bootstrap is not None
            assert container.task_manager is not None
            assert container.agent_runtime is not None
            tid = container.owner_bootstrap.tenant_id
            uid = container.owner_bootstrap.owner_user_id
            agent_id = container.owner_bootstrap.agent_id

            try:
                parent = container.task_manager.create_task(
                    tenant_id=tid,
                    owner_user_id=uid,
                    agent_id=agent_id,
                    title="Parent task",
                    input_payload={"goal": "parent"},
                    enqueue=True,
                )
                assert parent.parent_trace_id is None

                parent_outcome = container.agent_runtime.poll_and_run_once(
                    worker_id="parent-worker-1"
                )
                assert parent_outcome is not None
                assert parent_outcome.task_id == parent.task_id
                assert parent_outcome.trace_id == parent.trace_id

                # Even while inside parent's active log_context, spawning an independent child task
                # without trace_id must mint a fresh trace_id and persist parent_trace_id.
                with log_context(
                    task_id=parent.task_id,
                    trace_id=parent.trace_id,
                    correlation_id=uuid4(),
                ):
                    child = container.task_manager.create_task(
                        tenant_id=tid,
                        owner_user_id=uid,
                        agent_id=agent_id,
                        title="Scheduled follow-up",
                        input_payload={"goal": "run independent scheduled follow-up"},
                        parent_trace_id=parent.trace_id,
                        enqueue=True,
                    )

                assert child.trace_id != parent.trace_id
                assert child.parent_trace_id == parent.trace_id

                reloaded_child = container.task_manager.require_task(child.task_id)
                assert reloaded_child.trace_id == child.trace_id
                assert reloaded_child.parent_trace_id == parent.trace_id

                outcome = container.agent_runtime.poll_and_run_once(worker_id="bg-worker-1")
                assert outcome is not None
                assert outcome.task_id == child.task_id
                assert outcome.trace_id == child.trace_id
            finally:
                _cleanup_tenant_tasks(db_pools, tid)

        shutdown_logging()
        records = _read_jsonl(log_dir / "child_trace.jsonl")
        child_records = [r for r in records if r.get("task_id") == str(child.task_id)]
        assert len(child_records) >= 4
        for rec in child_records:
            assert rec["trace_id"] == str(child.trace_id)
            assert rec["trace_id"] != str(parent.trace_id)

        created_log = next(r for r in child_records if r.get("event") == "task.created")
        started_log = next(r for r in child_records if r.get("event") == "agent.turn.started")
        assert created_log["metadata"]["parent_trace_id"] == str(parent.trace_id)
        assert started_log["metadata"]["parent_trace_id"] == str(parent.trace_id)
    finally:
        shutdown_logging()
        clear_log_secrets()


def test_pretty_console_formatter_readable_redacted_and_jsonl_preserved(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    logger_name = f"orbi.mod08_gateway.pretty_{uuid4().hex[:6]}"
    log_dir = tmp_path / "pretty_logs"
    secret = "sk-proj-PrettyConsoleSecret987654321"
    task_id = uuid4()

    try:
        settings = OrbiSettings(
            _env_file=None,
            log_level="INFO",
            log_dir=str(log_dir),
            log_file_name="pretty.jsonl",
            log_to_console=True,
            log_console_format="pretty",
            log_to_file=True,
            model_api_key=SecretStr(secret),
        )
        state = configure_logging(settings, logger_name=logger_name)
        assert state.console_handler is not None
        assert state.file_handler is not None

        logger = logging.getLogger(logger_name)
        with log_context(task_id=task_id):
            # Quiet redundant event: suppressed on pretty console at INFO, still written to JSONL.
            log_event(
                logger,
                logging.INFO,
                "task.created",
                "Created task in MOD-03",
                module="MOD-03",
                metadata={"status": "QUEUED"},
            )
            # Key user-facing lifecycle event with secret + excluded private content.
            log_event(
                logger,
                logging.INFO,
                "gateway.tool.executed",
                f"Executed governed tool memory.remember with leak={secret}",
                module="MOD-08",
                duration_ms=142.0,
                metadata={
                    "tool_id": "memory.remember",
                    "tool_version": "1.1.0",
                    "status": "CONFIRMED_SUCCESS",
                    "argument_keys": ["content"],
                    "body": "PRIVATE USER TEXT SHOULD NOT APPEAR",
                },
            )
        shutdown_logging(logger_name=logger_name)

        stderr_lines = [line for line in capsys.readouterr().err.splitlines() if line.strip()]
        assert len(stderr_lines) == 1
        line = stderr_lines[0]
        assert not line.startswith("{")
        assert "[MOD-08]" in line
        assert f"[{str(task_id)[:8]}]" in line
        assert "Tool executed" in line
        assert "memory.remember@1.1.0 -> CONFIRMED_SUCCESS" in line
        assert "(142ms)" in line
        assert secret not in line
        assert "PRIVATE USER TEXT" not in line

        # JSONL file preserves BOTH events in strict JSON format.
        records = _read_jsonl(log_dir / "pretty.jsonl")
        assert [r["event"] for r in records] == ["task.created", "gateway.tool.executed"]
        assert secret not in (log_dir / "pretty.jsonl").read_text(encoding="utf-8")

        # Explicit json console mode still emits raw JSON on stderr.
        json_settings = OrbiSettings(
            _env_file=None,
            log_level="INFO",
            log_dir=str(log_dir),
            log_file_name="pretty_json_mode.jsonl",
            log_to_console=True,
            log_console_format="json",
            log_to_file=False,
        )
        configure_logging(json_settings, logger_name=logger_name)
        log_event(logger, logging.INFO, "gateway.tool.executed", "JSON mode check", module="MOD-08")
        shutdown_logging(logger_name=logger_name)
        json_stderr = [line for line in capsys.readouterr().err.splitlines() if line.strip()]
        assert len(json_stderr) == 1
        parsed = json.loads(json_stderr[0])
        assert parsed["event"] == "gateway.tool.executed"
    finally:
        shutdown_logging(logger_name=logger_name)
        clear_log_secrets()
