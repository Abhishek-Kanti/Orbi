"""Real E2E tests: Telegram ingress -> MOD-03 -> MOD-04 -> MOD-07 -> MOD-08 -> MOD-14 -> Windows Notepad."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from aiogram.types import Update
from pydantic import SecretStr

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.modules.mod01_telegram import IngressOutcome, encode_option_callback
from orbi.modules.mod03_tasks import InteractionStatus, TaskStatus
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
    build_desktop_guidance_section,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    DESKTOP_INSPECT_CONTROLS_ID,
    DESKTOP_LAUNCH_APP_ID,
    DESKTOP_LIST_WINDOWS_ID,
    DESKTOP_READ_CONTROL_ID,
    DESKTOP_SET_CONTROL_VALUE_ID,
    WindowsCompanionClient,
)
from orbi.modules.mod14_windows.native_win32 import enumerate_visible_top_level_windows
from orbi.modules.mod14_windows.uia_engine import _escape_pywinauto_type_keys
from orbi.modules.mod18_delivery import ContentFormat, InteractionPresentation

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows-only Telegram->MOD-14 E2E tests")

_STRONG_HMAC = "orbi-tg-win-approval-hmac-secret-at-least-32-bytes!!"
_COMPANION_SECRET = "orbi-tg-win-companion-secret-at-least-32-bytes!!"


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _companion_executable() -> list[str]:
    scripts_dir = Path(sys.executable).resolve().parent
    exe = scripts_dir / "orbi-companion.exe"
    if exe.exists():
        return [str(exe)]
    return [sys.executable, "-m", "orbi.modules.mod14_windows.cli"]


class _RecordingTelegramSender:
    """In-process Telegram ChannelSenderPort capturing outbound messages, buttons, and edits."""

    channel_name = "telegram"
    supports_interactive_choices = True

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.edited: list[dict[str, Any]] = []
        self.callback_acks: list[dict[str, Any]] = []
        self._msg_seq = 100

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.PLAIN_TEXT,
    ) -> str:
        self._msg_seq += 1
        msg_id = str(self._msg_seq)
        self.sent.append(
            {
                "message_id": msg_id,
                "chat_id": chat_id,
                "text": text,
                "reply_to_message_id": reply_to_message_id,
                "presentation": presentation,
                "content_format": content_format,
            }
        )
        return msg_id

    def edit_message(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> None:
        self.edited.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "presentation": presentation,
                "content_format": content_format,
            }
        )

    def answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> None:
        self.callback_acks.append(
            {
                "callback_query_id": callback_query_id,
                "text": text,
                "show_alert": show_alert,
            }
        )


def _tg_message_update(
    *,
    update_id: int,
    user_id: int,
    text: str,
    chat_id: int | None = None,
    message_id: int = 1,
) -> Update:
    resolved_chat = chat_id if chat_id is not None else user_id
    return Update.model_validate(
        {
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": int(time.time()),
                "chat": {"id": resolved_chat, "type": "private"},
                "from": {"id": user_id, "is_bot": False, "first_name": "TestUser"},
                "text": text,
            },
        }
    )


def _tg_callback_update(
    *,
    update_id: int,
    user_id: int,
    callback_data: str,
    chat_id: int | None = None,
    message_id: int = 101,
) -> Update:
    resolved_chat = chat_id if chat_id is not None else user_id
    return Update.model_validate(
        {
            "update_id": update_id,
            "callback_query": {
                "id": f"cb-{update_id}",
                "from": {"id": user_id, "is_bot": False, "first_name": "TestUser"},
                "chat_instance": f"ci-{resolved_chat}",
                "data": callback_data,
                "message": {
                    "message_id": message_id,
                    "date": int(time.time()),
                    "chat": {"id": resolved_chat, "type": "private"},
                    "text": "Approval prompt",
                },
            },
        }
    )


def _make_settings(
    *,
    companion_url: str,
    owner_tg_id: int,
    allow_approvals: bool = True,
    windows_companion_enabled: bool = True,
) -> OrbiSettings:
    suffix = uuid4().hex[:8]
    return OrbiSettings(
        instance_id=f"orbi-tg-win-{suffix}",
        default_agent_id=f"orbi_tg_win_{suffix}",
        owner_tenant_slug=f"tg-win-tenant-{suffix}",
        owner_user_handle=f"tg_win_owner_{suffix}",
        owner_display_name="Telegram Desktop Owner",
        telegram_enabled=False,
        telegram_owner_user_id=owner_tg_id,
        enable_background_workers=False,
        allow_sensitive_tool_approvals=allow_approvals,
        approval_hmac_secret=SecretStr(_STRONG_HMAC),
        local_memory_profile=False,
        conversation_memory_enabled=False,
        memory_tools_enabled=False,
        memory_curation_enabled=False,
        memory_extraction_enabled=False,
        browser_tools_enabled=False,
        windows_companion_enabled=windows_companion_enabled,
        windows_companion_url=companion_url,
        windows_companion_secret=SecretStr(_COMPANION_SECRET),
        windows_companion_timeout_seconds=15.0,
        default_max_steps_per_task=10,
        default_max_execution_seconds=90.0,
    )


def _run_worker_and_delivery_step(container: OrbiRuntimeContainer) -> None:
    """Drive one synchronous MOD-03/MOD-04 execution + MOD-18 delivery pass."""
    container.process_once(max_deliveries=20)


def _pending_interactions_for_task(container: OrbiRuntimeContainer, task_id: UUID) -> list[Any]:
    assert container.pools is not None
    assert container.task_manager is not None
    with container.pools.app_connection() as conn:
        rows = conn.execute(
            """
            SELECT interaction_id
            FROM orbi_app.interaction_requests
            WHERE task_id = %s AND status = 'PENDING'
            ORDER BY created_at ASC
            """,
            (task_id,),
        ).fetchall()
    result = []
    for row in rows:
        inter = container.task_manager.get_interaction(row["interaction_id"])
        if inter is not None and inter.status == InteractionStatus.PENDING:
            result.append(inter)
    return result


def _cancel_test_task_if_open(container: OrbiRuntimeContainer, task_id: UUID | None) -> None:
    if task_id is None or container.pools is None:
        return
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'CANCELLED', claimed_by_worker_id = NULL, lease_expires_at = NULL
            WHERE task_id = %s AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED')
            """,
            (task_id,),
        )


def _terminate_pid_safely(pid: int | None) -> None:
    if not pid or pid <= 0:
        return
    subprocess.run(
        ["taskkill", "/PID", str(int(pid)), "/F"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )


@pytest.fixture
def live_notepad_companion(tmp_path: Path):
    """Launch a real standalone ``orbi-companion`` subprocess allowlisting ``notepad.exe`` and ``tmp_path``."""
    port = _find_free_loopback_port()
    base_url = f"http://127.0.0.1:{port}"
    log_path = tmp_path / "companion_e2e.log"
    env = os.environ.copy()
    env.update(
        {
            "ORBI_WINDOWS_COMPANION_HOST": "127.0.0.1",
            "ORBI_WINDOWS_COMPANION_PORT": str(port),
            "ORBI_WINDOWS_COMPANION_SECRET": _COMPANION_SECRET,
            "ORBI_WINDOWS_ALLOWED_APPS": "notepad.exe",
            "ORBI_WINDOWS_ALLOWED_FOLDERS": str(tmp_path),
            "ORBI_WINDOWS_ACTION_TIMEOUT_SECONDS": "12.0",
        }
    )
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        _companion_executable(),
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 20.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                resp = httpx.get(f"{base_url}/healthz", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    ready = True
                    break
            except Exception:
                pass
            time.sleep(0.15)
        if not ready:
            log_handle.flush()
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
            raise RuntimeError(f"Standalone orbi-companion failed to start: {tail}")
        yield base_url, tmp_path
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=8.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        log_handle.close()


def test_desktop_guidance_prompt_invariance_and_rules() -> None:
    """Desktop prompt guidance is omitted when disabled and enforces truthful desktop workflow when enabled."""
    assert build_desktop_guidance_section(authorized_desktop_tool_ids=()) is None
    assert build_desktop_guidance_section(authorized_desktop_tool_ids=("notes.add_note",)) is None

    sec_enabled = build_desktop_guidance_section(
        authorized_desktop_tool_ids=ALL_DESKTOP_TOOL_IDS,
        has_notes_tools=True,
        approvals_enabled=True,
    )
    assert sec_enabled is not None
    assert sec_enabled.title == "Desktop Automation Guidance"
    assert "NEVER claim you cannot access" in sec_enabled.content
    assert "NEVER silently substitute `notes.add_note`" in sec_enabled.content
    assert "desktop.launch_app" in sec_enabled.content
    assert "desktop.inspect_controls" in sec_enabled.content
    assert "desktop.set_control_value" in sec_enabled.content
    assert "COMPANION_UNAVAILABLE" in sec_enabled.content
    assert "ADR-004 human approval" in sec_enabled.content

    sec_no_approvals = build_desktop_guidance_section(
        authorized_desktop_tool_ids=ALL_DESKTOP_TOOL_IDS,
        has_notes_tools=True,
        approvals_enabled=False,
    )
    assert sec_no_approvals is not None
    assert "ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false" in sec_no_approvals.content

    assert _escape_pywinauto_type_keys("hello (from Orbi) + 100% {ok}^~") == (
        "hello {(}from Orbi{)} {+} 100{%} {{}ok{}}{^}{~}"
    )


def test_telegram_open_notepad_and_write_hello_from_orbi_real_e2e(
    live_notepad_companion: tuple[str, Path],
) -> None:
    """Full real E2E: Telegram owner message -> Approve -> real Windows Notepad -> write & read back."""
    companion_url, work_dir = live_notepad_companion
    target_file = work_dir / "orbi_telegram_e2e.txt"
    target_file.write_text("", encoding="utf-8")

    pre_existing_notepad_pids = {
        w.pid for w in enumerate_visible_top_level_windows() if w.process_name == "notepad.exe"
    }
    launched_window_pids: set[int] = set()
    observed_requests: list[ModelGenerateRequest] = []
    captured_hwnd: list[int] = []
    captured_read_back: list[str] = []

    def _model_handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
        observed_requests.append(req)
        tool_ids = {t.tool_id for t in req.authorized_tools}
        assert DESKTOP_LAUNCH_APP_ID in tool_ids
        assert DESKTOP_INSPECT_CONTROLS_ID in tool_ids
        assert DESKTOP_SET_CONTROL_VALUE_ID in tool_ids
        assert DESKTOP_READ_CONTROL_ID in tool_ids
        assert "[Desktop Automation Guidance]" in req.messages[0].content

        tool_msgs = [m for m in req.messages if m.role.value == "tool"]
        if not tool_msgs:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-launch-notepad",
                        tool_id=DESKTOP_LAUNCH_APP_ID,
                        arguments={
                            "app_name": "notepad.exe",
                            "file_path": str(target_file),
                            "wait_timeout_seconds": 8.0,
                        },
                    ),
                ),
            )

        last = tool_msgs[-1]
        data = json.loads(last.content)
        if last.tool_name == DESKTOP_LAUNCH_APP_ID:
            hwnd = int(data["window"]["hwnd"])
            pid = int(data["window"]["pid"])
            captured_hwnd.append(hwnd)
            if pid not in pre_existing_notepad_pids:
                launched_window_pids.add(pid)
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-inspect-notepad",
                        tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                        arguments={
                            "hwnd": hwnd,
                            "control_type": "Document",
                            "max_controls": 40,
                        },
                    ),
                ),
            )

        if last.tool_name == DESKTOP_INSPECT_CONTROLS_ID:
            controls = data.get("controls") or []
            assert controls, f"Expected Notepad Document control in inspect output: {data}"
            doc_ref = str(controls[0]["ref_id"])
            snap_id = str(data["snapshot_id"])
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-write-notepad",
                        tool_id=DESKTOP_SET_CONTROL_VALUE_ID,
                        arguments={
                            "hwnd": captured_hwnd[-1],
                            "snapshot_id": snap_id,
                            "ref_id": doc_ref,
                            "value": "hello from Orbi",
                        },
                    ),
                ),
            )

        if last.tool_name == DESKTOP_SET_CONTROL_VALUE_ID:
            assert data.get("updated") is True
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-read-notepad",
                        tool_id=DESKTOP_READ_CONTROL_ID,
                        arguments={
                            "hwnd": captured_hwnd[-1],
                            "control_type": "Document",
                        },
                    ),
                ),
            )

        if last.tool_name == DESKTOP_READ_CONTROL_ID:
            captured_read_back.append(str(data.get("value") or ""))
            return ModelGenerateResponse(
                content=f"Opened Notepad and wrote '{data.get('value')}' into it (verified via UIA read-back).",
            )

        raise AssertionError(f"Unexpected tool message: {last.tool_name} -> {data}")

    owner_tg_id = 910000000 + int(uuid4().int % 1000000)
    sender = _RecordingTelegramSender()
    settings = _make_settings(
        companion_url=companion_url,
        owner_tg_id=owner_tg_id,
        allow_approvals=True,
    )
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=StubModelAdapter([_model_handler] * 12),
        channel_sender=sender,
    )

    async def _run() -> None:
        await container.start()
        try:
            assert container.telegram_ingress is not None
            assert container.task_manager is not None
            assert container.pools is not None
            assert container.owner_bootstrap is not None

            # 1. Owner sends natural-language Telegram request.
            upd1 = _tg_message_update(
                update_id=int(uuid4().int % 1_000_000_000),
                user_id=owner_tg_id,
                text="Open notepad on my windows desktop and write hello from Orbi.",
            )
            ing1 = container.telegram_ingress.handle_update(upd1)
            assert ing1.outcome == IngressOutcome.ACCEPTED
            assert ing1.task_id is not None

            # 2. First worker tick -> pauses for ADR-004 approval on desktop.launch_app.
            _run_worker_and_delivery_step(container)
            t1 = container.task_manager.get_task(ing1.task_id)
            assert t1 is not None and t1.status == TaskStatus.WAITING_FOR_USER
            pending_launch = _pending_interactions_for_task(container, ing1.task_id)
            assert len(pending_launch) == 1
            launch_inter = pending_launch[0]
            assert launch_inter.prompt_payload["tool_id"] == DESKTOP_LAUNCH_APP_ID
            assert any(
                m["presentation"] is not None
                and m["presentation"].interaction_id == launch_inter.interaction_id
                and [b.option_id for b in m["presentation"].buttons] == ["approve", "reject"]
                for m in sender.sent
            )

            # 3. Owner taps Approve button in Telegram -> launches real Notepad -> pauses on set_control_value.
            cb_launch = _tg_callback_update(
                update_id=int(uuid4().int % 1_000_000_000),
                user_id=owner_tg_id,
                callback_data=encode_option_callback(
                    interaction_id=launch_inter.interaction_id,
                    interaction_version=launch_inter.interaction_version,
                    option_id="approve",
                ),
            )
            cb_res1 = container.telegram_ingress.handle_update(cb_launch)
            assert cb_res1.outcome == IngressOutcome.ACCEPTED

            _run_worker_and_delivery_step(container)
            t2 = container.task_manager.get_task(ing1.task_id)
            assert t2 is not None and t2.status == TaskStatus.WAITING_FOR_USER
            pending_write = _pending_interactions_for_task(container, ing1.task_id)
            assert len(pending_write) == 1
            write_inter = pending_write[0]
            assert write_inter.prompt_payload["tool_id"] == DESKTOP_SET_CONTROL_VALUE_ID
            assert write_inter.prompt_payload["arguments"]["value"] == "hello from Orbi"

            # 4. Owner taps Approve button in Telegram -> writes "hello from Orbi" into real Notepad -> verifies!
            cb_write = _tg_callback_update(
                update_id=int(uuid4().int % 1_000_000_000),
                user_id=owner_tg_id,
                callback_data=encode_option_callback(
                    interaction_id=write_inter.interaction_id,
                    interaction_version=write_inter.interaction_version,
                    option_id="approve",
                ),
            )
            cb_res2 = container.telegram_ingress.handle_update(cb_write)
            assert cb_res2.outcome == IngressOutcome.ACCEPTED

            _run_worker_and_delivery_step(container)
            t_final = container.task_manager.get_task(ing1.task_id)
            assert t_final is not None and t_final.status == TaskStatus.COMPLETED
            assert captured_read_back == ["hello from Orbi"]
            assert any("hello from Orbi" in m["text"] for m in sender.sent)

            # Confirm zero notes.* fallback was ever invoked.
            with container.pools.app_connection() as conn:
                receipts = conn.execute(
                    """
                    SELECT tool_id, status
                    FROM orbi_app.step_execution_receipts
                    WHERE task_id = %s
                    ORDER BY created_at ASC
                    """,
                    (ing1.task_id,),
                ).fetchall()
            executed_tool_ids = [r["tool_id"] for r in receipts]
            assert "notes.add_note" not in executed_tool_ids
            assert executed_tool_ids == [
                DESKTOP_LAUNCH_APP_ID,
                DESKTOP_INSPECT_CONTROLS_ID,
                DESKTOP_SET_CONTROL_VALUE_ID,
                DESKTOP_READ_CONTROL_ID,
            ]
            assert all(r["status"] == "CONFIRMED_SUCCESS" for r in receipts)

            # 5. Regression check: launching Notepad a second time while Windows 11 Notepad is already open
            # must reuse the authorized single-instance window instead of timing out!
            second_file = work_dir / "orbi_telegram_e2e_second.txt"
            second_file.write_text("", encoding="utf-8")
            client = WindowsCompanionClient(base_url=companion_url, secret=_COMPANION_SECRET)
            relaunch = client.launch_app(
                tenant_id=container.owner_bootstrap.tenant_id,
                user_id=container.owner_bootstrap.owner_user_id,
                app_name="notepad.exe",
                file_path=str(second_file),
                wait_timeout_seconds=6.0,
            )
            assert relaunch["launched"] is True
            assert relaunch["window"]["process_name"] == "notepad.exe"
            relaunch_pid = int(relaunch["window"]["pid"])
            if relaunch_pid not in pre_existing_notepad_pids:
                launched_window_pids.add(relaunch_pid)
        finally:
            await container.stop()
            for pid in launched_window_pids:
                _terminate_pid_safely(pid)

    asyncio.run(_run())


def test_telegram_approval_reject_executes_zero_times(
    live_notepad_companion: tuple[str, Path],
) -> None:
    """Rejecting a desktop approval in Telegram executes the desktop write zero times."""
    companion_url, work_dir = live_notepad_companion
    target_file = work_dir / "should_not_open.txt"
    target_file.write_text("", encoding="utf-8")

    def _model_handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
        tool_msgs = [m for m in req.messages if m.role.value == "tool"]
        if not tool_msgs:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-launch-reject",
                        tool_id=DESKTOP_LAUNCH_APP_ID,
                        arguments={"app_name": "notepad.exe", "file_path": str(target_file)},
                    ),
                ),
            )
        obs = json.loads(tool_msgs[-1].content)
        assert obs["approved"] is False
        assert obs["decision"] == "REJECT"
        return ModelGenerateResponse(content="Understood — Notepad was not opened because you rejected the request.")

    owner_tg_id = 920000000 + int(uuid4().int % 1000000)
    sender = _RecordingTelegramSender()
    settings = _make_settings(companion_url=companion_url, owner_tg_id=owner_tg_id)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=StubModelAdapter([_model_handler] * 12),
        channel_sender=sender,
    )

    async def _run() -> None:
        await container.start()
        try:
            assert container.telegram_ingress is not None
            assert container.task_manager is not None
            assert container.pools is not None

            ing = container.telegram_ingress.handle_update(
                _tg_message_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=owner_tg_id,
                    text="Open Notepad on Windows.",
                )
            )
            assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None

            _run_worker_and_delivery_step(container)
            pending = _pending_interactions_for_task(container, ing.task_id)
            assert len(pending) == 1
            inter = pending[0]

            # Owner rejects via Telegram callback button.
            cb = container.telegram_ingress.handle_update(
                _tg_callback_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=owner_tg_id,
                    callback_data=encode_option_callback(
                        interaction_id=inter.interaction_id,
                        interaction_version=inter.interaction_version,
                        option_id="reject",
                    ),
                )
            )
            assert cb.outcome == IngressOutcome.ACCEPTED

            _run_worker_and_delivery_step(container)
            task = container.task_manager.get_task(ing.task_id)
            assert task is not None and task.status == TaskStatus.COMPLETED
            assert any("rejected" in m["text"].lower() for m in sender.sent)

            with container.pools.app_connection() as conn:
                receipt_count = conn.execute(
                    "SELECT COUNT(*) AS n FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                    (ing.task_id,),
                ).fetchone()
            assert receipt_count is not None and int(receipt_count["n"]) == 0
        finally:
            await container.stop()

    asyncio.run(_run())


def test_telegram_unauthorized_user_cannot_control_desktop_or_approve(
    live_notepad_companion: tuple[str, Path],
) -> None:
    """Unbound and non-owner Telegram users are denied fail-closed for desktop requests and approvals."""
    companion_url, work_dir = live_notepad_companion
    target_file = work_dir / "owner_only.txt"
    target_file.write_text("", encoding="utf-8")

    def _model_handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
        return ModelGenerateResponse(
            content="",
            tool_calls=(
                ModelToolCall(
                    call_id="tc-owner-launch",
                    tool_id=DESKTOP_LAUNCH_APP_ID,
                    arguments={"app_name": "notepad.exe", "file_path": str(target_file)},
                ),
            ),
        )

    owner_tg_id = 930000000 + int(uuid4().int % 1000000)
    intruder_tg_id = owner_tg_id + 777
    bound_other_tg_id = owner_tg_id + 888
    sender = _RecordingTelegramSender()
    settings = _make_settings(companion_url=companion_url, owner_tg_id=owner_tg_id)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=StubModelAdapter([_model_handler] * 12),
        channel_sender=sender,
    )

    async def _run() -> None:
        await container.start()
        try:
            assert container.telegram_ingress is not None
            assert container.task_manager is not None
            assert container.binding_repo is not None
            assert container.owner_bootstrap is not None
            assert container.pools is not None

            # 1. Unbound Telegram user cannot even create a task.
            unbound_res = container.telegram_ingress.handle_update(
                _tg_message_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=intruder_tg_id,
                    text="Open notepad on Windows desktop",
                )
            )
            assert unbound_res.outcome == IngressOutcome.REJECTED_UNBOUND
            assert unbound_res.task_id is None

            # 2. Owner initiates a sensitive desktop launch -> pending approval.
            owner_ing = container.telegram_ingress.handle_update(
                _tg_message_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=owner_tg_id,
                    text="Open notepad",
                )
            )
            assert owner_ing.outcome == IngressOutcome.ACCEPTED and owner_ing.task_id is not None
            _run_worker_and_delivery_step(container)
            pending = _pending_interactions_for_task(container, owner_ing.task_id)
            assert len(pending) == 1
            owner_inter = pending[0]

            # 3. Create a second bound Telegram user in the same tenant (WITHOUT owner/approver privileges).
            other_user_id = uuid4()
            with container.pools.app_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_app.users (user_id, handle, display_name)
                    VALUES (%s, %s, 'Non-Owner Member')
                    """,
                    (other_user_id, f"member_{other_user_id.hex[:8]}"),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                    VALUES (%s, %s, 'MEMBER')
                    """,
                    (container.owner_bootstrap.tenant_id, other_user_id),
                )
            container.binding_repo.upsert_binding(
                tenant_id=container.owner_bootstrap.tenant_id,
                user_id=other_user_id,
                channel="telegram",
                external_user_id=str(bound_other_tg_id),
                external_chat_id=str(bound_other_tg_id),
            )

            # 4. Non-owner bound Telegram user is denied ingress to owner's agent AND denied approving owner's interaction!
            other_msg = container.telegram_ingress.handle_update(
                _tg_message_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=bound_other_tg_id,
                    text="Open notepad on owner's Windows desktop",
                )
            )
            assert other_msg.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
            assert other_msg.task_id is None

            other_cb = container.telegram_ingress.handle_update(
                _tg_callback_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=bound_other_tg_id,
                    callback_data=encode_option_callback(
                        interaction_id=owner_inter.interaction_id,
                        interaction_version=owner_inter.interaction_version,
                        option_id="approve",
                    ),
                )
            )
            assert other_cb.outcome == IngressOutcome.REJECTED_UNAUTHORIZED

            # Owner's interaction must remain PENDING and unmutated (non-invalidating deny!).
            still_pending = container.task_manager.get_interaction(owner_inter.interaction_id)
            assert still_pending is not None
            assert still_pending.status == InteractionStatus.PENDING
            assert still_pending.interaction_version == owner_inter.interaction_version
        finally:
            _cancel_test_task_if_open(container, locals().get("owner_ing").task_id if locals().get("owner_ing") else None)
            await container.stop()

    asyncio.run(_run())


def test_telegram_companion_offline_returns_meaningful_error_no_notes_substitution() -> None:
    """When Windows Companion is offline, Telegram gets an honest COMPANION_UNAVAILABLE error without notes fallback."""
    dead_port = _find_free_loopback_port()
    dead_url = f"http://127.0.0.1:{dead_port}"
    observed_tool_errors: list[dict[str, Any]] = []

    def _model_handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
        tool_msgs = [m for m in req.messages if m.role.value == "tool"]
        if not tool_msgs:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-list-offline",
                        tool_id=DESKTOP_LIST_WINDOWS_ID,
                        arguments={"app_name": "notepad.exe"},
                    ),
                ),
            )
        obs = json.loads(tool_msgs[-1].content)
        observed_tool_errors.append(obs)
        assert obs.get("error") == "COMPANION_UNAVAILABLE"
        return ModelGenerateResponse(
            content=(
                "I could not reach the local Windows Companion service (COMPANION_UNAVAILABLE). "
                "Please start `orbi-companion` and try again."
            )
        )

    owner_tg_id = 940000000 + int(uuid4().int % 1000000)
    sender = _RecordingTelegramSender()
    settings = _make_settings(companion_url=dead_url, owner_tg_id=owner_tg_id)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=StubModelAdapter([_model_handler] * 12),
        channel_sender=sender,
    )

    async def _run() -> None:
        # Container starts cleanly even when companion is offline (non-fatal warning).
        await container.start()
        try:
            assert container.telegram_ingress is not None
            assert container.task_manager is not None
            assert container.pools is not None

            ing = container.telegram_ingress.handle_update(
                _tg_message_update(
                    update_id=int(uuid4().int % 1_000_000_000),
                    user_id=owner_tg_id,
                    text="Open notepad on my windows desktop and write hello from Orbi.",
                )
            )
            assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None

            _run_worker_and_delivery_step(container)
            task = container.task_manager.get_task(ing.task_id)
            assert task is not None and task.status == TaskStatus.COMPLETED
            assert len(observed_tool_errors) == 1
            assert observed_tool_errors[0]["error"] == "COMPANION_UNAVAILABLE"
            assert any("COMPANION_UNAVAILABLE" in m["text"] for m in sender.sent)

            with container.pools.app_connection() as conn:
                notes_calls = conn.execute(
                    """
                    SELECT COUNT(*) AS n
                    FROM orbi_app.step_execution_receipts
                    WHERE task_id = %s AND tool_id LIKE 'notes.%%'
                    """,
                    (ing.task_id,),
                ).fetchone()
            assert notes_calls is not None and int(notes_calls["n"]) == 0
        finally:
            await container.stop()

    asyncio.run(_run())


def test_orbi_companion_cli_loads_dotenv_file_defaults(tmp_path: Path) -> None:
    """``orbi-companion`` reads ORBI_WINDOWS_* settings from .env while letting os.environ override."""
    port = _find_free_loopback_port()
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                f"ORBI_WINDOWS_COMPANION_PORT={port}",
                f"ORBI_WINDOWS_COMPANION_SECRET={_COMPANION_SECRET}",
                "ORBI_WINDOWS_ALLOWED_APPS=notepad.exe,calc.exe",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    log_path = tmp_path / "dotenv_companion.log"
    clean_env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("ORBI_WINDOWS_")
    }
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [*_companion_executable(), "--env-file", str(env_file)],
        env=clean_env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 15.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                resp = httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    ready = True
                    break
            except Exception:
                pass
            time.sleep(0.15)
        assert ready, f"orbi-companion failed to boot from .env: {log_path.read_text(errors='replace')[-800:]}"
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=8.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        log_handle.close()
