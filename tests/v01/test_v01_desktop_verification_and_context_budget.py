"""Focused regression & real Windows E2E tests for MOD-14 verification, token budgeting, chunked outputs, and Cohere caching."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx
import pytest
from langchain_core.messages import AIMessage

from orbi.config import get_settings
from orbi.db.pool import DatabasePools
from orbi.modules.mod04_runtime import (
    RUNTIME_READ_TOOL_OUTPUT_ACTION,
    LangChainChatModelAdapter,
    ModelGenerateRequest,
    ModelMessage,
    ModelRole,
    ModelToolCall,
    ToolSchemaSpec,
    format_tool_output_for_model,
    prepare_budgeted_context,
    read_tool_output_chunk,
)
from orbi.modules.mod04_runtime.conversation_context import sanitize_tool_pairings
from orbi.modules.mod04_runtime.model_adapter import (
    _build_cohere_v2_tools,
    _build_provider_tool_definitions,
    _configure_cohere_v2_compatibility,
    _extract_token_usage_details,
)
from orbi.modules.mod14_windows import (
    CompanionOperationError,
    CompanionPolicy,
    CompanionUncertainOutcomeError,
    KillSwitchState,
    WindowsCompanionClient,
)
from orbi.modules.mod14_windows.native_win32 import (
    NativeWindowsController,
    enumerate_visible_top_level_windows,
)
from orbi.modules.mod14_windows.uia_engine import (
    WindowsUIAEngine,
    _verify_control_value_matches,
)
from orbi.tools import build_add_note_definition, build_get_current_time_definition


def _assert_valid_tool_pairing(messages: tuple[ModelMessage, ...]) -> None:
    """Assert strict provider-valid 1-to-1 ASSISTANT(tool_calls) <-> TOOL pairing."""
    non_sys = [m for m in messages if m.role != ModelRole.SYSTEM]
    assert tuple(non_sys) == sanitize_tool_pairings(non_sys)
    idx = 0
    while idx < len(non_sys):
        m = non_sys[idx]
        assert m.role != ModelRole.TOOL, f"Orphaned TOOL message at index {idx}"
        if m.role == ModelRole.ASSISTANT and m.tool_calls:
            expected_ids = [tc.call_id for tc in m.tool_calls]
            got_ids: list[str] = []
            idx += 1
            while idx < len(non_sys) and non_sys[idx].role == ModelRole.TOOL:
                got_ids.append(non_sys[idx].tool_call_id or "")
                idx += 1
            assert got_ids == expected_ids
            continue
        idx += 1


@pytest.mark.skipif(sys.platform != "win32", reason="Windows-only real Notepad UIA test")
def test_real_windows_notepad_write_replace_clear_and_focus_verification(tmp_path: Path) -> None:
    """Real Windows 11 Notepad: verify write, replace (multi-line), clear (''), and focus."""
    pre_pids = {
        w.pid for w in enumerate_visible_top_level_windows() if w.process_name == "notepad.exe"
    }
    target_file = tmp_path / "orbi_verify_ops.txt"
    target_file.write_text("Old existing line 1\nOld existing line 2", encoding="utf-8")

    policy = CompanionPolicy(allowed_apps=("notepad.exe",), allowed_folders=(str(tmp_path),))
    ks = KillSwitchState()
    native = NativeWindowsController(policy=policy, kill_switch=ks)
    uia = WindowsUIAEngine(native=native, kill_switch=ks)
    tid, uid = uuid4(), uuid4()
    launched_pid: int | None = None
    try:
        launched = native.launch_app(
            tenant_id=tid,
            user_id=uid,
            app_name="notepad.exe",
            file_path=str(target_file),
            wait_timeout_seconds=8.0,
        )
        hwnd = int(launched["window"]["hwnd"])
        launched_pid = int(launched["window"]["pid"])
        time.sleep(0.4)

        insp = uia.inspect_controls(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            control_type="Document",
            max_controls=20,
        )
        assert insp["controls"], f"Expected Document control in Notepad: {insp}"
        snap_id = insp["snapshot_id"]
        ref_id = insp["controls"][0]["ref_id"]

        # Focus verification reports structured status.
        focus_res = uia.focus_control(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
        )
        assert focus_res["focused"] is True
        assert focus_res["verification_status"] in ("VERIFIED", "FAILED", "UNVERIFIED")

        # 1. Replace existing multi-line text.
        rep = uia.set_control_value(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
            value="hello from Orbi\nLine two!",
        )
        assert rep["updated"] is True
        assert rep["verified"] is True
        assert rep["verification_status"] == "VERIFIED"
        rb1 = uia.read_control(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
        )
        assert rb1["value"].replace("\r\n", "\n").replace("\r", "\n") == "hello from Orbi\nLine two!"

        # 2. Clear text completely (value="").
        clr = uia.set_control_value(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
            value="",
        )
        assert clr["updated"] is True
        assert clr["verified"] is True
        assert clr["verification_status"] == "VERIFIED"
        assert clr["read_back_length"] == 0
        rb2 = uia.read_control(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
        )
        assert rb2["value"] == ""

        # 3. Write fresh text after clearing.
        wr = uia.set_control_value(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
            value="Fresh text after clear",
        )
        assert wr["updated"] is True
        assert wr["verified"] is True
        assert wr["verification_status"] == "VERIFIED"
        rb3 = uia.read_control(
            tenant_id=tid,
            user_id=uid,
            hwnd=hwnd,
            snapshot_id=snap_id,
            ref_id=ref_id,
        )
        assert rb3["value"] == "Fresh text after clear"
    finally:
        uia.close()
        if launched_pid and launched_pid not in pre_pids:
            subprocess.run(
                ["taskkill", "/PID", str(launched_pid), "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )


def test_uia_set_control_value_fallback_mismatch_and_uncertain_outcome(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify silent ValuePattern failure triggers fallback, persistent mismatch fails, and unreadable post-state escalates uncertain."""
    assert _verify_control_value_matches("a\nb", "a\r\nb") == (True, None)
    ok, reason = _verify_control_value_matches("", "stale content")
    assert ok is False and reason is not None

    policy = CompanionPolicy(allowed_apps=("notepad.exe",))
    ks = KillSwitchState()
    native = NativeWindowsController(policy=policy, kill_switch=ks)
    uia = WindowsUIAEngine(native=native, kill_switch=ks)
    tid, uid = uuid4(), uuid4()

    class _FakeValIface:
        CurrentIsReadOnly = False

        def __init__(self, state: dict[str, Any], *, ignore_set: bool) -> None:
            self._state = state
            self._ignore_set = ignore_set

        @property
        def CurrentValue(self) -> str:
            if self._state.get("read_error"):
                raise RuntimeError("COM disconnected during read-back")
            return str(self._state["text"])

        def SetValue(self, val: str) -> None:
            if not self._ignore_set:
                self._state["text"] = val

    class _FakeWrapper:
        def __init__(self, state: dict[str, Any], *, ignore_set: bool, ignore_keys: bool = False) -> None:
            self._state = state
            self._ignore_keys = ignore_keys
            self.iface_value = _FakeValIface(state, ignore_set=ignore_set)
            self.element_info = SimpleNamespace(
                control_type="Document",
                enabled=True,
                name="Text editor",
                element=SimpleNamespace(CurrentIsPassword=False),
            )

        def set_focus(self) -> None:
            pass

        def type_keys(self, keys: str, **_kwargs: Any) -> None:
            if self._ignore_keys:
                return
            if keys == "^a{BACKSPACE}":
                self._state["text"] = ""
            else:
                self._state["text"] = keys

    fake_win = SimpleNamespace(hwnd=9999, process_name="notepad.exe")
    monkeypatch.setattr(native, "activate_window", lambda **kw: {"activated": True})

    try:
        # Case 1: ValuePattern silently ignores clear (''), fallback focused_type_keys clears and verifies!
        s1 = {"text": "old text"}
        w1 = _FakeWrapper(s1, ignore_set=True, ignore_keys=False)
        monkeypatch.setattr(uia, "_resolve_control_on_thread", lambda **kw: (fake_win, w1, "ctrl_001"))
        res1 = uia.set_control_value(tenant_id=tid, user_id=uid, hwnd=9999, value="")
        assert res1["updated"] is True
        assert res1["verified"] is True
        assert res1["fallback_used"] is True
        assert res1["method"] == "focused_type_keys"
        assert res1["read_back_length"] == 0

        # Case 2: Both ValuePattern and fallback fail to change text -> NEVER claims success!
        s2 = {"text": "stubborn text"}
        w2 = _FakeWrapper(s2, ignore_set=True, ignore_keys=True)
        monkeypatch.setattr(uia, "_resolve_control_on_thread", lambda **kw: (fake_win, w2, "ctrl_001"))
        with pytest.raises(CompanionOperationError) as exc_mismatch:
            uia.set_control_value(tenant_id=tid, user_id=uid, hwnd=9999, value="")
        assert exc_mismatch.value.error_code == "DESKTOP_SET_VALUE_VERIFICATION_FAILED"

        # Case 3: Post-write verification read-back errors -> DESKTOP_STATE_VERIFICATION_UNCERTAIN (504)
        # and WindowsCompanionClient maps it to CompanionUncertainOutcomeError -> MOD-08 UNKNOWN_OUTCOME!
        def _boom_read(_wrapper: Any) -> str:
            raise RuntimeError("UIA bridge dropped after write")

        s3 = {"text": "before"}
        w3 = _FakeWrapper(s3, ignore_set=False)
        monkeypatch.setattr(uia, "_resolve_control_on_thread", lambda **kw: (fake_win, w3, "ctrl_001"))
        monkeypatch.setattr("orbi.modules.mod14_windows.uia_engine._read_wrapper_text", _boom_read)
        with pytest.raises(CompanionOperationError) as exc_unc:
            uia.set_control_value(tenant_id=tid, user_id=uid, hwnd=9999, value="after")
        assert exc_unc.value.error_code == "DESKTOP_STATE_VERIFICATION_UNCERTAIN"
        assert exc_unc.value.status_code == 504

        # Verify client maps DESKTOP_STATE_VERIFICATION_UNCERTAIN to CompanionUncertainOutcomeError.
        def _mock_transport_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                504,
                json={
                    "detail": {
                        "error_code": "DESKTOP_STATE_VERIFICATION_UNCERTAIN",
                        "message": "Verification uncertain",
                        "retryable": False,
                    }
                },
            )

        client = WindowsCompanionClient(
            base_url="http://127.0.0.1:8765",
            secret="test-secret-for-uncertain-outcome-123456",
            transport=httpx.MockTransport(_mock_transport_handler),
        )
        with pytest.raises(CompanionUncertainOutcomeError) as exc_client:
            client.set_control_value(tenant_id=tid, user_id=uid, hwnd=9999, value="after")
        assert exc_client.value.error_code == "DESKTOP_STATE_VERIFICATION_UNCERTAIN"
    finally:
        uia.close()


def test_large_tool_output_preview_and_scoped_chunked_retrieval_postgres() -> None:
    """Large tool outputs produce compact previews and support tenant/task/owner-scoped chunk retrieval."""
    big_payload = {
        "tier": "UIA",
        "snapshot_id": "snap-big123",
        "count": 80,
        "controls": [
            {"ref_id": f"ctrl_{i:03d}", "control_type": "Button", "name": f"Action Button {i} " + ("x" * 40)}
            for i in range(1, 81)
        ],
    }
    receipt_id = uuid4()
    formatted = format_tool_output_for_model(
        big_payload,
        receipt_id=receipt_id,
        tool_id="desktop.inspect_controls",
        inline_max_chars=1200,
        preview_chars=500,
    )
    assert formatted.is_preview is True
    assert formatted.omitted_chars > 0
    assert len(formatted.content) <= 1600
    env = json.loads(formatted.content)
    assert env["tool_output_truncated"] is True
    assert env["output_ref"] == str(receipt_id)
    assert RUNTIME_READ_TOOL_OUTPUT_ACTION in env["retrieval_hint"]

    # Small output remains inline untouched.
    small = format_tool_output_for_model(
        {"ok": True, "count": 1},
        receipt_id=uuid4(),
        tool_id="desktop.list_windows",
    )
    assert small.is_preview is False
    assert small.omitted_chars == 0

    # Verify PostgreSQL-backed chunked retrieval + strict tenant/task/user isolation.
    from orbi.modules.mod07_tool_registry import ToolRegistry
    from orbi.modules.mod14_windows.tools import build_desktop_inspect_controls_definition

    pools = DatabasePools(get_settings())
    pools.open()
    inspect_tool_def = build_desktop_inspect_controls_definition()
    ToolRegistry(pools).register_tool(inspect_tool_def)
    tenant_a, tenant_b = uuid4(), uuid4()
    user_a, user_b = uuid4(), uuid4()
    task_a, task_other = uuid4(), uuid4()
    exec_a = uuid4()
    try:
        with pools.app_connection() as conn:
            for tid, slug in ((tenant_a, f"chunk-ta-{tenant_a.hex[:8]}"), (tenant_b, f"chunk-tb-{tenant_b.hex[:8]}")):
                conn.execute(
                    "INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) VALUES (%s, %s, 'Chunk Test', 'PERSONAL')",
                    (tid, slug),
                )
            for uid, h in ((user_a, f"chunk_ua_{user_a.hex[:8]}"), (user_b, f"chunk_ub_{user_b.hex[:8]}")):
                conn.execute(
                    "INSERT INTO orbi_app.users (user_id, handle, display_name) VALUES (%s, %s, 'Chunk User')",
                    (uid, h),
                )
            conn.execute(
                """
                INSERT INTO orbi_app.tasks (
                    task_id, tenant_id, owner_user_id, owner_principal, execution_id, thread_id,
                    agent_id, title, status, input_payload, trace_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'orbi_assistant', 'Chunk Test', 'RUNNING', '{}'::jsonb, %s)
                """,
                (task_a, tenant_a, user_a, f"user:{user_a}", exec_a, str(task_a), uuid4()),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.step_execution_receipts (
                    receipt_id, tenant_id, task_id, execution_id, logical_step_id,
                    tool_id, tool_version, canonical_arguments_hash, target_resource,
                    action_idempotency_key, external_idempotency_mode, status,
                    policy_version, dispatched_claim_epoch, sanitized_output
                )
                VALUES (
                    %s, %s, %s, %s, 'step-1',
                    %s, %s, 'hash123', 'resource:desktop',
                    %s, 'PROVIDER_IDEMPOTENCY_KEY', 'CONFIRMED_SUCCESS',
                    1, 1, %s::jsonb
                )
                """,
                (
                    receipt_id,
                    tenant_a,
                    task_a,
                    exec_a,
                    inspect_tool_def.tool_id,
                    inspect_tool_def.tool_version,
                    f"idem-{receipt_id.hex}",
                    json.dumps(big_payload),
                ),
            )

        # Paginate full output in 1000-char chunks and reconstruct exact canonical JSON.
        reconstructed = []
        offset = 0
        chunks = 0
        while True:
            res = read_tool_output_chunk(
                pools=pools,
                tenant_id=tenant_a,
                task_id=task_a,
                owner_user_id=user_a,
                output_ref=str(receipt_id),
                offset=offset,
                limit=1000,
            )
            assert res["found"] is True
            assert res["status"] == "OK"
            reconstructed.append(res["content"])
            chunks += 1
            if not res["has_more"]:
                break
            offset = res["next_offset"]
        assert chunks >= 3
        assert json.loads("".join(reconstructed)) == big_payload

        # Cross-tenant, cross-user, and cross-task reads must ALL fail closed!
        for bad_t, bad_task, bad_u in (
            (tenant_b, task_a, user_a),
            (tenant_a, task_a, user_b),
            (tenant_a, task_other, user_a),
        ):
            denied = read_tool_output_chunk(
                pools=pools,
                tenant_id=bad_t,
                task_id=bad_task,
                owner_user_id=bad_u,
                output_ref=str(receipt_id),
            )
            assert denied["found"] is False
            assert denied["status"] == "TOOL_OUTPUT_NOT_FOUND"
    finally:
        with pools.app_connection() as conn:
            conn.execute("DELETE FROM orbi_app.step_execution_receipts WHERE receipt_id = %s", (receipt_id,))
            conn.execute("DELETE FROM orbi_app.tasks WHERE task_id = %s", (task_a,))
            conn.execute("DELETE FROM orbi_app.users WHERE user_id IN (%s, %s)", (user_a, user_b))
            conn.execute("DELETE FROM orbi_app.tenants WHERE tenant_id IN (%s, %s)", (tenant_a, tenant_b))
        pools.close()


def test_context_budget_progressive_compaction_and_protocol_validity() -> None:
    """In-task compaction preserves system prefix, active user goal, latest tool pair, and strict 1-to-1 tool pairing."""
    sys_msg = ModelMessage(role=ModelRole.SYSTEM, content="[1. System Role]\nYou are Orbi.")
    # Prior conversation history (2 turns)
    hist_u1 = ModelMessage(role=ModelRole.USER, content="Earlier turn question " + ("a" * 600))
    hist_a1 = ModelMessage(role=ModelRole.ASSISTANT, content="Earlier turn answer " + ("b" * 600))
    hist_u2 = ModelMessage(role=ModelRole.USER, content="Second prior question " + ("c" * 600))
    hist_a2 = ModelMessage(role=ModelRole.ASSISTANT, content="Second prior answer " + ("d" * 600))

    # Active task with 3 completed tool rounds (first 2 bulky, 3rd is latest and MUST stay intact!)
    active_u = ModelMessage(role=ModelRole.USER, content="Replace text in Notepad with hello from Orbi.")
    tc1 = ModelToolCall(call_id="c1", tool_id="desktop.list_windows", arguments={})
    a_tc1 = ModelMessage(role=ModelRole.ASSISTANT, content="", tool_calls=(tc1,))
    t_res1 = ModelMessage(
        role=ModelRole.TOOL,
        tool_call_id="c1",
        tool_name="desktop.list_windows",
        content=json.dumps({"tier": "NATIVE", "count": 20, "windows": [{"hwnd": 100 + i, "title": f"Win {i} " + ("z" * 80)} for i in range(20)]}),
    )
    tc2 = ModelToolCall(call_id="c2", tool_id="desktop.inspect_controls", arguments={"hwnd": 101})
    a_tc2 = ModelMessage(role=ModelRole.ASSISTANT, content="", tool_calls=(tc2,))
    t_res2 = ModelMessage(
        role=ModelRole.TOOL,
        tool_call_id="c2",
        tool_name="desktop.inspect_controls",
        content=json.dumps({"tier": "UIA", "snapshot_id": "snap-old", "hwnd": 101, "count": 40, "controls": [{"ref_id": f"ctrl_{i}", "name": "B" * 60} for i in range(40)]}),
    )
    tc3 = ModelToolCall(call_id="c3", tool_id="desktop.inspect_controls", arguments={"hwnd": 101, "control_type": "Document"})
    a_tc3 = ModelMessage(role=ModelRole.ASSISTANT, content="", tool_calls=(tc3,))
    latest_payload = json.dumps({"tier": "UIA", "snapshot_id": "snap-latest-999", "hwnd": 101, "controls": [{"ref_id": "ctrl_001", "control_type": "Document"}]})
    t_res3 = ModelMessage(
        role=ModelRole.TOOL,
        tool_call_id="c3",
        tool_name="desktop.inspect_controls",
        content=latest_payload,
    )

    msgs = [sys_msg, hist_u1, hist_a1, hist_u2, hist_a2, active_u, a_tc1, t_res1, a_tc2, t_res2, a_tc3, t_res3]
    res = prepare_budgeted_context(
        msgs,
        turn_history_start_index=5,
        tool_schema_tokens=600,
        remaining_task_budget_tokens=1600,
        output_refs_by_call_id={"c1": "ref-1", "c2": "ref-2", "c3": "ref-3"},
    )
    assert res.compacted is True
    assert res.tokens_saved > 0
    assert res.after_composition.total_input_tokens < res.before_composition.total_input_tokens
    # System prefix unchanged at index 0.
    assert res.messages[0] == sys_msg
    # Active user goal preserved.
    assert any(m.role == ModelRole.USER and "Replace text in Notepad" in m.content for m in res.messages)
    # Latest tool output preserved verbatim!
    assert any(m.role == ModelRole.TOOL and m.tool_call_id == "c3" and m.content == latest_payload for m in res.messages)
    # Protocol validity strictly satisfied.
    _assert_valid_tool_pairing(res.messages)


def test_deterministic_tool_prefix_and_cohere_cached_tokens_capture() -> None:
    """Tool declarations sort deterministically for prefix stability, and Cohere cached_tokens is captured only when exposed."""
    spec_a = ToolSchemaSpec.from_tool_definition(build_add_note_definition())
    spec_b = ToolSchemaSpec.from_tool_definition(build_get_current_time_definition())
    decls_1, _ = _build_provider_tool_definitions((spec_a, spec_b))
    decls_2, _ = _build_provider_tool_definitions((spec_b, spec_a))
    assert decls_1 == decls_2
    assert [d["function"]["name"] for d in decls_1] == ["notes__add_note", "utility__get_current_time"]

    # Validator-only facets stripped for provider while required/properties preserved.
    props = decls_1[0]["function"]["parameters"]["properties"]
    assert "target_resource" in props
    assert "maxLength" not in props["title"]
    assert "minLength" not in props["title"]

    cohere_1 = _build_cohere_v2_tools((spec_a, spec_b))
    cohere_2 = _build_cohere_v2_tools((spec_b, spec_a))
    assert [t.function.name for t in cohere_1] == [t.function.name for t in cohere_2]

    # _extract_token_usage_details captures top-level or meta.cached_tokens when present, and None when absent.
    c_hit, _ = _extract_token_usage_details(AIMessage(content="ok"), {"meta": {"cached_tokens": 1200}})
    assert c_hit == 1200
    c_miss, _ = _extract_token_usage_details(AIMessage(content="ok"), {"token_count": {"input_tokens": 500}})
    assert c_miss is None

    # Verify Cohere V2 compatibility wrapper captures response.usage.cached_tokens (which langchain-cohere 0.6 drops).
    class _FakeV2:
        def __init__(self, cached: int | None) -> None:
            self._cached = cached

        def chat(self, **_kwargs: Any) -> Any:
            return SimpleNamespace(usage=SimpleNamespace(cached_tokens=self._cached))

    class ChatCohere:
        __module__ = "langchain_cohere.chat_models"

        def __init__(self, cached: int | None) -> None:
            self.client = SimpleNamespace(v2=_FakeV2(cached))
            self.async_client = None

        def invoke(self, _msgs: Any) -> AIMessage:
            self.client.v2.chat(messages=[])
            return AIMessage(
                content="done",
                response_metadata={"token_count": {"input_tokens": 2000, "output_tokens": 50}, "finish_reason": "COMPLETE"},
            )

    fake_with_cache = ChatCohere(cached=1450)
    _configure_cohere_v2_compatibility(fake_with_cache)  # type: ignore[arg-type]
    adapter_hit = LangChainChatModelAdapter(
        fake_with_cache,  # type: ignore[arg-type]
        provider_name="cohere",
        model_name="command-a-plus-05-2026",
    )
    resp_hit = adapter_hit.generate(
        ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="hi"),))
    )
    assert resp_hit.usage.cached_input_tokens == 1450

    fake_no_cache = ChatCohere(cached=None)
    _configure_cohere_v2_compatibility(fake_no_cache)  # type: ignore[arg-type]
    adapter_miss = LangChainChatModelAdapter(
        fake_no_cache,  # type: ignore[arg-type]
        provider_name="cohere",
        model_name="command-a-plus-05-2026",
    )
    resp_miss = adapter_miss.generate(
        ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="hi"),))
    )
    assert resp_miss.usage.cached_input_tokens is None


@pytest.mark.skipif(sys.platform != "win32", reason="Windows-only real Telegram->Notepad E2E")
def test_telegram_multi_step_notepad_replace_clear_with_chunk_retrieval_and_budget(
    tmp_path: Path,
) -> None:
    """Full Telegram->MOD-04->MOD-08->MOD-14->Notepad E2E: large output preview, runtime.read_tool_output, compaction, replace & clear."""
    import asyncio
    import os
    import socket

    from aiogram.types import Update
    from pydantic import SecretStr

    from orbi.app.container import OrbiRuntimeContainer
    from orbi.config import OrbiSettings
    from orbi.modules.mod01_telegram import IngressOutcome, encode_option_callback
    from orbi.modules.mod03_tasks import InteractionStatus, TaskStatus
    from orbi.modules.mod04_runtime import ModelGenerateResponse, StubModelAdapter
    from orbi.modules.mod14_windows import (
        DESKTOP_INSPECT_CONTROLS_ID,
        DESKTOP_LAUNCH_APP_ID,
        DESKTOP_READ_CONTROL_ID,
        DESKTOP_SET_CONTROL_VALUE_ID,
    )
    from orbi.modules.mod18_delivery import ContentFormat

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = int(s.getsockname()[1])

    comp_secret = "e2e-budget-companion-secret-at-least-32-bytes!!"
    hmac_secret = "e2e-budget-approval-hmac-secret-at-least-32-bytes!!"
    target_file = tmp_path / "orbi_budget_e2e.txt"
    target_file.write_text("Initial seed text", encoding="utf-8")
    pre_pids = {
        w.pid for w in enumerate_visible_top_level_windows() if w.process_name == "notepad.exe"
    }
    launched_pids: set[int] = set()
    log_path = tmp_path / "comp_budget.log"
    env = os.environ.copy()
    env.update(
        {
            "ORBI_WINDOWS_COMPANION_HOST": "127.0.0.1",
            "ORBI_WINDOWS_COMPANION_PORT": str(port),
            "ORBI_WINDOWS_COMPANION_SECRET": comp_secret,
            "ORBI_WINDOWS_ALLOWED_APPS": "notepad.exe",
            "ORBI_WINDOWS_ALLOWED_FOLDERS": str(tmp_path),
        }
    )
    scripts_dir = Path(sys.executable).resolve().parent
    exe = scripts_dir / "orbi-companion.exe"
    cmd = [str(exe)] if exe.exists() else [sys.executable, "-m", "orbi.modules.mod14_windows.server"]
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(cmd, env=env, stdout=log_handle, stderr=subprocess.STDOUT)

    class _Sender:
        channel_name = "telegram"
        supports_interactive_choices = True

        def __init__(self) -> None:
            self.sent: list[str] = []

        def send_message(
            self,
            *,
            chat_id: str,
            text: str,
            reply_to_message_id: int | None = None,
            presentation: Any = None,
            content_format: ContentFormat = ContentFormat.PLAIN_TEXT,
        ) -> str:
            self.sent.append(text)
            return str(len(self.sent))

        def edit_message(self, **_kw: Any) -> None:
            pass

        def answer_callback(self, **_kw: Any) -> None:
            pass

    try:
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1.0).status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.15)

        state_box: dict[str, Any] = {
            "step": 0,
            "hwnd": None,
            "doc_snap": None,
            "doc_ref": None,
            "saw_preview": False,
            "saw_chunk": False,
            "final_read_back": None,
        }

        def _handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
            _assert_valid_tool_pairing(req.messages)
            tool_ids = {t.tool_id for t in req.authorized_tools}
            tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
            step = state_box["step"]
            state_box["step"] = step + 1

            if step == 0:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-launch",
                            tool_id=DESKTOP_LAUNCH_APP_ID,
                            arguments={"app_name": "notepad.exe", "file_path": str(target_file)},
                        ),
                    ),
                )
            if step == 1:
                launch_data = json.loads(tool_msgs[-1].content)
                state_box["hwnd"] = int(launch_data["window"]["hwnd"])
                pid = int(launch_data["window"]["pid"])
                if pid not in pre_pids:
                    launched_pids.add(pid)
                # Inspect full control tree (no filter) -> produces large JSON > 1600 chars -> triggers preview!
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-inspect-all",
                            tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                            arguments={"hwnd": state_box["hwnd"], "max_controls": 80},
                        ),
                    ),
                )
            if step == 2:
                obs = json.loads(tool_msgs[-1].content)
                if obs.get("tool_output_truncated") is True and obs.get("output_ref"):
                    state_box["saw_preview"] = True
                    assert RUNTIME_READ_TOOL_OUTPUT_ACTION in tool_ids
                    return ModelGenerateResponse(
                        content="",
                        tool_calls=(
                            ModelToolCall(
                                call_id="b-read-chunk",
                                tool_id=RUNTIME_READ_TOOL_OUTPUT_ACTION,
                                arguments={"output_ref": obs["output_ref"], "offset": 0, "limit": 1200},
                            ),
                        ),
                    )
                # Fallback if Notepad had a smaller tree: move directly to Document filter.
                state_box["step"] = 4
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-inspect-doc",
                            tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                            arguments={"hwnd": state_box["hwnd"], "control_type": "Document", "max_controls": 20},
                        ),
                    ),
                )
            if step == 3:
                chunk_obs = json.loads(tool_msgs[-1].content)
                assert chunk_obs["status"] == "OK" and chunk_obs["found"] is True
                assert chunk_obs["returned_chars"] > 0
                state_box["saw_chunk"] = True
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-inspect-doc",
                            tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                            arguments={"hwnd": state_box["hwnd"], "control_type": "Document", "max_controls": 20},
                        ),
                    ),
                )
            if step == 4:
                doc_obs = json.loads(tool_msgs[-1].content)
                state_box["doc_snap"] = doc_obs["snapshot_id"]
                state_box["doc_ref"] = doc_obs["controls"][0]["ref_id"]
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-replace",
                            tool_id=DESKTOP_SET_CONTROL_VALUE_ID,
                            arguments={
                                "hwnd": state_box["hwnd"],
                                "snapshot_id": state_box["doc_snap"],
                                "ref_id": state_box["doc_ref"],
                                "value": "Replaced via Telegram",
                            },
                        ),
                    ),
                )
            if step == 5:
                rep_obs = json.loads(tool_msgs[-1].content)
                assert rep_obs["updated"] is True and rep_obs["verified"] is True
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-clear",
                            tool_id=DESKTOP_SET_CONTROL_VALUE_ID,
                            arguments={
                                "hwnd": state_box["hwnd"],
                                "snapshot_id": state_box["doc_snap"],
                                "ref_id": state_box["doc_ref"],
                                "value": "",
                            },
                        ),
                    ),
                )
            if step == 6:
                clr_obs = json.loads(tool_msgs[-1].content)
                assert clr_obs["updated"] is True and clr_obs["verified"] is True and clr_obs["read_back_length"] == 0
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="b-verify-read",
                            tool_id=DESKTOP_READ_CONTROL_ID,
                            arguments={
                                "hwnd": state_box["hwnd"],
                                "snapshot_id": state_box["doc_snap"],
                                "ref_id": state_box["doc_ref"],
                            },
                        ),
                    ),
                )
            read_obs = json.loads(tool_msgs[-1].content)
            state_box["final_read_back"] = read_obs["value"]
            return ModelGenerateResponse(content="Replaced and cleared Notepad cleanly (verified).")

        suffix = uuid4().hex[:8]
        owner_tg = 960000000 + int(uuid4().int % 1000000)
        settings = OrbiSettings(
            instance_id=f"orbi-bgt-{suffix}",
            default_agent_id=f"orbi_bgt_{suffix}",
            owner_tenant_slug=f"bgt-tenant-{suffix}",
            owner_user_handle=f"bgt_owner_{suffix}",
            telegram_enabled=False,
            telegram_owner_user_id=owner_tg,
            enable_background_workers=False,
            allow_sensitive_tool_approvals=True,
            approval_hmac_secret=SecretStr(hmac_secret),
            local_memory_profile=False,
            conversation_memory_enabled=False,
            memory_tools_enabled=False,
            memory_curation_enabled=False,
            memory_extraction_enabled=False,
            browser_tools_enabled=False,
            windows_companion_enabled=True,
            windows_companion_url=f"http://127.0.0.1:{port}",
            windows_companion_secret=SecretStr(comp_secret),
            default_max_steps_per_task=12,
            default_max_tokens_per_task=28000,
        )
        sender = _Sender()
        container = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter([_handler] * 14),
            channel_sender=sender,
        )

        async def _run() -> None:
            await container.start()
            task_id = None
            try:
                assert container.telegram_ingress is not None
                assert container.task_manager is not None
                assert container.pools is not None

                upd = Update.model_validate(
                    {
                        "update_id": int(uuid4().int % 1_000_000_000),
                        "message": {
                            "message_id": 1,
                            "date": int(time.time()),
                            "chat": {"id": owner_tg, "type": "private"},
                            "from": {"id": owner_tg, "is_bot": False, "first_name": "Owner"},
                            "text": "Open notepad, replace the text, then clear it.",
                        },
                    }
                )
                ing = container.telegram_ingress.handle_update(upd)
                assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
                task_id = ing.task_id

                approvals_handled = 0
                for tick in range(10):
                    container.process_once(max_deliveries=20)
                    t = container.task_manager.get_task(task_id)
                    assert t is not None
                    if t.status in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED):
                        break
                    if t.status == TaskStatus.WAITING_FOR_USER:
                        with container.pools.app_connection() as conn:
                            rows = conn.execute(
                                "SELECT interaction_id FROM orbi_app.interaction_requests WHERE task_id = %s AND status = %s",
                                (task_id, InteractionStatus.PENDING.value),
                            ).fetchall()
                        for r in rows:
                            inter = container.task_manager.get_interaction(r["interaction_id"])
                            assert inter is not None
                            cb = Update.model_validate(
                                {
                                    "update_id": int(uuid4().int % 1_000_000_000),
                                    "callback_query": {
                                        "id": f"cb-bgt-{tick}",
                                        "from": {"id": owner_tg, "is_bot": False, "first_name": "Owner"},
                                        "chat_instance": f"ci-{owner_tg}",
                                        "data": encode_option_callback(
                                            interaction_id=inter.interaction_id,
                                            interaction_version=inter.interaction_version,
                                            option_id="approve",
                                        ),
                                        "message": {
                                            "message_id": 50,
                                            "date": int(time.time()),
                                            "chat": {"id": owner_tg, "type": "private"},
                                            "text": "Approve",
                                        },
                                    },
                                }
                            )
                            cb_res = container.telegram_ingress.handle_update(cb)
                            assert cb_res.outcome == IngressOutcome.ACCEPTED
                            approvals_handled += 1

                t_final = container.task_manager.get_task(task_id)
                assert t_final is not None and t_final.status == TaskStatus.COMPLETED
                assert approvals_handled == 3  # launch_app + replace + clear
                assert state_box["saw_preview"] is True
                assert state_box["saw_chunk"] is True
                assert state_box["final_read_back"] == ""
                assert any("verified" in msg.lower() for msg in sender.sent)
            finally:
                if task_id is not None and container.pools is not None:
                    with container.pools.app_connection() as conn:
                        conn.execute(
                            "UPDATE orbi_app.tasks SET status = 'CANCELLED', claimed_by_worker_id = NULL WHERE task_id = %s AND status NOT IN ('COMPLETED','FAILED','CANCELLED','EXPIRED')",
                            (task_id,),
                        )
                await container.stop()

        asyncio.run(_run())
    finally:
        for pid in launched_pids:
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=8.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        log_handle.close()

