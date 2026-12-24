"""DC-1 — Windows Companion Core Desktop Management unit, PG/OpenFGA, and real Windows E2E tests.

Verifies:
1. Process management (process.list, process.inspect, process.find_by_name, process.get_metrics,
   process.wait, process.terminate): real Windows APIs, protected/Companion process refusal,
   PID-reuse creation-time fencing, inaccessible vs non-existent distinction, graceful-first
   and explicit forced termination.
2. Window management (desktop.minimize_window, desktop.maximize_window, desktop.restore_window,
   desktop.move_window, desktop.resize_window): ownership/authorization checks, stale/hidden/minimized/
   out-of-bounds rejection, and post-action geometry/state verification on real Notepad.
3. Screenshot capture (screen.get_monitors, screen.capture, screen.capture_window, screen.capture_region)
   and owner-scoped artifact store: PNG validation, SHA-256 verification, zero image bytes in LLM/audit
   context, cross-tenant/user isolation, TTL expiry & disk cleanup, and minimized-window refusal.
4. Full MOD-07 -> MOD-08 -> OpenFGA -> ADR-004 approval -> MOD-14 Companion governance,
   including ADR-004 approval enforcement on process.terminate and UNKNOWN_OUTCOME fencing.
"""

from __future__ import annotations

import asyncio
import ctypes
import hashlib
import io
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from PIL import Image
from pydantic import SecretStr

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod03_tasks import ApprovalDecision, TaskStatus
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    TokenUsage,
)
from orbi.modules.mod08_gateway import (
    ApprovalRequiredError,
    ToolCallIntent,
    UncertainExecutionEscalationError,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    ALL_PROCESS_TOOL_IDS,
    ALL_SCREEN_TOOL_IDS,
    DESKTOP_MAXIMIZE_WINDOW_ID,
    DESKTOP_MINIMIZE_WINDOW_ID,
    DESKTOP_MOVE_WINDOW_ID,
    DESKTOP_RESIZE_WINDOW_ID,
    DESKTOP_RESTORE_WINDOW_ID,
    PROCESS_FIND_BY_NAME_ID,
    PROCESS_GET_METRICS_ID,
    PROCESS_INSPECT_ID,
    PROCESS_LIST_ID,
    PROCESS_TERMINATE_ID,
    PROCESS_WAIT_ID,
    SCREEN_CAPTURE_ID,
    SCREEN_CAPTURE_REGION_ID,
    SCREEN_CAPTURE_WINDOW_ID,
    SCREEN_GET_MONITORS_ID,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    CompanionUncertainOutcomeError,
    CompanionUnavailableError,
    KillSwitchState,
    NativeWindowsController,
    WindowsCompanionClient,
    WindowsProcessManager,
    WindowsScreenCaptureEngine,
    default_process_resource_for_user,
    default_screen_resource_for_user,
)
from tests.m5.test_telegram_and_app import _FakeTelegramSender, _build_isolated_settings
from tests.m7.test_stage_a_conversation_context import (
    _ScriptedModelAdapter,
    _cleanup_conversations_and_tasks,
    _fresh_int,
    _tg_msg,
)
from tests.v01.test_v01_i4_windows_companion import (
    _COMPANION_SECRET,
    _STRONG_HMAC,
    _WIN32_TEST_APP_SOURCE,
    _StandaloneCompanionProcess,
    _find_free_loopback_port,
    _real_python_exe,
)

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows-only DC-1 tests")


def _dc1_settings(
    tg_uid: int,
    *,
    companion_url: str,
    companion_secret: str = _COMPANION_SECRET,
    allow_approvals: bool = True,
) -> OrbiSettings:
    base = _build_isolated_settings(
        OrbiSettings(_env_file=None),
        suffix=f"dc1-{tg_uid}-{uuid4().hex[:6]}",
        tg_owner_id=tg_uid,
    )
    return base.model_copy(
        update={
            "conversation_memory_enabled": False,
            "conversation_summary_enabled": False,
            "memory_tools_enabled": False,
            "memory_curation_enabled": False,
            "memory_extraction_enabled": False,
            "allow_sensitive_tool_approvals": allow_approvals,
            "approval_hmac_secret": SecretStr(_STRONG_HMAC),
            "windows_companion_enabled": True,
            "windows_companion_url": companion_url,
            "windows_companion_secret": SecretStr(companion_secret),
        }
    )


# ---------------------------------------------------------------------------
# 1. Process Management Unit Validation, Protection, and PID-Reuse Fencing
# ---------------------------------------------------------------------------


def test_dc1_process_unit_validation_protection_pid_reuse_and_errors() -> None:
    """Verify protected process refusal, PID-reuse creation-time fencing, and error taxonomy."""
    t_a, u_a, u_b = uuid4(), uuid4(), uuid4()
    ks = KillSwitchState()
    policy = CompanionPolicy(allowed_apps="notepad.exe")
    native = NativeWindowsController(policy=policy, kill_switch=ks)
    pm = WindowsProcessManager(policy=policy, kill_switch=ks, native=native)

    # 1. Non-existent PID returns PROCESS_NOT_FOUND (404).
    with pytest.raises(CompanionOperationError) as exc_nf:
        pm.inspect_process(tenant_id=t_a, user_id=u_a, pid=999_999_999)
    assert exc_nf.value.error_code == "PROCESS_NOT_FOUND"
    assert exc_nf.value.status_code == 404

    # 2. Companion's own PID is protected and cannot be terminated.
    self_info = pm.inspect_process(tenant_id=t_a, user_id=u_a, pid=os.getpid())["process"]
    assert self_info["protected"] is True
    with pytest.raises(CompanionSecurityError) as exc_self:
        pm.terminate_process(
            tenant_id=t_a,
            user_id=u_a,
            pid=os.getpid(),
            expected_process_name=self_info["process_name"],
        )
    assert exc_self.value.error_code == "PROCESS_PROTECTED_DENIED"

    # 3. Critical Windows process (explorer.exe) is protected and cannot be terminated.
    expl = pm.find_by_name(tenant_id=t_a, user_id=u_a, name="explorer.exe", match_mode="exact")
    if expl["count"] >= 1:
        expl_pid = int(expl["processes"][0]["pid"])
        assert expl["processes"][0]["protected"] is True
        with pytest.raises(CompanionSecurityError) as exc_expl:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=expl_pid,
                expected_process_name="explorer.exe",
            )
        assert exc_expl.value.error_code == "PROCESS_PROTECTED_DENIED"

    # 4. Spawn a disposable process to verify identity mismatch, force guards, PID-reuse fencing, and session isolation.
    proc = subprocess.Popen([str(_real_python_exe()), "-c", "import time; time.sleep(30)"])
    try:
        insp = pm.inspect_process(tenant_id=t_a, user_id=u_a, pid=proc.pid)["process"]
        assert insp["accessible"] is True
        assert insp["create_time_filetime"] is not None
        assert isinstance(insp["create_time_filetime"], str)
        pname = insp["process_name"]
        ct = str(insp["create_time_filetime"])

        # Unowned + unallowlisted process rejected with PROCESS_NOT_AUTHORIZED!
        with pytest.raises(CompanionSecurityError) as exc_unauth:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=proc.pid,
                expected_process_name=pname,
                expected_create_time_filetime=ct,
            )
        assert exc_unauth.value.error_code == "PROCESS_NOT_AUTHORIZED"

        # Register as owned by user A -> user B is denied (PROCESS_SESSION_FORBIDDEN).
        native.register_owned_window(hwnd=0, pid=proc.pid, tenant_id=t_a, user_id=u_a)
        with pytest.raises(CompanionSecurityError) as exc_cross:
            pm.inspect_process(tenant_id=t_a, user_id=u_b, pid=proc.pid)
        assert exc_cross.value.error_code == "PROCESS_SESSION_FORBIDDEN"

        # Wrong process name rejected (never terminate by loose resemblance).
        with pytest.raises(CompanionSecurityError) as exc_mismatch:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=proc.pid,
                expected_process_name="notepad.exe",
            )
        assert exc_mismatch.value.error_code == "PROCESS_IDENTITY_MISMATCH"

        # Force=True without confirm_force rejected; force=True without create_time_filetime rejected.
        with pytest.raises(CompanionSecurityError) as exc_fc:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=proc.pid,
                expected_process_name=pname,
                expected_create_time_filetime=ct,
                force=True,
                confirm_force=False,
            )
        assert exc_fc.value.error_code == "PROCESS_FORCE_CONFIRMATION_REQUIRED"

        with pytest.raises(CompanionSecurityError) as exc_ct:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=proc.pid,
                expected_process_name=pname,
                force=True,
                confirm_force=True,
            )
        assert exc_ct.value.error_code == "PROCESS_CREATE_TIME_REQUIRED_FOR_FORCE"

        # Simulated PID reuse (wrong create_time_filetime) rejected with PROCESS_PID_REUSED!
        with pytest.raises(CompanionSecurityError) as exc_reuse:
            pm.terminate_process(
                tenant_id=t_a,
                user_id=u_a,
                pid=proc.pid,
                expected_process_name=pname,
                expected_create_time_filetime=str(int(ct) + 12345),
                force=True,
                confirm_force=True,
            )
        assert exc_reuse.value.error_code == "PROCESS_PID_REUSED"

        # Headless process has no WM_CLOSE window -> graceful returns requires_force=True;
        # explicit force=True + confirm_force=True + exact create_time_filetime succeeds cleanly!
        grace = pm.terminate_process(
            tenant_id=t_a,
            user_id=u_a,
            pid=proc.pid,
            expected_process_name=pname,
            expected_create_time_filetime=ct,
            force=False,
        )
        assert grace["terminated"] is False
        assert grace["requires_force"] is True

        forced = pm.terminate_process(
            tenant_id=t_a,
            user_id=u_a,
            pid=proc.pid,
            expected_process_name=pname,
            expected_create_time_filetime=ct,
            force=True,
            confirm_force=True,
        )
        assert forced["terminated"] is True
        assert forced["force_used"] is True
        assert forced["method"] == "forced_terminate_process"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)


# ---------------------------------------------------------------------------
# 2. Window Management & Screenshot Capture Validation, Isolation & Expiry
# ---------------------------------------------------------------------------


def test_dc1_window_and_screen_validation_artifact_isolation_and_expiry(tmp_path: Path) -> None:
    """Verify window bounds checks, screen region validation, artifact owner isolation, and TTL expiry."""
    t_a, t_b, u_a, u_b = uuid4(), uuid4(), uuid4(), uuid4()
    ks = KillSwitchState()
    policy = CompanionPolicy()
    native = NativeWindowsController(policy=policy, kill_switch=ks)
    fake_now = [1000.0]
    screen = WindowsScreenCaptureEngine(
        native=native,
        kill_switch=ks,
        artifact_dir=tmp_path / "artifacts",
        artifact_ttl_seconds=10.0,
        clock=lambda: fake_now[0],
    )
    try:
        # Stale HWND rejected for window ops and window capture.
        for fn in (
            lambda: native.minimize_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999),
            lambda: native.maximize_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999),
            lambda: native.restore_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999),
            lambda: native.move_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999, x=50, y=50),
            lambda: native.resize_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999, width=400, height=300),
            lambda: screen.capture_window(tenant_id=t_a, user_id=u_a, hwnd=999_999_999),
        ):
            with pytest.raises(CompanionOperationError) as exc:
                fn()
            assert exc.value.error_code == "DESKTOP_WINDOW_NOT_FOUND"

        # Monitor enumeration works and invalid/disconnected monitor index is rejected cleanly.
        mons = screen.get_monitors()
        assert mons["monitor_count"] >= 1
        assert mons["virtual_screen"]["width"] > 0
        with pytest.raises(CompanionOperationError) as exc_mon:
            screen.capture_desktop(tenant_id=t_a, user_id=u_a, monitor_index=99)
        assert exc_mon.value.error_code == "SCREEN_MONITOR_NOT_FOUND"

        # Invalid/out-of-bounds/oversized regions are rejected cleanly.
        for bad_reg in (
            {"left": 0, "top": 0, "width": 5, "height": 50},
            {"left": -99999, "top": 0, "width": 200, "height": 200},
            {"left": 0, "top": 0, "width": 5000, "height": 5000},
        ):
            with pytest.raises(CompanionOperationError) as exc_reg:
                screen.capture_region(tenant_id=t_a, user_id=u_a, **bad_reg)
            assert exc_reg.value.error_code == "SCREEN_INVALID_REGION"

        # Capture a valid bounded region -> verify zero base64/raw bytes in metadata, valid PNG retrieval,
        # strict cross-user & cross-tenant rejection, and TTL expiry cleanup!
        virt = mons["virtual_screen"]
        cap = screen.capture_region(
            tenant_id=t_a,
            user_id=u_a,
            left=virt["left"],
            top=virt["top"],
            width=min(240, virt["width"]),
            height=min(160, virt["height"]),
        )
        art = cap["artifact"]
        assert "base64" not in str(cap).lower()
        assert art["content_type"] == "image/png"
        assert art["width"] == min(240, virt["width"])
        assert art["height"] == min(160, virt["height"])

        png_bytes, meta = screen.retrieve_artifact(
            tenant_id=t_a, user_id=u_a, artifact_id=art["artifact_id"]
        )
        assert png_bytes[:8] == b"\x89PNG\r\n\x1a\n"
        assert hashlib.sha256(png_bytes).hexdigest() == art["sha256"]
        assert meta["artifact_id"] == art["artifact_id"]
        img = Image.open(io.BytesIO(png_bytes))
        assert img.size == (art["width"], art["height"])

        # Cross-user and cross-tenant artifact retrieval strictly denied (403).
        for bad_t, bad_u in ((t_a, u_b), (t_b, u_a)):
            with pytest.raises(CompanionSecurityError) as exc_art:
                screen.retrieve_artifact(tenant_id=bad_t, user_id=bad_u, artifact_id=art["artifact_id"])
            assert exc_art.value.error_code == "SCREEN_ARTIFACT_FORBIDDEN"
            assert exc_art.value.status_code == 403

        # Advance clock past TTL -> artifact expires and backing PNG is deleted from disk!
        fake_now[0] = 1015.0
        with pytest.raises(CompanionOperationError) as exc_exp:
            screen.retrieve_artifact(tenant_id=t_a, user_id=u_a, artifact_id=art["artifact_id"])
        assert exc_exp.value.error_code == "SCREEN_ARTIFACT_NOT_FOUND"
        assert list((tmp_path / "artifacts").glob("*.png")) == []

        # Kill-switch blocks screen capture and retrieval immediately.
        ks.engage(reason="DC-1 kill-switch test", activated_by="test")
        with pytest.raises(CompanionSecurityError) as exc_ks:
            screen.capture_desktop(tenant_id=t_a, user_id=u_a)
        assert exc_ks.value.error_code == "COMPANION_KILL_SWITCH_ACTIVE"
    finally:
        screen.close()


# ---------------------------------------------------------------------------
# 3. Real Windows E2E via Standalone orbi-companion: Processes, Windows, Screenshots
# ---------------------------------------------------------------------------


def test_dc1_real_windows_e2e_processes_windows_screenshots_and_disconnect(tmp_path: Path) -> None:
    """Real standalone orbi-companion E2E for process.*, desktop window mgmt, and screen.*."""
    t_a, u_a, u_b = uuid4(), uuid4(), uuid4()
    port = _find_free_loopback_port()
    python_exe = _real_python_exe()
    allowed_dir = tmp_path / "work"
    allowed_dir.mkdir()
    app_script = allowed_dir / "dc1_win32.py"
    app_script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "dc1_state.json"

    allowed_apps_cfg = (
        f"notepad.exe=C:\\Windows\\System32\\notepad.exe,"
        f"calc.exe=C:\\Windows\\System32\\calc.exe,"
        f"{python_exe.name}={python_exe}"
    )
    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=allowed_apps_cfg,
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "dc1_companion.log",
        allow_test_harness_scripts=True,
    )
    opened_hwnds: list[int] = []
    companion.start()
    client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
    try:
        # === A. REAL PROCESS ENUMERATION, DISCOVERY, METRICS, WAIT & GRACEFUL TERMINATION ===
        plist = client.process_list(tenant_id=t_a, user_id=u_a, offset=0, limit=30)
        assert plist["enumeration_complete"] is True
        assert plist["count"] > 0
        assert plist["total_matched"] >= plist["count"]

        # Verify real running host apps (Edge, Docker Desktop, Antigravity) when present on host!
        host_found: list[str] = []
        for app_query in ("Edge", "Docker Desktop", "Antigravity"):
            found_res = client.process_find_by_name(tenant_id=t_a, user_id=u_a, name=app_query)
            if found_res["count"] >= 1:
                host_found.append(app_query)
        assert len(host_found) >= 1, "Expected at least one host desktop process (Edge/Docker/Antigravity) to be found"

        # Launch a disposable real Win32 GUI app via companion -> inspect, metrics, wait, graceful terminate!
        launched_gui = client.launch_app(
            tenant_id=t_a,
            user_id=u_a,
            app_name=python_exe.name,
            file_path=str(app_script),
            extra_args=[str(state_file)],
            wait_timeout_seconds=10.0,
        )
        gui_pid = int(launched_gui["window"]["pid"])
        gui_hwnd = int(launched_gui["window"]["hwnd"])
        opened_hwnds.append(gui_hwnd)

        waited_appear = client.process_wait(
            tenant_id=t_a, user_id=u_a, condition="appear", pid=gui_pid, timeout_seconds=3.0
        )
        assert waited_appear["satisfied"] is True
        assert waited_appear["process"]["pid"] == gui_pid

        insp = client.process_inspect(tenant_id=t_a, user_id=u_a, pid=gui_pid)["process"]
        assert insp["accessible"] is True
        assert insp["window_count"] >= 1
        assert insp["create_time_filetime"] is not None

        m_inst = client.process_get_metrics(
            tenant_id=t_a, user_id=u_a, pid=gui_pid, sample_interval_ms=0
        )
        assert m_inst["accessible"] is True
        assert m_inst["cpu_measurement_mode"] == "cumulative_instantaneous"
        assert m_inst["metrics"]["memory_working_set_bytes"] > 0

        m_samp = client.process_get_metrics(
            tenant_id=t_a, user_id=u_a, pid=gui_pid, sample_interval_ms=150
        )
        assert m_samp["accessible"] is True
        assert m_samp["cpu_measurement_mode"] == "interval_sampled"
        assert m_samp["metrics"]["cpu_percent"] is not None

        # Graceful termination via WM_CLOSE succeeds cleanly!
        term = client.process_terminate(
            tenant_id=t_a,
            user_id=u_a,
            pid=gui_pid,
            expected_process_name=insp["process_name"],
            expected_create_time_filetime=str(insp["create_time_filetime"]),
            force=False,
        )
        assert term["terminated"] is True
        assert term["method"] == "graceful_wm_close"
        assert term["force_used"] is False
        if gui_hwnd in opened_hwnds:
            opened_hwnds.remove(gui_hwnd)

        waited_exit = client.process_wait(
            tenant_id=t_a,
            user_id=u_a,
            condition="exit",
            pid=gui_pid,
            expected_create_time_filetime=str(insp["create_time_filetime"]),
            timeout_seconds=5.0,
        )
        assert waited_exit["satisfied"] is True

        # Protected process (explorer.exe) rejected over live RPC.
        expl_list = client.process_find_by_name(
            tenant_id=t_a, user_id=u_a, name="explorer.exe", match_mode="exact"
        )
        if expl_list["count"] >= 1:
            with pytest.raises(CompanionSecurityError) as exc_prot:
                client.process_terminate(
                    tenant_id=t_a,
                    user_id=u_a,
                    pid=int(expl_list["processes"][0]["pid"]),
                    expected_process_name="explorer.exe",
                )
            assert exc_prot.value.error_code == "PROCESS_PROTECTED_DENIED"

        # === B. REAL WINDOWS NOTEPAD WINDOW MANAGEMENT + WINDOW SCREENSHOT ===
        np_launch = client.launch_app(
            tenant_id=t_a, user_id=u_a, app_name="Notepad", wait_timeout_seconds=12.0
        )
        np_hwnd = int(np_launch["window"]["hwnd"])
        opened_hwnds.append(np_hwnd)

        # Minimize & verify (and confirm capturing minimized window is explicitly rejected!).
        min_res = client.minimize_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        assert min_res["minimized"] is True and min_res["verified"] is True
        assert min_res["window"]["is_minimized"] is True

        with pytest.raises(CompanionOperationError) as exc_min_cap:
            client.screen_capture_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        assert exc_min_cap.value.error_code == "SCREEN_WINDOW_MINIMIZED"

        # Restore & verify.
        rest_res = client.restore_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        assert rest_res["restored"] is True and rest_res["verified"] is True
        assert rest_res["window"]["is_minimized"] is False

        # Maximize & verify.
        max_res = client.maximize_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        assert max_res["maximized"] is True and max_res["verified"] is True
        assert max_res["window"]["is_maximized"] is True

        # Restore, move, and resize -> verify resulting geometry!
        client.restore_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        mv_res = client.move_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd, x=140, y=110)
        assert mv_res["moved"] is True and mv_res["verified"] is True
        assert abs(int(mv_res["window"]["rect"]["left"]) - 140) <= 24
        assert abs(int(mv_res["window"]["rect"]["top"]) - 110) <= 24

        rs_res = client.resize_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd, width=680, height=500)
        assert rs_res["resized"] is True and rs_res["verified"] is True
        assert abs(int(rs_res["window"]["rect"]["width"]) - 680) <= 24
        assert abs(int(rs_res["window"]["rect"]["height"]) - 500) <= 24

        # Cross-user window manipulation strictly rejected.
        with pytest.raises(CompanionSecurityError) as exc_win_forbid:
            client.minimize_window(tenant_id=t_a, user_id=u_b, hwnd=np_hwnd)
        assert exc_win_forbid.value.error_code == "DESKTOP_SESSION_FORBIDDEN"

        # Capture Notepad window specifically + retrieve authenticated PNG artifact!
        client.activate_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        win_cap = client.screen_capture_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        assert win_cap["capture_kind"] == "window"
        assert win_cap["window"]["hwnd"] == np_hwnd
        w_art = win_cap["artifact"]
        w_png, w_hdrs = client.fetch_screen_artifact(
            tenant_id=t_a, user_id=u_a, artifact_id=w_art["artifact_id"]
        )
        assert w_png[:8] == b"\x89PNG\r\n\x1a\n"
        assert hashlib.sha256(w_png).hexdigest() == w_art["sha256"]
        assert w_hdrs["sha256"] == w_art["sha256"]

        # Cross-user artifact retrieval rejected via HTTP 403.
        with pytest.raises(CompanionSecurityError) as exc_art_u2:
            client.fetch_screen_artifact(tenant_id=t_a, user_id=u_b, artifact_id=w_art["artifact_id"])
        assert exc_art_u2.value.error_code == "SCREEN_ARTIFACT_FORBIDDEN"

        # Close Notepad cleanly.
        client.close_window(tenant_id=t_a, user_id=u_a, hwnd=np_hwnd)
        opened_hwnds.remove(np_hwnd)

        # === C. REAL DESKTOP & REGION SCREENSHOTS + MONITOR ENUMERATION ===
        mons = client.screen_get_monitors(tenant_id=t_a, user_id=u_a)
        assert mons["monitor_count"] >= 1
        virt = mons["virtual_screen"]

        desk_cap = client.screen_capture(tenant_id=t_a, user_id=u_a, monitor_index=1)
        assert desk_cap["capture_kind"] == "desktop"
        d_art = desk_cap["artifact"]
        d_png, _ = client.fetch_screen_artifact(
            tenant_id=t_a, user_id=u_a, artifact_id=d_art["artifact_id"]
        )
        assert d_png[:8] == b"\x89PNG\r\n\x1a\n"
        assert Image.open(io.BytesIO(d_png)).size == (d_art["width"], d_art["height"])

        reg_cap = client.screen_capture_region(
            tenant_id=t_a,
            user_id=u_a,
            left=virt["left"],
            top=virt["top"],
            width=min(320, virt["width"]),
            height=min(240, virt["height"]),
        )
        r_art = reg_cap["artifact"]
        r_png, _ = client.fetch_screen_artifact(
            tenant_id=t_a, user_id=u_a, artifact_id=r_art["artifact_id"]
        )
        assert Image.open(io.BytesIO(r_png)).size == (r_art["width"], r_art["height"])

        # === D. COMPANION DISCONNECTION ===
        companion.stop()
        with pytest.raises(CompanionUnavailableError):
            client.process_list(tenant_id=t_a, user_id=u_a)
        with pytest.raises(CompanionUnavailableError):
            client.screen_capture(tenant_id=t_a, user_id=u_a)
    finally:
        for h in list(opened_hwnds):
            try:
                ctypes.windll.user32.PostMessageW(h, 0x0010, 0, 0)
            except Exception:
                pass
        companion.stop()


# ---------------------------------------------------------------------------
# 4. PostgreSQL + OpenFGA Governance, ADR-004 Approvals & Uncertain Outcome
# ---------------------------------------------------------------------------


def test_dc1_postgres_openfga_governance_approvals_and_uncertain_outcome(tmp_path: Path) -> None:
    """Verify MOD-07/08/09 governance, ADR-004 approval on process.terminate, and UNKNOWN_OUTCOME fencing."""
    port = _find_free_loopback_port()
    python_exe = _real_python_exe()
    allowed_dir = tmp_path / "gov"
    allowed_dir.mkdir()
    app_script = allowed_dir / "gov_win32.py"
    app_script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "gov_state.json"

    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=f"notepad.exe=C:\\Windows\\System32\\notepad.exe,{python_exe.name}={python_exe}",
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "dc1_gov.log",
        allow_test_harness_scripts=True,
    )
    companion.start()
    tg_uid = _fresh_int()
    settings = _dc1_settings(tg_uid, companion_url=companion.base_url, allow_approvals=True)
    observed_reqs: list[ModelGenerateRequest] = []
    client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
    target_info: dict[str, Any] = {}

    def _model_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        observed_reqs.append(req)
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
        goal = next((m.content for m in reversed(req.messages) if m.role == ModelRole.USER), "")
        if "screenshot" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-scr-{uuid4().hex[:6]}",
                            tool_id=SCREEN_CAPTURE_ID,
                            arguments={"monitor_index": 1},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Captured screenshot artifact: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        if "terminate process" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-term-{uuid4().hex[:6]}",
                            tool_id=PROCESS_TERMINATE_ID,
                            arguments={
                                "pid": int(target_info["pid"]),
                                "expected_process_name": str(target_info["process_name"]),
                                "expected_create_time_filetime": str(target_info["create_time_filetime"]),
                                "force": False,
                            },
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Terminated cleanly: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        return ModelGenerateResponse(
            content="OK",
            usage=TokenUsage(prompt_tokens=50, completion_tokens=10, total_tokens=60),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(_model_handler),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container.start())
    assert container.pools is not None and container.owner_bootstrap is not None
    assert container.discovery_service is not None and container.gateway is not None
    assert container.task_manager is not None and container.telegram_ingress is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        # 1. OpenFGA Stage-1 discovery authorizes all DC-1 desktop, process, and screen tools.
        disc = container.discovery_service.discover_tools_for_agent(
            tenant_id=tid,
            user_id=uid,
            agent_id=container.owner_bootstrap.agent_id,
            instance_id=settings.instance_id,
        )
        auth_ids = {t.tool_id for t in disc.authorized_tools}
        assert set(ALL_DESKTOP_TOOL_IDS).issubset(auth_ids)
        assert set(ALL_PROCESS_TOOL_IDS).issubset(auth_ids)
        assert set(ALL_SCREEN_TOOL_IDS).issubset(auth_ids)

        # 2. Governed screen.capture executes as READ_ONLY (no approval prompt) & stores zero image bytes in LLM/audit!
        r_scr = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Take a screenshot of my desktop")
        )
        assert r_scr.outcome == IngressOutcome.ACCEPTED
        out_scr = container.agent_runtime.poll_and_run_once(worker_id="w-dc1-scr")
        assert out_scr is not None and out_scr.status == TaskStatus.COMPLETED
        assert "scr-" in (out_scr.final_answer or "")
        assert "base64" not in (out_scr.final_answer or "").lower()

        # 3. Governed process.terminate pauses for ADR-004 human approval before touching target process!
        launched = client.launch_app(
            tenant_id=tid,
            user_id=uid,
            app_name=python_exe.name,
            file_path=str(app_script),
            extra_args=[str(state_file)],
            wait_timeout_seconds=10.0,
        )
        target_pid = int(launched["window"]["pid"])
        insp = client.process_inspect(tenant_id=tid, user_id=uid, pid=target_pid)["process"]
        target_info.update(
            {
                "pid": target_pid,
                "process_name": insp["process_name"],
                "create_time_filetime": str(insp["create_time_filetime"]),
            }
        )

        r_term = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, f"Terminate process {target_pid}")
        )
        assert r_term.outcome == IngressOutcome.ACCEPTED and r_term.task_id is not None
        out_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc1-term-1")
        assert out_wait is not None and out_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_wait.interaction_id is not None

        # Process MUST still be alive while awaiting ADR-004 approval!
        still_alive = client.process_inspect(tenant_id=tid, user_id=uid, pid=target_pid)["process"]
        assert still_alive["status"] == "running"

        # Approve via MOD-03 -> resume -> process gracefully terminates!
        container.task_manager.submit_interaction_response(
            interaction_id=out_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc1-term-2")
        assert out_done is not None and out_done.status == TaskStatus.COMPLETED
        assert '"terminated":true' in (out_done.final_answer or "").replace(" ", "")

        # 4. Uncertain outcome on non-idempotent process.terminate escalates cleanly (zero blind retry!).
        drop_calls = 0

        def _midflight_drop(_ctx: Any, _args: Any) -> dict[str, Any]:
            nonlocal drop_calls
            drop_calls += 1
            raise CompanionUncertainOutcomeError(
                "Simulated mid-flight disconnect during process.terminate",
                error_code="COMPANION_MIDFLIGHT_DISCONNECT",
            )

        container.gateway.register_adapter(PROCESS_TERMINATE_ID, _midflight_drop)
        r_unc = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, f"Terminate process {target_pid} again")
        )
        assert r_unc.outcome == IngressOutcome.ACCEPTED and r_unc.task_id is not None
        out_unc_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc1-unc-1")
        assert out_unc_wait is not None and out_unc_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_unc_wait.interaction_id is not None

        container.task_manager.submit_interaction_response(
            interaction_id=out_unc_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_unc_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc1-unc-2")
        assert out_unc_done is not None
        assert out_unc_done.status != TaskStatus.COMPLETED
        assert drop_calls == 1
        with container.pools.app_connection() as conn:
            receipt_row = conn.execute(
                """
                SELECT status, tool_id
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND tool_id = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (r_unc.task_id, PROCESS_TERMINATE_ID),
            ).fetchone()
        assert receipt_row is not None and receipt_row["status"] == "UNKNOWN_OUTCOME"
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())
        companion.stop()
