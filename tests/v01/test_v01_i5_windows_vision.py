"""v0.1-I5 real Windows Tier-3 Vision fallback + real PostgreSQL/OpenFGA integration tests."""

from __future__ import annotations

import ctypes
import json
import os
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    DESKTOP_ACTIVATE_WINDOW_ID,
    DESKTOP_CLICK_VISUAL_TARGET_ID,
    DESKTOP_INSPECT_CONTROLS_ID,
    DESKTOP_INSPECT_VISUAL_TARGET_ID,
    DESKTOP_LIST_WINDOWS_ID,
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionPolicy,
    CompanionSecurityError,
    DisabledVisionBackend,
    GeminiVisionBackend,
    KillSwitchState,
    LocalColorRegionVisionBackend,
    NativeWindowsController,
    OllamaVisionBackend,
    OpenAICompatibleVisionBackend,
    VisionPerceptionResponse,
    VisualBBox,
    VisualTargetCandidate,
    WindowsCompanionClient,
    WindowsVisionEngine,
)
from orbi.modules.mod14_windows.native_win32 import enumerate_visible_top_level_windows

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows-only MOD-14 Vision tests")

_STRONG_HMAC = "orbi-i5-approval-hmac-secret-at-least-32-bytes!!"
_COMPANION_SECRET = "orbi-i5-companion-shared-secret-at-least-32-bytes!!"


def _real_python_exe() -> Path:
    base = getattr(sys, "_base_executable", None) or sys.executable
    return Path(base).resolve()


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# Real owner-drawn tkinter.Canvas test app exposing ZERO UIA child buttons!
_OWNER_DRAWN_CANVAS_APP_SOURCE = textwrap.dedent(
    """\
    import ctypes
    import json
    import sys
    import tkinter as tk
    from pathlib import Path

    # Match companion DPI awareness so canvas coordinates map 1:1 to physical pixels.
    try:
        ctypes.windll.user32.SetProcessDpiAwarenessContext(ctypes.c_void_p(-4))
    except Exception:
        try:
            ctypes.windll.user32.SetProcessDPIAware()
        except Exception:
            pass

    state_file = Path(sys.argv[1])
    title = sys.argv[2] if len(sys.argv) > 2 else "Orbi Custom Canvas App"

    state = {"blue_clicks": 0, "orange_clicks": 0}

    def save_state():
        state_file.write_text(json.dumps(state), encoding="utf-8")

    root = tk.Tk()
    root.title(title)
    root.geometry("560x420+140+120")
    root.resizable(False, False)
    root.configure(bg="#f5f5f5")

    canvas = tk.Canvas(root, width=560, height=420, bg="#f5f5f5", highlightthickness=0)
    canvas.pack(fill="both", expand=True)

    # 1. Unique crisp solid blue owner-drawn button (no Win32 HWND, no UIA child control).
    blue_rect = canvas.create_rectangle(40, 50, 240, 120, fill="#1a56db", outline="#1a56db")
    blue_txt = canvas.create_text(140, 85, text="Confirm Blue", fill="#ffffff", font=("Segoe UI", 12, "bold"))

    # 2. Two identical solid orange owner-drawn buttons (for ambiguity rejection).
    o1 = canvas.create_rectangle(40, 160, 210, 220, fill="#f97316", outline="#f97316")
    canvas.create_text(125, 190, text="Orange 1", fill="#ffffff", font=("Segoe UI", 11, "bold"))
    o2 = canvas.create_rectangle(260, 160, 430, 220, fill="#f97316", outline="#f97316")
    canvas.create_text(345, 190, text="Orange 2", fill="#ffffff", font=("Segoe UI", 11, "bold"))

    # 3. Irregular diagonal red slash (low fill ratio -> low confidence < 0.85).
    canvas.create_line(40, 260, 220, 350, fill="#dc2626", width=8)
    canvas.create_line(40, 350, 220, 260, fill="#dc2626", width=8)

    # 4. Status banner area that changes visually to bright green when Blue is clicked!
    banner_rect = canvas.create_rectangle(280, 50, 520, 120, fill="#e5e7eb", outline="#9ca3af")
    banner_txt = canvas.create_text(400, 85, text="Waiting", fill="#111827", font=("Segoe UI", 12, "bold"))

    def on_click(event):
        x, y = event.x, event.y
        if 40 <= x <= 240 and 50 <= y <= 120:
            state["blue_clicks"] += 1
            canvas.itemconfig(banner_rect, fill="#16a34a", outline="#15803d")
            canvas.itemconfig(banner_txt, text=f"Confirmed #{state['blue_clicks']}", fill="#ffffff")
            save_state()
        elif (40 <= x <= 210 and 160 <= y <= 220) or (260 <= x <= 430 and 160 <= y <= 220):
            state["orange_clicks"] += 1
            save_state()

    canvas.bind("<Button-1>", on_click)
    save_state()
    root.lift()
    root.attributes("-topmost", True)
    root.after(200, lambda: root.attributes("-topmost", False))
    root.mainloop()
    """
)


class _StandaloneVisionCompanion:
    """Standalone ``orbi-companion.exe`` subprocess with Tier-3 Vision enabled."""

    def __init__(
        self,
        *,
        port: int,
        secret: str,
        allowed_apps: str,
        allowed_folders: str,
        log_path: Path,
        vision_provider: str = "local_color_region",
        vision_min_confidence: float = 0.85,
        vision_snapshot_ttl: float = 30.0,
        vision_retention_dir: Path | None = None,
    ) -> None:
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.secret = secret
        self._allowed_apps = allowed_apps
        self._allowed_folders = allowed_folders
        self._log_path = log_path
        self._vision_provider = vision_provider
        self._vision_min_confidence = vision_min_confidence
        self._vision_snapshot_ttl = vision_snapshot_ttl
        self._vision_retention_dir = vision_retention_dir
        self._log_file: Any = None
        self.proc: subprocess.Popen[str] | None = None

    def start(self) -> None:
        companion_exe = Path(sys.executable).parent / "orbi-companion.exe"
        cmd = (
            [str(companion_exe)]
            if companion_exe.exists()
            else [sys.executable, "-m", "orbi.modules.mod14_windows.server"]
        )
        cmd.extend(
            [
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--allowed-apps",
                self._allowed_apps,
                "--allowed-folders",
                self._allowed_folders,
                "--vision-provider",
                self._vision_provider,
                "--vision-min-confidence",
                str(self._vision_min_confidence),
                "--vision-snapshot-ttl",
                str(self._vision_snapshot_ttl),
                "--allow-test-harness-scripts",
            ]
        )
        if self._vision_retention_dir is not None:
            cmd.extend(["--vision-retention-dir", str(self._vision_retention_dir)])
        env = dict(os.environ)
        env["ORBI_WINDOWS_COMPANION_SECRET"] = self.secret
        self._log_file = self._log_path.open("a", encoding="utf-8")
        self.proc = subprocess.Popen(
            cmd,
            env=env,
            stdout=self._log_file,
            stderr=self._log_file,
            text=True,
        )
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self._log_file.flush()
                logs = self._log_path.read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(f"orbi-companion exited prematurely: {logs}")
            try:
                resp = httpx.get(f"{self.base_url}/healthz", timeout=1.0)
                if resp.status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.15)
        self.stop()
        raise RuntimeError("Timed out waiting for standalone orbi-companion")

    def stop(self) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=3.0)
            self.proc = None
        if self._log_file is not None:
            try:
                self._log_file.close()
            except Exception:
                pass
            self._log_file = None


class _StubPerceptionBackend:
    """Deterministic test perception backend for testing provider edge cases against a real Windows window."""

    def __init__(self, handler: Any, *, name: str = "stub_test") -> None:
        self._handler = handler
        self._name = name

    @property
    def provider_name(self) -> str:
        return self._name

    @property
    def is_external(self) -> bool:
        return False

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        return self._handler(
            image_png=image_png,
            width=width,
            height=height,
            target_description=target_description,
            window_title=window_title,
            process_name=process_name,
            timeout_seconds=timeout_seconds,
        )


def _wait_for_window_by_pid(pid: int, title_fragment: str, timeout: float = 8.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for w in enumerate_visible_top_level_windows():
            if w.pid == pid and title_fragment in w.title:
                return w.hwnd
        time.sleep(0.1)
    raise AssertionError(f"Window for pid={pid} matching {title_fragment!r} did not appear")


def test_vision_provider_contracts_privacy_bounds_stale_and_retention(tmp_path: Path) -> None:
    """Verify provider privacy gates, adapter parsing, out-of-bounds/timeout/stale/threshold/retention safe-stops."""
    tenant_a = uuid4()
    user_a = uuid4()

    # 1. External providers fail closed unless allow_external=True is explicitly configured.
    with pytest.raises(CompanionSecurityError) as exc_oai:
        OpenAICompatibleVisionBackend(
            base_url="https://api.openai.com",
            api_key="test-key",
            model="gpt-4o-mini",
            allow_external=False,
        )
    assert exc_oai.value.error_code == "VISION_EXTERNAL_PROVIDER_FORBIDDEN"

    with pytest.raises(CompanionSecurityError) as exc_gem:
        GeminiVisionBackend(api_key="test-key", model="gemini-2.5-flash", allow_external=False)
    assert exc_gem.value.error_code == "VISION_EXTERNAL_PROVIDER_FORBIDDEN"

    # 2. Ollama / OpenAI-compatible / Gemini adapter HTTP request + JSON response parsing & timeout handling.
    sample_json = json.dumps(
        {
            "candidates": [
                {
                    "description": "Blue Button",
                    "bbox": {"left": 40, "top": 50, "right": 200, "bottom": 110},
                    "center": {"x": 120, "y": 80},
                    "confidence": 0.93,
                }
            ]
        }
    )

    ollama_ok = OllamaVisionBackend(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, json={"message": {"content": sample_json}})
        )
    )
    ores = ollama_ok.locate_target(
        image_png=b"\x89PNG\r\n\x1a\n",
        width=500,
        height=400,
        target_description="Blue Button",
        window_title="Test",
        process_name="python.exe",
        timeout_seconds=5.0,
    )
    assert ores.error_code is None and len(ores.candidates) == 1
    assert ores.candidates[0].confidence == pytest.approx(0.93)

    ollama_timeout = OllamaVisionBackend(
        transport=httpx.MockTransport(lambda _req: (_ for _ in ()).throw(httpx.ReadTimeout("timeout")))
    )
    otout = ollama_timeout.locate_target(
        image_png=b"\x89PNG\r\n\x1a\n",
        width=500,
        height=400,
        target_description="Blue Button",
        window_title="Test",
        process_name="python.exe",
        timeout_seconds=1.0,
    )
    assert otout.error_code == "VISION_PROVIDER_TIMEOUT"

    oai_ok = OpenAICompatibleVisionBackend(
        base_url="https://api.openai.com",
        api_key="test-key",
        model="gpt-4o-mini",
        allow_external=True,
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                json={"choices": [{"message": {"content": sample_json}}]},
            )
        ),
    )
    oai_res = oai_ok.locate_target(
        image_png=b"\x89PNG\r\n\x1a\n",
        width=500,
        height=400,
        target_description="Blue Button",
        window_title="Test",
        process_name="python.exe",
        timeout_seconds=5.0,
    )
    assert oai_res.error_code is None and len(oai_res.candidates) == 1

    gem_ok = GeminiVisionBackend(
        api_key="test-key",
        model="gemini-2.5-flash",
        allow_external=True,
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                json={"candidates": [{"content": {"parts": [{"text": sample_json}]}}]},
            )
        ),
    )
    gem_res = gem_ok.locate_target(
        image_png=b"\x89PNG\r\n\x1a\n",
        width=500,
        height=400,
        target_description="Blue Button",
        window_title="Test",
        process_name="python.exe",
        timeout_seconds=5.0,
    )
    assert gem_res.error_code is None and len(gem_res.candidates) == 1

    # 3. Exercise out-of-bounds bbox, provider failure/timeout, stale clock expiry, threshold downgrade,
    #    CAPTCHA refusal, and screenshot file retention/cleanup against a real active Windows canvas window!
    allowed_dir = tmp_path / "ws"
    allowed_dir.mkdir()
    retention_dir = tmp_path / "vision_shots"
    app_script = allowed_dir / "canvas_unit.py"
    app_script.write_text(_OWNER_DRAWN_CANVAS_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "state.json"
    python_exe = _real_python_exe()

    proc = subprocess.Popen(
        [str(python_exe), str(app_script), str(state_file), "Orbi Vision Contract App"]
    )
    try:
        hwnd = _wait_for_window_by_pid(proc.pid, "Orbi Vision Contract App")
        ks = KillSwitchState()
        policy = CompanionPolicy(
            allowed_apps={python_exe.name: str(python_exe)},
            allowed_folders=[allowed_dir],
            allow_python_test_harness_scripts=True,
        )
        native = NativeWindowsController(policy=policy, kill_switch=ks)
        native.register_owned_window(hwnd=hwnd, pid=proc.pid, tenant_id=tenant_a, user_id=user_a)
        native.activate_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)

        now_box = [1000.0]
        fake_clicks: list[tuple[int, int]] = []
        mode = ["oob"]

        def _stub_locate(**kwargs: Any) -> VisionPerceptionResponse:
            w, h = kwargs["width"], kwargs["height"]
            if mode[0] == "oob":
                return VisionPerceptionResponse(
                    provider="stub_test",
                    candidates=(
                        VisualTargetCandidate(
                            description="OOB",
                            bbox=VisualBBox(left=10, top=10, right=w + 50, bottom=80),
                            center_x=50,
                            center_y=40,
                            confidence=0.95,
                        ),
                    ),
                )
            if mode[0] == "low_conf":
                return VisionPerceptionResponse(
                    provider="stub_test",
                    candidates=(
                        VisualTargetCandidate(
                            description="Low",
                            bbox=VisualBBox(left=40, top=50, right=180, bottom=110),
                            center_x=110,
                            center_y=80,
                            confidence=0.72,
                        ),
                    ),
                )
            if mode[0] == "timeout":
                raise TimeoutError("backend timed out")
            if mode[0] == "error":
                raise RuntimeError("backend crashed")
            return VisionPerceptionResponse(
                provider="stub_test",
                candidates=(
                    VisualTargetCandidate(
                        description="Valid",
                        bbox=VisualBBox(left=40, top=50, right=180, bottom=110),
                        center_x=110,
                        center_y=80,
                        confidence=0.94,
                    ),
                ),
            )

        engine = WindowsVisionEngine(
            native=native,
            kill_switch=ks,
            backend=_StubPerceptionBackend(_stub_locate),
            min_confidence=0.85,
            snapshot_ttl_seconds=10.0,
            screenshot_retention_dir=retention_dir,
            max_retained_files=2,
            clock=lambda: now_box[0],
            click_executor=lambda *, screen_x, screen_y: fake_clicks.append((screen_x, screen_y)),
        )
        try:
            # Disabled backend check
            disabled_eng = WindowsVisionEngine(
                native=native, kill_switch=ks, backend=DisabledVisionBackend()
            )
            dres = disabled_eng.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert dres["actionable"] is False
            assert dres["safe_stop_code"] == "VISION_PROVIDER_UNCONFIGURED"

            # Threshold downgrade refused fail-closed.
            with pytest.raises(CompanionSecurityError) as exc_down:
                engine.inspect_visual_target(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    hwnd=hwnd,
                    target_description="blue button",
                    min_confidence=0.50,
                )
            assert exc_down.value.error_code == "VISION_THRESHOLD_DOWNGRADE_FORBIDDEN"

            # CAPTCHA target refused fail-closed.
            with pytest.raises(CompanionSecurityError) as exc_cap:
                engine.inspect_visual_target(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    hwnd=hwnd,
                    target_description="Solve the reCAPTCHA verify you are human checkbox",
                )
            assert exc_cap.value.error_code == "VISION_CAPTCHA_OR_SENSITIVE_FORBIDDEN"

            # Out-of-bounds bbox rejected safely.
            mode[0] = "oob"
            r_oob = engine.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert r_oob["actionable"] is False and r_oob["safe_stop_code"] == "VISION_INVALID_BBOX"

            # Below 0.85 confidence rejected safely.
            mode[0] = "low_conf"
            r_low = engine.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert r_low["actionable"] is False and r_low["safe_stop_code"] == "STOP_INSUFFICIENT_CONFIDENCE"

            # Provider timeout & exception safe-stops.
            mode[0] = "timeout"
            r_to = engine.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert r_to["actionable"] is False and r_to["safe_stop_code"] == "VISION_PROVIDER_TIMEOUT"

            mode[0] = "error"
            r_err = engine.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert r_err["actionable"] is False and r_err["safe_stop_code"] == "VISION_PROVIDER_FAILED"

            # Valid target -> expires after TTL -> click rejected as VISION_STALE_SNAPSHOT with zero clicks!
            mode[0] = "valid"
            r_ok = engine.inspect_visual_target(
                tenant_id=tenant_a, user_id=user_a, hwnd=hwnd, target_description="blue button"
            )
            assert r_ok["actionable"] is True
            assert len(list(retention_dir.glob("*.png"))) <= 2

            now_box[0] += 15.0  # Advance past 10s TTL!
            with pytest.raises(CompanionOperationError) as exc_stale:
                engine.click_visual_target(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    hwnd=hwnd,
                    snapshot_id=r_ok["snapshot_id"],
                    target_id=r_ok["target_id"],
                )
            assert exc_stale.value.error_code == "VISION_STALE_SNAPSHOT"
            assert fake_clicks == []

            # Screenshot retention cleanup purges expired PNG files!
            engine.cleanup_expired()
            assert list(retention_dir.glob("*.png")) == []
        finally:
            engine.close()
            assert list(retention_dir.glob("*.png")) == []
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=3)


def test_real_windows_owner_drawn_canvas_vision_perception_click_and_guards(tmp_path: Path) -> None:
    """Real Windows owner-drawn canvas + standalone companion: window capture, real pixel grounding, click, verification, guards."""
    tenant_a = uuid4()
    user_a = uuid4()
    user_b = uuid4()

    allowed_dir = tmp_path / "canvas_ws"
    allowed_dir.mkdir()
    retention_dir = tmp_path / "retained_shots"
    app_script = allowed_dir / "canvas_app.py"
    app_script.write_text(_OWNER_DRAWN_CANVAS_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "canvas_state.json"
    other_state_file = allowed_dir / "other_state.json"
    sens_state_file = allowed_dir / "sens_state.json"
    python_exe = _real_python_exe()
    port = _find_free_loopback_port()

    other_proc: subprocess.Popen[str] | None = None
    sens_proc: subprocess.Popen[str] | None = None
    companion = _StandaloneVisionCompanion(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=f"{python_exe.name}={python_exe}",
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "companion_vision.log",
        vision_provider="local_color_region",
        vision_min_confidence=0.85,
        vision_snapshot_ttl=30.0,
        vision_retention_dir=retention_dir,
    )
    try:
        companion.start()
        client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)

        st = client.get_status(tenant_id=tenant_a, user_id=user_a)
        assert "VISION" in st["tiers_enabled"]
        assert st["vision"]["provider"] == "local_color_region"
        assert st["vision"]["min_confidence"] == pytest.approx(0.85)

        # 1. Launch real owner-drawn tkinter.Canvas window through companion (Tier 1 Native).
        launched = client.launch_app(
            tenant_id=tenant_a,
            user_id=user_a,
            app_name=python_exe.name,
            file_path=str(app_script),
            extra_args=[str(state_file)],
            wait_timeout_seconds=10.0,
        )
        hwnd = int(launched["window"]["hwnd"])
        client.activate_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        time.sleep(0.25)

        # 2. Prove UIA sees ZERO button controls inside the custom-rendered canvas (justifies Tier 3 Vision!).
        uia_snap = client.inspect_controls(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        uia_buttons = [
            c for c in uia_snap["controls"]
            if c.get("control_type") == "Button" and "Confirm" in (c.get("name") or "")
        ]
        assert uia_buttons == []

        # 3. Ambiguous visual target ("orange button" appears twice on canvas) -> safe stop, zero clicks!
        ambig = client.inspect_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            target_description="orange button",
        )
        assert ambig["matched"] is False
        assert ambig["actionable"] is False
        assert ambig["safe_stop_code"] == "VISION_AMBIGUOUS_TARGET"
        assert ambig["candidate_count"] == 2

        # 4. Low-confidence irregular red slash -> STOP_INSUFFICIENT_CONFIDENCE!
        low = client.inspect_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            target_description="red button",
        )
        assert low["matched"] is False
        assert low["actionable"] is False
        assert low["safe_stop_code"] == "STOP_INSUFFICIENT_CONFIDENCE"

        # 5. Absent target ("purple button") -> VISION_TARGET_NOT_FOUND!
        missing = client.inspect_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            target_description="purple button",
        )
        assert missing["actionable"] is False
        assert missing["safe_stop_code"] == "VISION_TARGET_NOT_FOUND"

        # 6. Unique crisp blue owner-drawn button -> found with real pixel bbox & confidence >= 0.85!
        found = client.inspect_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            target_description="blue confirm button",
        )
        assert found["matched"] is True
        assert found["actionable"] is True
        assert found["confidence"] >= 0.85
        assert found["image"]["width"] == launched["window"]["rect"]["width"]

        # 7. Cross-user session isolation: User B cannot click User A's visual target!
        with pytest.raises(CompanionSecurityError) as exc_user_b:
            client.click_visual_target(
                tenant_id=tenant_a,
                user_id=user_b,
                hwnd=hwnd,
                snapshot_id=found["snapshot_id"],
                target_id=found["target_id"],
            )
        assert exc_user_b.value.error_code == "DESKTOP_SESSION_FORBIDDEN"

        # 8. Active-window mismatch: bring a second window to foreground -> clicking old hwnd is refused!
        other_proc = subprocess.Popen(
            [str(python_exe), str(app_script), str(other_state_file), "Other Distraction Window"]
        )
        other_hwnd = _wait_for_window_by_pid(other_proc.pid, "Other Distraction Window")
        client.activate_window(tenant_id=tenant_a, user_id=user_a, hwnd=other_hwnd)
        time.sleep(0.15)
        with pytest.raises(CompanionOperationError) as exc_mismatch:
            client.click_visual_target(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=found["snapshot_id"],
                target_id=found["target_id"],
            )
        assert exc_mismatch.value.error_code == "VISION_ACTIVE_WINDOW_MISMATCH"
        other_proc.terminate()
        other_proc.wait(timeout=5)
        other_proc = None

        # 9. Reactivate authorized canvas, re-inspect, and execute REAL controlled visual click!
        client.activate_window(tenant_id=tenant_a, user_id=user_a, hwnd=hwnd)
        time.sleep(0.2)
        found2 = client.inspect_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            target_description="blue confirm button",
        )
        assert found2["actionable"] is True

        clicked = client.click_visual_target(
            tenant_id=tenant_a,
            user_id=user_a,
            hwnd=hwnd,
            snapshot_id=found2["snapshot_id"],
            target_id=found2["target_id"],
        )
        assert clicked["clicked"] is True
        assert clicked["tier"] == "VISION"
        assert clicked["verification"]["visual_state_changed"] is True
        assert clicked["verification"]["after_sha256"] != clicked["verification"]["before_sha256"]

        # Confirm the REAL Windows owner-drawn canvas received the click!
        disk_state = json.loads(state_file.read_text(encoding="utf-8"))
        assert disk_state["blue_clicks"] == 1
        assert disk_state["orange_clicks"] == 0

        # Re-using the already-consumed snapshot/target fails closed as VISION_STALE_SNAPSHOT!
        with pytest.raises(CompanionOperationError) as exc_reused:
            client.click_visual_target(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                snapshot_id=found2["snapshot_id"],
                target_id=found2["target_id"],
            )
        assert exc_reused.value.error_code == "VISION_STALE_SNAPSHOT"

        # 10. Sensitive window is strictly blocked from Vision capture!
        sens_proc = subprocess.Popen(
            [str(python_exe), str(app_script), str(sens_state_file), "1Password Vault - Password Sign In"]
        )
        sens_hwnd = _wait_for_window_by_pid(sens_proc.pid, "1Password")
        ctypes.windll.user32.SetForegroundWindow(sens_hwnd)
        time.sleep(0.15)
        with pytest.raises(CompanionSecurityError) as exc_sens:
            client.inspect_visual_target(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=sens_hwnd,
                target_description="blue confirm button",
            )
        assert exc_sens.value.error_code == "DESKTOP_SENSITIVE_WINDOW_DENIED"
        sens_proc.terminate()
        sens_proc.wait(timeout=5)
        sens_proc = None

        # 11. Kill-switch immediately blocks Vision inspect & click!
        client.engage_kill_switch(tenant_id=tenant_a, user_id=user_a, reason="Vision emergency stop")
        with pytest.raises(CompanionKillSwitchError):
            client.inspect_visual_target(
                tenant_id=tenant_a,
                user_id=user_a,
                hwnd=hwnd,
                target_description="blue confirm button",
            )

        # Verify bounded screenshot retention while companion is active (never exceeds max_retained_files=8).
        retained_live = list(retention_dir.glob("*.png"))
        assert 1 <= len(retained_live) <= 8

        # Clean up canvas window.
        ctypes.windll.user32.PostMessageW(hwnd, 0x0010, 0, 0)
    finally:
        if other_proc is not None and other_proc.poll() is None:
            other_proc.terminate()
            other_proc.wait(timeout=3)
        if sens_proc is not None and sens_proc.poll() is None:
            sens_proc.terminate()
            sens_proc.wait(timeout=3)
        companion.stop()


def test_e2e_orbi_vision_fallback_with_i2_approvals_and_real_canvas(tmp_path: Path) -> None:
    """Full Orbi E2E (real PG + OpenFGA + standalone orbi-companion + real owner-drawn canvas): UIA -> Vision -> I2 approval -> click -> verified!"""
    suffix = uuid4().hex[:8]
    allowed_dir = tmp_path / "e2e_vision_ws"
    allowed_dir.mkdir()
    app_script = allowed_dir / "canvas_e2e.py"
    app_script.write_text(_OWNER_DRAWN_CANVAS_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "e2e_canvas_state.json"
    python_exe = _real_python_exe()
    port = _find_free_loopback_port()

    gui_proc = subprocess.Popen(
        [str(python_exe), str(app_script), str(state_file), f"Orbi Vision E2E {suffix}"]
    )
    companion = _StandaloneVisionCompanion(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=f"{python_exe.name}={python_exe}",
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "companion_vision_e2e.log",
        vision_provider="local_color_region",
        vision_min_confidence=0.85,
    )
    try:
        gui_hwnd = _wait_for_window_by_pid(gui_proc.pid, suffix)
        companion.start()

        settings = OrbiSettings(
            _env_file=None,
            openfga_store_name=f"v01-i5-store-{suffix}",
            model_provider="stub",
            model_name="stub-deterministic-v1",
            instance_id=f"orbi-v01-i5-{suffix}",
            default_agent_id=f"orbi_i5_agent_{suffix}",
            owner_tenant_slug=f"v01-i5-owner-{suffix}",
            owner_user_handle=f"v01_i5_owner_{suffix}",
            owner_display_name="I5 Owner",
            telegram_enabled=False,
            enable_background_workers=True,
            worker_poll_interval_seconds=0.05,
            reconcile_interval_seconds=0.25,
            allow_sensitive_tool_approvals=True,
            approval_hmac_secret=SecretStr(_STRONG_HMAC),
            windows_companion_enabled=True,
            windows_companion_url=companion.base_url,
            windows_companion_secret=SecretStr(_COMPANION_SECRET),
            log_to_file=False,
            log_to_console=False,
        )

        discovered: list[set[str]] = []
        state_box: dict[str, Any] = {}

        def _wrap(fn: Any) -> Any:
            def _inner(req: ModelGenerateRequest) -> ModelGenerateResponse:
                discovered.append({t.tool_id for t in req.authorized_tools})
                return fn(req)

            return _inner

        def _last_tool_json(req: ModelGenerateRequest, tool_id: str) -> dict[str, Any]:
            for m in reversed(req.messages):
                if m.tool_name == tool_id:
                    return dict(json.loads(m.content))
            raise AssertionError(f"Tool output for {tool_id} not found")

        def _after_list(req: ModelGenerateRequest) -> ModelGenerateResponse:
            data = _last_tool_json(req, DESKTOP_LIST_WINDOWS_ID)
            win = next(w for w in data["windows"] if suffix in w["title"])
            state_box["hwnd"] = int(win["hwnd"])
            return ModelGenerateResponse(
                content="Activating window and checking UIA first.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-act-1",
                        tool_id=DESKTOP_ACTIVATE_WINDOW_ID,
                        arguments={"hwnd": state_box["hwnd"]},
                    ),
                    ModelToolCall(
                        call_id="tc-uia-1",
                        tool_id=DESKTOP_INSPECT_CONTROLS_ID,
                        arguments={"hwnd": state_box["hwnd"]},
                    ),
                ),
            )

        def _escalate_to_vision(_req: ModelGenerateRequest) -> ModelGenerateResponse:
            return ModelGenerateResponse(
                content="No UIA button found on custom canvas; escalating to Tier 3 Vision inspect.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-vis-insp-1",
                        tool_id=DESKTOP_INSPECT_VISUAL_TARGET_ID,
                        arguments={
                            "hwnd": state_box["hwnd"],
                            "target_description": "blue confirm button",
                        },
                    ),
                ),
            )

        def _request_approved_click(req: ModelGenerateRequest) -> ModelGenerateResponse:
            vdata = _last_tool_json(req, DESKTOP_INSPECT_VISUAL_TARGET_ID)
            assert vdata["actionable"] is True
            state_box["snapshot_id"] = vdata["snapshot_id"]
            state_box["target_id"] = vdata["target_id"]
            return ModelGenerateResponse(
                content="Requesting approval to click the blue visual button.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-vis-click-1",
                        tool_id=DESKTOP_CLICK_VISUAL_TARGET_ID,
                        arguments={
                            "hwnd": state_box["hwnd"],
                            "snapshot_id": state_box["snapshot_id"],
                            "target_id": state_box["target_id"],
                        },
                    ),
                ),
            )

        def _finish_turn1(req: ModelGenerateRequest) -> ModelGenerateResponse:
            cdata = _last_tool_json(req, DESKTOP_CLICK_VISUAL_TARGET_ID)
            return ModelGenerateResponse(
                content=f"Vision click succeeded (changed={cdata['verification']['visual_state_changed']})."
            )

        def _turn2_click(req: ModelGenerateRequest) -> ModelGenerateResponse:
            vdata = _last_tool_json(req, DESKTOP_INSPECT_VISUAL_TARGET_ID)
            return ModelGenerateResponse(
                content="Requesting second visual click.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-vis-click-2",
                        tool_id=DESKTOP_CLICK_VISUAL_TARGET_ID,
                        arguments={
                            "hwnd": state_box["hwnd"],
                            "snapshot_id": vdata["snapshot_id"],
                            "target_id": vdata["target_id"],
                        },
                    ),
                ),
            )

        adapter = StubModelAdapter(
            responses=[
                # Turn 1: Native list -> activate + UIA inspect -> Vision inspect -> Vision click (approval!) -> verified
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Finding custom canvas window.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-list-1",
                                tool_id=DESKTOP_LIST_WINDOWS_ID,
                                arguments={"title_contains": suffix},
                            ),
                        ),
                    )
                ),
                _wrap(_after_list),
                _wrap(_escalate_to_vision),
                _wrap(_request_approved_click),
                _wrap(_finish_turn1),
                # Turn 2: Reject second visual click -> zero additional clicks!
                _wrap(
                    lambda _r: ModelGenerateResponse(
                        content="Re-inspecting visual button.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-vis-insp-2",
                                tool_id=DESKTOP_INSPECT_VISUAL_TARGET_ID,
                                arguments={
                                    "hwnd": state_box["hwnd"],
                                    "target_description": "blue confirm button",
                                },
                            ),
                        ),
                    )
                ),
                _wrap(_turn2_click),
                _wrap(lambda _r: ModelGenerateResponse(content="Did not click the visual button.")),
            ]
        )

        app = create_app(settings=settings, model_adapter=adapter)
        with TestClient(app) as client:
            # Turn 1: escalates Native -> UIA -> Vision -> pauses for ADR-004 approval!
            r1 = client.post(
                "/api/v1/chat",
                json={"message": "Click the blue confirm button on my canvas app", "session_id": "i5-e2e"},
            )
            assert r1.status_code == 200
            b1 = r1.json()
            assert b1["status"] == "WAITING_FOR_USER"
            assert b1["waiting_reason"] == "APPROVAL_REQUIRED"
            assert set(ALL_DESKTOP_TOOL_IDS).issubset(discovered[0])
            assert json.loads(state_file.read_text(encoding="utf-8"))["blue_clicks"] == 0

            inter1 = b1["active_interaction"]
            assert inter1["approval"]["tool_id"] == DESKTOP_CLICK_VISUAL_TARGET_ID
            # Confirm raw coordinates are NEVER part of the tool arguments!
            assert "x" not in inter1["approval"]["arguments"]
            assert "y" not in inter1["approval"]["arguments"]

            # Approve -> executes the real physical click on the owner-drawn canvas & verifies visual change!
            r1_ok = client.post(
                f"/api/v1/interactions/{inter1['interaction_id']}/respond",
                json={
                    "selected_option_id": "approve",
                    "expected_interaction_version": inter1["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r1_ok.status_code == 200
            t1_done = r1_ok.json()["task"]
            assert t1_done["status"] == "COMPLETED"
            assert "changed=True" in (t1_done["reply_text"] or "")
            assert json.loads(state_file.read_text(encoding="utf-8"))["blue_clicks"] == 1

            # Turn 2: Reject second visual click -> zero additional clicks!
            r2 = client.post(
                "/api/v1/chat",
                json={"message": "Click the blue confirm button again", "session_id": "i5-e2e"},
            )
            assert r2.status_code == 200
            inter2 = r2.json()["active_interaction"]
            assert inter2["approval"]["tool_id"] == DESKTOP_CLICK_VISUAL_TARGET_ID
            r2_rej = client.post(
                f"/api/v1/interactions/{inter2['interaction_id']}/respond",
                json={
                    "selected_option_id": "reject",
                    "expected_interaction_version": inter2["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r2_rej.status_code == 200
            assert r2_rej.json()["task"]["status"] == "COMPLETED"
            assert json.loads(state_file.read_text(encoding="utf-8"))["blue_clicks"] == 1
    finally:
        if gui_proc.poll() is None:
            gui_proc.terminate()
            gui_proc.wait(timeout=3)
        companion.stop()
