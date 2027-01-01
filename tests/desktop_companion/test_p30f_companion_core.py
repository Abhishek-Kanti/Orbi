"""P3-0F Standalone Read-Only Desktop Companion unit and opt-in live integration tests."""

from __future__ import annotations

import ast
import base64
from dataclasses import dataclass
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

from orbi.desktop_companion import (
    CompanionControllerError,
    CompanionExternalCliConflictError,
    CompanionOwnershipConflictError,
    CompanionOwnershipFencedError,
    CompanionReadOnlyPolicyError,
    CompanionRouteError,
    CompanionShutdownError,
    CompanionShutdownFence,
    CompanionStateStore,
    CompanionTransportError,
    ControllerCallResult,
    DesktopCompanionService,
    ExecutionLevel,
    ExternalCliProbe,
    MAX_RESPONSE_BYTES,
    OwnershipStatus,
    PersistentOpenShellWorkerClient,
    ROUTES,
    TransportMode,
    build_sandbox_worker_script,
    canonicalize_desktop_target,
    match_route,
    redact_audit_value,
    route_inventory_summary,
)


# ---------------------------------------------------------------------------
# 1. Standalone Isolation (Zero Orbi / Membri / DB / FastAPI Imports)
# ---------------------------------------------------------------------------


def test_desktop_companion_has_zero_orbi_or_membri_runtime_dependencies() -> None:
    code = (
        "import json, sys; "
        "import orbi.desktop_companion; "
        "mods = sorted(m for m in sys.modules if "
        "m.startswith(('orbi.modules', 'orbi.db', 'orbi.config', 'orbi.api', 'membri', 'fastapi', 'psycopg'))); "
        "print(json.dumps(mods))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    forbidden_loaded = json.loads(proc.stdout)
    assert forbidden_loaded == [], f"Standalone package leaked dependencies: {forbidden_loaded}"


# ---------------------------------------------------------------------------
# 2. Exact 69-Route Parity & Fail-Closed Read-Only Policy Gate
# ---------------------------------------------------------------------------


def test_route_inventory_matches_noca_v002_exact_69_routes() -> None:
    summary = route_inventory_summary()
    assert len(ROUTES) == 69
    assert summary == {
        "computer": {"read_only": 17, "mutating": 10, "total": 27},
        "browser": {"read_only": 10, "mutating": 16, "total": 26},
        "terminal": {"read_only": 10, "mutating": 6, "total": 16},
    }
    assert sum(v["read_only"] for v in summary.values()) == 37
    assert sum(v["mutating"] for v in summary.values()) == 32
    assert MAX_RESPONSE_BYTES == 32 * 1024 * 1024


def test_all_32_mutating_routes_blocked_in_read_only_mode() -> None:
    mutating_routes = [r for r in ROUTES if r.mutating]
    assert len(mutating_routes) == 32
    for route in mutating_routes:
        concrete_path = route.path.replace("{session_id}", "sess-1").replace("{operation_id}", "op-1")
        with pytest.raises(CompanionReadOnlyPolicyError) as exc_info:
            match_route(route.service, route.method, concrete_path, read_only_only=True)
        assert exc_info.value.code == "mutation_forbidden_read_only_mode"


@pytest.mark.parametrize(
    "bad_path",
    [
        "health/live",
        "/health//live",
        "/health/live?extra=1",
        "/health/live#frag",
        "/health/%2e%2e/secret",
        "/health\\live",
        "/artifacts/../secret",
        "/artifacts/./abc",
        "/health/live\r\nX-Injected: 1",
    ],
)
def test_route_matcher_rejects_path_traversal_and_smuggling(bad_path: str) -> None:
    with pytest.raises(CompanionRouteError) as exc_info:
        match_route("computer", "GET", bad_path, read_only_only=True)
    assert exc_info.value.code == "invalid_path"


def test_route_matcher_rejects_unknown_routes() -> None:
    with pytest.raises(CompanionRouteError) as exc_info:
        match_route("computer", "GET", "/admin/shell", read_only_only=True)
    assert exc_info.value.code == "unknown_route"


def test_service_refuses_mutating_mode_in_p30f(tmp_path: Path) -> None:
    with pytest.raises(CompanionReadOnlyPolicyError):
        DesktopCompanionService(db_path=tmp_path / "c.sqlite3", read_only_only=False)


# ---------------------------------------------------------------------------
# 3. Sandbox Worker Script Parity & Zero Internal noca_agent Imports
# ---------------------------------------------------------------------------


def test_worker_script_valid_ast_zero_noca_agent_imports_and_read_only_routes() -> None:
    src = build_sandbox_worker_script(read_only_only=True, max_requests=250, idle_timeout_s=120.0)
    tree = ast.parse(src)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    assert "noca_agent" not in imported
    assert "orbi" not in imported
    assert "READ_ONLY_ONLY = True" in src
    assert "MAX_REQUESTS = 250" in src
    assert "MAX_RESPONSE_BYTES = 33554432" in src
    # Verify no mutating route names were embedded in read-only worker script
    for r in ROUTES:
        if r.mutating:
            assert f'"{r.name}"' not in src

    # Execute rendered _match_route directly to guard against f-string escaping regressions
    ns: dict[str, Any] = {}
    exec(compile(src, "<worker_script>", "exec"), ns)
    assert ns["_match_route"]("computer", "GET", "/health/ready")[1] is None
    assert ns["_match_route"]("computer", "POST", "/accessibility/read-text")[1] is None
    assert ns["_match_route"]("computer", "GET", "/artifacts/art_123")[1] is None
    assert ns["_match_route"]("computer", "POST", "/actions")[1] == "unknown_route_or_forbidden"
    assert ns["_match_route"]("computer", "GET", "/health/ready\r\n")[1] == "invalid_path"


# ---------------------------------------------------------------------------
# 4. Standalone SQLite WAL Desktop Ownership, Fencing & Redacted Audit
# ---------------------------------------------------------------------------


def test_ownership_exclusive_lock_fencing_and_uncertain_hold(tmp_path: Path) -> None:
    store = CompanionStateStore(tmp_path / "companion.sqlite3")
    target = canonicalize_desktop_target("win-desktop", "192.168.96.1", 1)
    assert target == "desktop:192.168.96.1:session-1:win-desktop"

    lease1 = store.acquire_lease(target, owner_id="owner-1", execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA)
    assert store.get_ownership_status(target) == OwnershipStatus.ACTIVE

    # Concurrent acquisition must fail closed
    with pytest.raises(CompanionOwnershipConflictError) as exc_info:
        store.acquire_lease(target, owner_id="owner-2", execution_level=ExecutionLevel.L3_AUTONOMOUS_NOCA)
    assert exc_info.value.code == "desktop_busy"

    # Releasing returns to FREE
    store.release_lease(lease1)
    assert store.get_ownership_status(target) == OwnershipStatus.FREE

    # Reusing stale lease token fails closed (fenced)
    with pytest.raises(CompanionOwnershipFencedError):
        store.release_lease(lease1)

    # UNCERTAIN_HELD blocks all subsequent acquisitions until reconciled
    lease2 = store.acquire_lease(target, owner_id="owner-2", execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA)
    store.mark_uncertain_held(lease2, reason="worker_timeout_mid_action")
    assert store.get_ownership_status(target) == OwnershipStatus.UNCERTAIN_HELD
    with pytest.raises(CompanionOwnershipConflictError) as exc_info2:
        store.acquire_lease(target, owner_id="owner-3", execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA)
    assert exc_info2.value.code == "desktop_uncertain_held"


def test_audit_redaction_strips_tokens_secrets_and_api_keys(tmp_path: Path) -> None:
    redacted = redact_audit_value(
        {
            "Authorization": "Bearer supersecret_token_987654321",
            "api_key": "sk-or-v1-secret1234567890",
            "nested": {"note": "Saw Bearer abcdefgh123456 and sk-abcdefghijklmnop"},
            "safe": "Orbi - Antigravity IDE",
        }
    )
    assert redacted["Authorization"] == "[REDACTED]"
    assert redacted["api_key"] == "[REDACTED]"
    assert "abcdefgh123456" not in redacted["nested"]["note"]
    assert "sk-abcdefghijklmnop" not in redacted["nested"]["note"]
    assert redacted["safe"] == "Orbi - Antigravity IDE"


# ---------------------------------------------------------------------------
# 5. Service Facade: External CLI Conflict, Fake Transport, Shutdown Fence
# ---------------------------------------------------------------------------


@dataclass
class _StubDetector:
    probe_result: ExternalCliProbe

    def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe:
        return self.probe_result


class _FakeTransport:
    def __init__(self, responses: dict[tuple[str, str], tuple[int, Any]]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, str, str]] = []
        self.closed = False

    @property
    def mode(self) -> TransportMode:
        return TransportMode.PERSISTENT_STDIO_WORKER

    @property
    def is_running(self) -> bool:
        return not self.closed

    @property
    def worker_pid(self) -> int | None:
        return 4242 if not self.closed else None

    @property
    def request_count(self) -> int:
        return len(self.calls)

    def call(
        self,
        *,
        service: str,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        body: Any = None,
        timeout_s: float = 30.0,
    ) -> ControllerCallResult:
        route = match_route(service, method, path, read_only_only=True)
        self.calls.append((service, method, path))
        status_code, payload = self._responses[(method, path)]
        return ControllerCallResult(
            route=route,
            status_code=status_code,
            ctrl_ms=12.5,
            wall_ms=16.0,
            raw_bytes=len(json.dumps(payload)),
            body=payload,
            transport=TransportMode.PERSISTENT_STDIO_WORKER,
        )

    def close(self) -> None:
        self.closed = True


def test_service_blocks_on_external_noca_cli_conflict(tmp_path: Path) -> None:
    fake = _FakeTransport({})
    detector = _StubDetector(
        ExternalCliProbe(
            sandbox_name="noca-smoke-1",
            vm_name="win-desktop",
            linked_sandbox_on_vm="noca-smoke-1",
            active_task_ids=("user-cli-task-99",),
            conflict_reason="active_external_noca_tasks:user-cli-task-99",
        )
    )
    svc = DesktopCompanionService(
        db_path=tmp_path / "c.sqlite3",
        transport=fake,
        external_cli_detector=detector,
    )
    svc.register_device(device_id="win", vm_name="win-desktop", host="192.168.96.1", sandbox_name="noca-smoke-1")
    with pytest.raises(CompanionExternalCliConflictError):
        svc.observe_windows("win", query="Antigravity")
    assert fake.calls == []
    entries = svc.list_audit_entries("win")
    assert len(entries) == 1
    assert entries[0].error_code == "active_external_noca_tasks:user-cli-task-99"


def test_service_read_only_happy_path_and_shutdown_fence(tmp_path: Path) -> None:
    png_sample = b"\x89PNG\r\n\x1a\nFAKEPNG"
    fake = _FakeTransport(
        {
            ("GET", "/health/live"): (200, {"ok": True, "data": {"live": True}}),
            ("GET", "/health/ready"): (200, {"ok": True, "data": {"ready": True}}),
            ("GET", "/accessibility/windows"): (
                200,
                {
                    "ok": True,
                    "data": {
                        "roots": [
                            {"root_id": "root_uia_1", "provider": "windows_uia", "title": "Settings", "app_name": "SystemSettings.exe"}
                        ]
                    },
                },
            ),
            ("POST", "/accessibility/snapshot"): (
                200,
                {
                    "ok": True,
                    "data": {
                        "retained": True,
                        "state": {
                            "header": {
                                "state_id": "state_1",
                                "root_id": "root_uia_1",
                                "lane": "semantic",
                                "created_at": "2027-01-01T00:00:00Z",
                                "expires_at": "2027-01-01T00:00:30Z",
                            },
                            "outline": [{"ref": "@e1", "role": "window"}],
                            "counts": {"returned_nodes": 1},
                        },
                    },
                },
            ),
            ("POST", "/accessibility/search"): (200, {"ok": True, "data": {"matches": [{"node": {"ref": "@e1"}}]}}),
            ("POST", "/accessibility/inspect"): (200, {"ok": True, "data": {"node": {"ref": "@e1", "role": "window"}}}),
            ("POST", "/accessibility/read-text"): (200, {"ok": True, "data": {"ref": "@e1", "text": {"status": "present", "value": "Settings"}}}),
            ("GET", "/screenshot/"): (
                200,
                {
                    "ok": True,
                    "data": {
                        "state": {
                            "header": {"state_id": "state_img_1", "created_at": "t0", "expires_at": "t1"},
                            "image": {
                                "media_type": "image/png",
                                "disposition": "inline",
                                "base64": base64.b64encode(png_sample).decode("ascii"),
                            },
                        }
                    },
                },
            ),
        }
    )
    detector = _StubDetector(ExternalCliProbe("noca-smoke-1", "win-desktop", "noca-smoke-1", ()))
    svc = DesktopCompanionService(db_path=tmp_path / "c.sqlite3", transport=fake, external_cli_detector=detector)
    svc.register_device(device_id="win", vm_name="win-desktop", host="192.168.96.1", sandbox_name="noca-smoke-1")

    health = svc.probe_health("win")
    assert health.controller_live and health.controller_ready and health.worker_pid == 4242

    wins = svc.observe_windows("win", query="Settings")
    assert len(wins) == 1 and wins[0].root_id == "root_uia_1"

    snap = svc.capture_uia_snapshot("win", root_id="root_uia_1")
    assert snap.state_id == "state_1" and len(snap.outline) == 1

    srch = svc.search_uia("win", state_id="state_1", query="Settings")
    assert srch.data["matches"][0]["node"]["ref"] == "@e1"

    insp = svc.inspect_uia("win", state_id="state_1", ref="@e1")
    assert insp.data["node"]["role"] == "window"

    rtxt = svc.read_uia_text("win", state_id="state_1", ref="@e1")
    assert rtxt.data["text"]["value"] == "Settings"

    shot = svc.capture_screenshot("win")
    assert shot.png_bytes == png_sample and shot.state_id == "state_img_1"

    entries = svc.list_audit_entries("win")
    assert len(entries) == 8
    assert all(not e.mutating for e in entries)

    svc.shutdown(reason="test_done")
    assert fake.closed is True
    with pytest.raises(CompanionShutdownError):
        svc.observe_windows("win")


# ---------------------------------------------------------------------------
# 6. PersistentOpenShellWorkerClient Protocol Unit Test (Fake Subprocess)
# ---------------------------------------------------------------------------


class _FakeWorkerProcess:
    def __init__(self, script_lines: list[dict[str, Any]]) -> None:
        self._out_queue = [json.dumps(x) + "\n" for x in script_lines]
        self.written: list[str] = []
        self.returncode: int | None = None
        self.stdin = self
        self.stdout = self
        self.stderr = io.StringIO("")
        self.closed = False

    def write(self, data: str) -> int:
        self.written.append(data)
        return len(data)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True
        self.returncode = 0

    def readline(self) -> str:
        return self._out_queue.pop(0) if self._out_queue else ""

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        self.returncode = 0
        return 0

    def kill(self) -> None:
        self.returncode = -9


def test_persistent_worker_client_protocol_recycle_and_clean_shutdown() -> None:
    fake_proc = _FakeWorkerProcess(
        [
            {"event": "ready", "pid": 9001, "read_only_only": True},
            {"id": 1, "ok": True, "route": "computer.health_live", "mutating": False, "status_code": 200, "ctrl_ms": 42.0, "raw_bytes": 20, "headers": {}, "body": {"ok": True}, "recycle_recommended": False},
            {"id": 2, "ok": True, "event": "bye"},
        ]
    )
    client = PersistentOpenShellWorkerClient(
        sandbox_name="noca-smoke-1",
        shutdown_fence=CompanionShutdownFence(),
        popen_factory=lambda *a, **kw: fake_proc,
    )
    res = client.call(service="computer", method="GET", path="/health/live")
    assert res.status_code == 200 and res.ctrl_ms == 42.0
    assert client.worker_pid == 9001 and client.request_count == 1
    client.close()
    assert not client.is_running
    assert json.loads(fake_proc.written[-1])["op"] == "shutdown"


def test_persistent_worker_client_detects_eof_and_desync() -> None:
    bad_proc = _FakeWorkerProcess(
        [
            {"event": "ready", "pid": 9002},
            {"id": 999, "ok": True, "status_code": 200},  # desynced id!
        ]
    )
    client = PersistentOpenShellWorkerClient(
        sandbox_name="noca-smoke-1",
        popen_factory=lambda *a, **kw: bad_proc,
    )
    with pytest.raises(CompanionTransportError) as exc_info:
        client.call(service="computer", method="GET", path="/health/live")
    assert exc_info.value.code == "worker_protocol_desync"
    assert not client.is_running


# ---------------------------------------------------------------------------
# 7. Opt-In Live Read-Only Windows -> WSL2 -> OpenShell Integration Test
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    os.environ.get("ORBI_COMPANION_REAL_LIVE") != "1",
    reason="Set ORBI_COMPANION_REAL_LIVE=1 to run live read-only Desktop Companion test against noca-smoke-1",
)
def test_live_readonly_desktop_companion_end_to_end(tmp_path: Path) -> None:
    svc = DesktopCompanionService(db_path=tmp_path / "live_companion.sqlite3", wsl_distro="Ubuntu-24.04")
    try:
        svc.register_device(
            device_id="win-desktop",
            vm_name="win-desktop",
            host="192.168.96.1",
            sandbox_name="noca-smoke-1",
        )
        health = svc.probe_health("win-desktop")
        assert health.controller_live is True
        assert health.worker_running is True
        assert health.worker_pid is not None
        assert health.external_cli_conflict is None

        active = svc.observe_active_window("win-desktop", max_nodes=5)
        assert active.outline is not None

        wins = svc.observe_windows("win-desktop", query="Antigravity", limit=15)
        uia = next((w for w in wins if w.provider == "windows_uia"), None)
        assert uia is not None

        snap = svc.capture_uia_snapshot("win-desktop", root_id=uia.root_id, max_nodes=30, retain=True)
        assert snap.state_id and snap.retained and len(snap.outline) > 0

        srch = svc.search_uia("win-desktop", state_id=snap.state_id, query="SKILL.md", limit=10)
        matches = srch.data.get("matches") or []
        ref = matches[0]["node"]["ref"] if matches else snap.outline[0]["ref"]

        insp = svc.inspect_uia("win-desktop", state_id=snap.state_id, ref=ref)
        assert "node" in insp.data

        rtxt = svc.read_uia_text("win-desktop", state_id=snap.state_id, ref=ref)
        assert "text" in rtxt.data

        shot = svc.capture_screenshot("win-desktop")
        assert shot.png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
        assert shot.decoded_bytes > 50_000

        audit = svc.list_audit_entries("win-desktop", limit=50)
        assert len(audit) >= 8
        assert all(not e.mutating for e in audit)
    finally:
        svc.shutdown(reason="live_test_complete")
