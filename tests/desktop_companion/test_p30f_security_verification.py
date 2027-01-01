"""P3-0F Critical Security Verification Suite (isolated real-worker & host-policy tests)."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any

import pytest

from orbi.desktop_companion import (
    CompanionExternalCliConflictError,
    CompanionOwnershipConflictError,
    CompanionOwnershipFencedError,
    CompanionReadOnlyPolicyError,
    CompanionRouteError,
    CompanionStateStore,
    CompanionTransportError,
    DesktopCompanionService,
    DesktopLease,
    ExecutionLevel,
    ExternalCliProbe,
    OuterLiteCliFallbackClient,
    OwnershipAuthorityMode,
    OwnershipStatus,
    PersistentOpenShellWorkerClient,
    ROUTES,
    SAFE_READ_ONLY_OBSERVATION_ROUTES,
    TransportMode,
    build_sandbox_worker_script,
    match_route,
    validate_call_parameters,
)


# ---------------------------------------------------------------------------
# Local Isolated Mock Controller HTTP Server (127.0.0.1 ephemeral port)
# ---------------------------------------------------------------------------


class _MockControllerState:
    def __init__(self, expected_token: str) -> None:
        self.expected_token = expected_token
        self.delay_s = 0.0
        self.oversize_bytes = 0
        self.seen_tokens: list[str] = []


def _start_mock_server(state: _MockControllerState) -> tuple[ThreadingHTTPServer, str]:
    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            auth = self.headers.get("Authorization") or ""
            state.seen_tokens.append(auth)
            if state.delay_s > 0:
                time.sleep(state.delay_s)
            if auth != f"Bearer {state.expected_token}":
                body = json.dumps({"ok": False, "error": {"code": "unauthorized"}}).encode()
                self.send_response(401)
                self.send_header("Content-Type", "application/json")
                self.send_header("Set-Cookie", "session=should_be_stripped")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if state.oversize_bytes > 0:
                payload = b"A" * state.oversize_bytes
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            body = json.dumps({"ok": True, "data": {"live": True}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Set-Cookie", "secret_cookie=never_leak")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}"


def _write_temp_worker_config(tmp_path: Path, base_url: str, token: str) -> tuple[Path, Path]:
    tok_file = tmp_path / "service-token"
    tok_file.write_text(token + "\n", encoding="utf-8")
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        f'[services]\ncomputer_use_url = "{base_url}"\nauth_header = "Authorization"\n'
        f'auth_token_file = "{tok_file.as_posix()}"\n',
        encoding="utf-8",
    )
    return cfg_file, tok_file


def _spawn_real_local_worker(
    cfg_file: Path,
    *,
    max_requests: int = 50,
    idle_timeout_s: float = 30.0,
    max_response_bytes: int = 32 * 1024 * 1024,
) -> subprocess.Popen[str]:
    script = build_sandbox_worker_script(
        config_path=str(cfg_file),
        read_only_only=True,
        allow_sensitive_reads=False,
        max_requests=max_requests,
        idle_timeout_s=idle_timeout_s,
        max_response_bytes=max_response_bytes,
    )
    return subprocess.Popen(
        [sys.executable, "-u", "-c", script],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )


# ---------------------------------------------------------------------------
# 1. Credential Rotation, Permanent Auth Failure & Zero Secret Leakage
# ---------------------------------------------------------------------------


def test_real_worker_credential_rotation_auth_failure_and_no_secret_leak(tmp_path: Path) -> None:
    state = _MockControllerState(expected_token="secret_tok_v1_abcdef")
    server, base_url = _start_mock_server(state)
    cfg_file, tok_file = _write_temp_worker_config(tmp_path, base_url, "secret_tok_v1_abcdef")
    proc = _spawn_real_local_worker(cfg_file)
    all_stdout: list[str] = []
    try:
        ready = proc.stdout.readline()
        all_stdout.append(ready)
        assert json.loads(ready)["event"] == "ready"

        # Call 1: succeeds with v1 token and strips Set-Cookie
        proc.stdin.write(json.dumps({"id": 1, "service": "computer", "method": "GET", "path": "/health/live"}) + "\n")
        proc.stdin.flush()
        line1 = proc.stdout.readline()
        all_stdout.append(line1)
        r1 = json.loads(line1)
        assert r1["ok"] is True and r1["status_code"] == 200 and r1["reloads"] == 1
        assert "set-cookie" not in {k.lower() for k in r1["headers"]}

        # Rotate both server & token file to v2 (different size & mtime)
        state.expected_token = "secret_tok_v2_rotated_xyz999"
        tok_file.write_text("secret_tok_v2_rotated_xyz999\n", encoding="utf-8")

        proc.stdin.write(json.dumps({"id": 2, "service": "computer", "method": "GET", "path": "/health/live"}) + "\n")
        proc.stdin.flush()
        line2 = proc.stdout.readline()
        all_stdout.append(line2)
        r2 = json.loads(line2)
        assert r2["ok"] is True and r2["status_code"] == 200 and r2["reloads"] >= 2

        # Permanent auth failure (bad token on disk): fails closed with 401 after 1 reload, no infinite loop
        tok_file.write_text("secret_tok_bad_999999\n", encoding="utf-8")
        proc.stdin.write(json.dumps({"id": 3, "service": "computer", "method": "GET", "path": "/health/live"}) + "\n")
        proc.stdin.flush()
        line3 = proc.stdout.readline()
        all_stdout.append(line3)
        r3 = json.loads(line3)
        assert r3["ok"] is True and r3["status_code"] == 401

        proc.stdin.write(json.dumps({"id": 4, "op": "shutdown"}) + "\n")
        proc.stdin.flush()
        all_stdout.append(proc.stdout.readline())
        proc.stdin.close()
        assert proc.wait(timeout=5) == 0

        stderr_txt = proc.stderr.read()
        combined_out = "".join(all_stdout) + stderr_txt
        for secret in ("secret_tok_v1_abcdef", "secret_tok_v2_rotated_xyz999", "secret_tok_bad_999999", "never_leak"):
            assert secret not in combined_out
    finally:
        server.shutdown()
        if proc.poll() is None:
            proc.kill()


# ---------------------------------------------------------------------------
# 2. Bounded Worker Recycling (max_requests & idle_timeout_s) + 32 MiB Cap
# ---------------------------------------------------------------------------


def test_real_worker_bounded_max_requests_recycle_and_respawn(tmp_path: Path) -> None:
    state = _MockControllerState(expected_token="tok_recycle_123456")
    server, base_url = _start_mock_server(state)
    cfg_file, _ = _write_temp_worker_config(tmp_path, base_url, "tok_recycle_123456")
    spawned_pids: list[int] = []

    def _local_popen(*_args: Any, **_kwargs: Any) -> subprocess.Popen[str]:
        p = _spawn_real_local_worker(cfg_file, max_requests=2, idle_timeout_s=30.0)
        spawned_pids.append(p.pid)
        return p

    client = PersistentOpenShellWorkerClient(sandbox_name="local-test", popen_factory=_local_popen)
    try:
        r1 = client.call(service="computer", method="GET", path="/health/live")
        pid1 = client.worker_pid
        assert r1.status_code == 200 and pid1 is not None

        # 2nd request hits max_requests=2 -> recycle_recommended=True -> host kills/closes worker
        r2 = client.call(service="computer", method="GET", path="/health/live")
        assert r2.status_code == 200
        assert not client.is_running

        # 3rd request seamlessly spawns a fresh worker PID
        r3 = client.call(service="computer", method="GET", path="/health/live")
        pid2 = client.worker_pid
        assert r3.status_code == 200 and pid2 is not None and pid2 != pid1
        assert len(spawned_pids) == 2
    finally:
        client.close()
        server.shutdown()


def test_real_worker_idle_timeout_recycle_and_response_size_cap(tmp_path: Path) -> None:
    state = _MockControllerState(expected_token="tok_cap_123456")
    server, base_url = _start_mock_server(state)
    cfg_file, _ = _write_temp_worker_config(tmp_path, base_url, "tok_cap_123456")

    # 2a. Streaming response_too_large cap
    state.oversize_bytes = 4096
    proc = _spawn_real_local_worker(cfg_file, max_response_bytes=1024, idle_timeout_s=5.0)
    try:
        assert json.loads(proc.stdout.readline())["event"] == "ready"
        proc.stdin.write(json.dumps({"id": 1, "service": "computer", "method": "GET", "path": "/health/live"}) + "\n")
        proc.stdin.flush()
        resp = json.loads(proc.stdout.readline())
        assert resp["ok"] is False and resp["error_code"] == "response_too_large"
        proc.stdin.close()
        assert proc.wait(timeout=5) == 0
    finally:
        if proc.poll() is None:
            proc.kill()

    # 2b. Idle timeout recycle
    proc2 = _spawn_real_local_worker(cfg_file, idle_timeout_s=0.25)
    try:
        assert json.loads(proc2.stdout.readline())["event"] == "ready"
        idle_line = proc2.stdout.readline()
        assert json.loads(idle_line)["event"] == "idle_recycle"
        assert proc2.wait(timeout=5) == 0
    finally:
        server.shutdown()
        if proc2.poll() is None:
            proc2.kill()


# ---------------------------------------------------------------------------
# 3. Sensitive-Read Blocking, Malformed Requests & Unexpected Parameters
# ---------------------------------------------------------------------------


def test_sensitive_read_routes_blocked_fail_closed_on_host_and_worker() -> None:
    sensitive_routes = [r for r in ROUTES if not r.mutating and r.name not in SAFE_READ_ONLY_OBSERVATION_ROUTES]
    assert len(sensitive_routes) == 21
    # Confirm high-risk read routes are in the blocked sensitive set
    blocked_names = {r.name for r in sensitive_routes}
    for must_block in (
        "terminal.file_read",
        "terminal.file_exists",
        "terminal.file_is_directory",
        "terminal.operation_output",
        "terminal.working_directory_get",
        "browser.clipboard_get",
        "browser.page_content",
        "browser.current_state",
        "computer.input_config",
    ):
        assert must_block in blocked_names

    worker_src = build_sandbox_worker_script(read_only_only=True, allow_sensitive_reads=False)
    ns: dict[str, Any] = {}
    exec(compile(worker_src, "<worker>", "exec"), ns)

    for r in sensitive_routes:
        concrete = r.path.replace("{session_id}", "s1").replace("{operation_id}", "op1")
        with pytest.raises(CompanionReadOnlyPolicyError) as exc_info:
            match_route(r.service, r.method, concrete, read_only_only=True, allow_sensitive_reads=False)
        assert exc_info.value.code == "sensitive_read_forbidden"
        assert ns["_match_route"](r.service, r.method, concrete)[1] == "unknown_route_or_forbidden"


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -5.0, 601.0, float("nan"), float("inf")],
)
def test_malformed_timeouts_rejected(bad_timeout: float) -> None:
    route = match_route("computer", "GET", "/health/live")
    with pytest.raises(CompanionRouteError) as exc_info:
        validate_call_parameters(route, timeout_s=bad_timeout)
    assert exc_info.value.code == "invalid_timeout"


def test_unexpected_or_malformed_query_params_rejected() -> None:
    r_live = match_route("computer", "GET", "/health/live")
    with pytest.raises(CompanionRouteError) as e1:
        validate_call_parameters(r_live, params={"unexpected": "1"})
    assert e1.value.code == "unexpected_param_key"

    r_win = match_route("computer", "GET", "/accessibility/windows")
    with pytest.raises(CompanionRouteError) as e2:
        validate_call_parameters(r_win, params={"query": "ok\r\nInjected: 1"})
    assert e2.value.code == "invalid_param_value"

    with pytest.raises(CompanionRouteError) as e3:
        validate_call_parameters(r_win, params={"query": ["not_scalar"]})  # type: ignore[dict-item]
    assert e3.value.code == "invalid_param_value"

    # Valid params pass cleanly
    validate_call_parameters(r_win, params={"query": "Antigravity", "limit": 15}, timeout_s=15.0)


# ---------------------------------------------------------------------------
# 4. Timeout Recovery & Uncertain Outcome Handling
# ---------------------------------------------------------------------------


def test_real_worker_timeout_recovery_respawns_cleanly(tmp_path: Path) -> None:
    state = _MockControllerState(expected_token="tok_timeout_123456")
    server, base_url = _start_mock_server(state)
    cfg_file, _ = _write_temp_worker_config(tmp_path, base_url, "tok_timeout_123456")

    client = PersistentOpenShellWorkerClient(
        sandbox_name="local-test",
        popen_factory=lambda *a, **kw: _spawn_real_local_worker(cfg_file),
    )
    try:
        # Force server timeout (> worker timeout_s=0.3)
        state.delay_s = 1.0
        with pytest.raises(CompanionTransportError) as exc_info:
            client.call(service="computer", method="GET", path="/health/live", timeout_s=0.3)
        assert exc_info.value.code == "service_timeout"
        assert exc_info.value.uncertain is False

        # Subsequent call recovers cleanly once controller responds normally
        state.delay_s = 0.0
        res = client.call(service="computer", method="GET", path="/health/live", timeout_s=5.0)
        assert res.status_code == 200
    finally:
        client.close()
        server.shutdown()


def test_uncertain_transport_failure_marks_desktop_uncertain_held(tmp_path: Path) -> None:
    class _UncertainFailTransport:
        mode = TransportMode.PERSISTENT_STDIO_WORKER
        is_running = True
        worker_pid = 111
        request_count = 0

        def call(self, **kwargs: Any) -> Any:
            raise CompanionTransportError("simulated_uncertain", "timeout mid-action", uncertain=True)

        def close(self) -> None:
            pass

    class _NoConflictDetector:
        def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe:
            return ExternalCliProbe(sandbox_name, vm_name, sandbox_name, ())

    svc = DesktopCompanionService(
        db_path=tmp_path / "c.sqlite3",
        transport=_UncertainFailTransport(),
        external_cli_detector=_NoConflictDetector(),
    )
    svc.register_device(device_id="win", vm_name="win-desktop", host="192.168.96.1", sandbox_name="noca-smoke-1")
    with pytest.raises(CompanionTransportError):
        svc.observe_windows("win", query="Test")

    # Subsequent calls MUST fail closed because desktop is UNCERTAIN_HELD
    with pytest.raises(CompanionOwnershipConflictError) as exc_info:
        svc.observe_windows("win", query="Test")
    assert exc_info.value.code == "desktop_uncertain_held"


# ---------------------------------------------------------------------------
# 5. Single-Authority Shared Ownership Provider & Workflow Lease Fencing
# ---------------------------------------------------------------------------


def test_single_authority_shared_ownership_provider_and_workflow_session(tmp_path: Path) -> None:
    shared_store = CompanionStateStore(tmp_path / "shared_authority.sqlite3")
    probe_count = 0

    class _CountingDetector:
        def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe:
            nonlocal probe_count
            probe_count += 1
            return ExternalCliProbe(sandbox_name, vm_name, sandbox_name, ())

    class _OkTransport:
        mode = TransportMode.PERSISTENT_STDIO_WORKER
        is_running = True
        worker_pid = 777
        request_count = 0

        def call(self, *, service: str, method: str, path: str, **kwargs: Any) -> Any:
            self.request_count += 1
            r = match_route(service, method, path)
            from orbi.desktop_companion import ControllerCallResult

            body = {"ok": True, "data": {"roots": []}} if "windows" in path else {"ok": True, "data": {}}
            return ControllerCallResult(r, 200, 5.0, 7.0, 20, body)

        def close(self) -> None:
            pass

    svc = DesktopCompanionService(
        db_path=tmp_path / "local_audit_only.sqlite3",
        ownership_provider=shared_store,
        transport=_OkTransport(),
        external_cli_detector=_CountingDetector(),
    )
    assert svc.ownership_authority_mode == OwnershipAuthorityMode.SHARED_EXTERNAL_PROVIDER
    dev = svc.register_device(device_id="win", vm_name="win-desktop", host="192.168.96.1", sandbox_name="noca-smoke-1")

    with svc.workflow_session("win", lease_ttl_s=30.0) as wf:
        # Shared authority holds ACTIVE lock; local audit DB does NOT hold competing lock
        assert shared_store.get_ownership_status(dev.canonical_target) == OwnershipStatus.ACTIVE
        wf.observe_windows(query="A")
        wf.observe_windows(query="B")
        wf.observe_windows(query="C")
        # External CLI probe ran ONCE at workflow lease acquisition (not 3x!)
        assert probe_count == 1

        # If shared authority releases/supersedes lease mid-workflow, next sub-call fails fenced!
        shared_store.release_lease(wf.lease)
        with pytest.raises(CompanionOwnershipFencedError):
            wf.observe_windows(query="D")

    assert shared_store.get_ownership_status(dev.canonical_target) == OwnershipStatus.FREE


# ---------------------------------------------------------------------------
# 6. Lite Fallback Safety: Never Targets Regular Sandbox, Never Bypasses Ownership
# ---------------------------------------------------------------------------


def test_lite_fallback_rejects_regular_sandbox_and_enforces_ownership(tmp_path: Path) -> None:
    # Direct constructor fails closed on non-lite sandbox
    with pytest.raises(CompanionTransportError) as e1:
        OuterLiteCliFallbackClient(sandbox_name="noca-smoke-1", sandbox_interface="regular")
    assert e1.value.code == "lite_fallback_requires_lite_sandbox"

    # Service configured for OUTER_LITE_CLI rejects regular-sandbox device fail-closed
    svc_reg = DesktopCompanionService(
        db_path=tmp_path / "reg.sqlite3",
        transport_mode=TransportMode.OUTER_LITE_CLI,
        check_external_cli=False,
    )
    svc_reg.register_device(
        device_id="win-reg",
        vm_name="win-desktop",
        host="192.168.96.1",
        sandbox_name="noca-smoke-1",
        sandbox_interface="regular",
    )
    with pytest.raises(CompanionTransportError) as e2:
        svc_reg.observe_windows("win-reg", query="Antigravity")
    assert e2.value.code == "lite_fallback_requires_lite_sandbox"

    # Lite fallback on a genuine `lite` sandbox STILL enforces external CLI & ownership!
    class _ConflictDetector:
        def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe:
            return ExternalCliProbe(sandbox_name, vm_name, "noca-smoke-1", (), "vm_win-desktop_linked_to_other_sandbox:noca-smoke-1")

    called = False

    def _fake_run(*a: Any, **kw: Any) -> Any:
        nonlocal called
        called = True
        raise AssertionError("Fallback CLI must not run when ownership/conflict check fails")

    lite_client = OuterLiteCliFallbackClient(
        sandbox_name="noca-lite-bench-1",
        sandbox_interface="lite",
        run_factory=_fake_run,
    )
    svc_lite = DesktopCompanionService(
        db_path=tmp_path / "lite.sqlite3",
        transport=lite_client,
        external_cli_detector=_ConflictDetector(),
    )
    svc_lite.register_device(
        device_id="win-lite",
        vm_name="win-desktop",
        host="192.168.96.1",
        sandbox_name="noca-lite-bench-1",
        sandbox_interface="lite",
    )
    with pytest.raises(CompanionExternalCliConflictError):
        svc_lite.observe_windows("win-lite", query="Antigravity")
    assert called is False
