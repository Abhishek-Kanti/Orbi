"""Host-side transports for the standalone Phabric Desktop Companion service.

Provides:
1. `PersistentOpenShellWorkerClient` (Primary): long-lived bidirectional NDJSON stdio worker
   over supported `openshell sandbox exec --no-tty --no-login-shell --timeout 0` (2.3 s spawn,
   2–5 ms IPC, ~3.0 s 5-step observation).
2. `OuterLiteCliFallbackClient` (Documented Fallback): per-call `noca task send` / `noca task view`
   on an `interface: lite` sandbox.
3. `ExternalNocaCliDetector`: cooperative read-only check against `noca vm list` and
   `noca task list` to detect active standalone native `noca` CLI usage before taking ownership.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import threading
import time
from typing import Any, Protocol

from .errors import CompanionTransportError
from .models import ControllerCallResult, ExternalCliProbe, RouteSpec, TransportMode
from .ownership import CompanionShutdownFence
from .routes import match_route, validate_call_parameters
from .worker_script import build_sandbox_worker_script


class DeterministicTransportPort(Protocol):
    """Narrow transport contract shared by persistent worker, Lite CLI fallback, and test fakes."""

    @property
    def mode(self) -> TransportMode: ...

    @property
    def is_running(self) -> bool: ...

    @property
    def worker_pid(self) -> int | None: ...

    @property
    def request_count(self) -> int: ...

    def call(
        self,
        *,
        service: str,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        body: Any = None,
        timeout_s: float = 30.0,
    ) -> ControllerCallResult: ...

    def close(self) -> None: ...


class ExternalCliDetectorPort(Protocol):
    """Cooperative read-only conflict detector for standalone native `noca` CLI."""

    def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe: ...


def _build_wsl_or_native_argv(
    linux_argv: list[str],
    *,
    wsl_distro: str | None = None,
) -> list[str]:
    """Build subprocess argv for native Linux or Windows -> WSL2 execution."""
    if platform.system().lower() == "windows":
        distro = wsl_distro or "Ubuntu-24.04"
        # Ensure ~/.local/bin is on PATH inside WSL without shell-quoting hazards.
        return [
            "wsl.exe",
            "-d",
            distro,
            "--",
            "env",
            "PATH=/home/abhishek_kanti/.local/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            *linux_argv,
        ]
    return linux_argv


class ExternalNocaCliDetector:
    """Checks `noca vm list` and `noca task list` read-only in ONE subprocess invocation.

    Explicitly cooperative (point-in-time read): detects active standalone native `noca`
    CLI tasks or unexpected VM links before workflow lease acquisition, without claiming
    enforceable exclusion over an out-of-band operator running `noca` directly afterward.
    """

    def __init__(self, *, wsl_distro: str | None = None, timeout_s: float = 15.0) -> None:
        self._wsl_distro = wsl_distro
        self._timeout_s = timeout_s

    def probe(self, *, sandbox_name: str, vm_name: str) -> ExternalCliProbe:
        linked_sandbox: str | None = None
        active_tasks: list[str] = []

        # Combine both read-only probes into ONE WSL invocation (avoids 2x wsl.exe startup).
        py_probe = (
            "import json, subprocess, sys; "
            "sbx, vm = sys.argv[1], sys.argv[2]; "
            "p1 = subprocess.run(['noca', 'vm', 'list', '-o', 'json'], capture_output=True, text=True); "
            "p2 = subprocess.run(['noca', 'task', 'list', sbx], capture_output=True, text=True); "
            "print(json.dumps({'vm_rc': p1.returncode, 'vm_out': p1.stdout, 'tl_rc': p2.returncode, 'tl_out': p2.stdout}))"
        )
        cmd = _build_wsl_or_native_argv(["python3", "-c", py_probe, sandbox_name, vm_name], wsl_distro=self._wsl_distro)
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=self._timeout_s)
        except Exception as exc:
            return ExternalCliProbe(
                sandbox_name=sandbox_name,
                vm_name=vm_name,
                linked_sandbox_on_vm=None,
                active_task_ids=(),
                conflict_reason=f"external_cli_probe_failed:{type(exc).__name__}",
            )
        if proc.returncode != 0 or not proc.stdout.strip():
            return ExternalCliProbe(
                sandbox_name=sandbox_name,
                vm_name=vm_name,
                linked_sandbox_on_vm=None,
                active_task_ids=(),
                conflict_reason=f"external_cli_probe_rc_{proc.returncode}",
            )
        try:
            bundle = json.loads(proc.stdout)
        except ValueError:
            return ExternalCliProbe(
                sandbox_name=sandbox_name,
                vm_name=vm_name,
                linked_sandbox_on_vm=None,
                active_task_ids=(),
                conflict_reason="external_cli_probe_invalid_json",
            )

        if bundle.get("vm_rc") != 0:
            return ExternalCliProbe(
                sandbox_name=sandbox_name,
                vm_name=vm_name,
                linked_sandbox_on_vm=None,
                active_task_ids=(),
                conflict_reason=f"vm_list_rc_{bundle.get('vm_rc')}",
            )
        vm_out = str(bundle.get("vm_out") or "")
        try:
            vm_data = json.loads(vm_out)
            vms = vm_data if isinstance(vm_data, list) else (vm_data.get("vms") or vm_data.get("byovm") or [])
            for item in vms:
                if isinstance(item, dict) and item.get("name") == vm_name:
                    linked_sandbox = item.get("linked_sandbox") or item.get("sandbox")
        except ValueError:
            for line in vm_out.splitlines():
                parts = line.split()
                if parts and parts[0] == vm_name and len(parts) >= 5:
                    linked_sandbox = parts[-2] if parts[-2] != "ready" else None

        if linked_sandbox is not None and linked_sandbox != sandbox_name:
            return ExternalCliProbe(
                sandbox_name=sandbox_name,
                vm_name=vm_name,
                linked_sandbox_on_vm=linked_sandbox,
                active_task_ids=(),
                conflict_reason=f"vm_{vm_name}_linked_to_other_sandbox:{linked_sandbox}",
            )

        tl_out = str(bundle.get("tl_out") or "")
        if bundle.get("tl_rc") == 0 and tl_out.strip().startswith("{"):
            try:
                tasks = json.loads(tl_out).get("tasks") or []
                for t in tasks:
                    if t.get("state") in ("starting", "running", "awaiting_feedback", "paused"):
                        active_tasks.append(str(t.get("task_id")))
            except ValueError:
                pass

        reason = (
            f"active_external_noca_tasks:{','.join(active_tasks)}"
            if active_tasks
            else None
        )
        return ExternalCliProbe(
            sandbox_name=sandbox_name,
            vm_name=vm_name,
            linked_sandbox_on_vm=linked_sandbox,
            active_task_ids=tuple(active_tasks),
            conflict_reason=reason,
        )


class PersistentOpenShellWorkerClient:
    """Manages one long-lived read-only NDJSON stdio worker inside an OpenShell sandbox."""

    def __init__(
        self,
        *,
        sandbox_name: str,
        gateway_name: str = "noca-db539f9c3841",
        gateway_endpoint: str = "https://127.0.0.1:8080",
        workspace: str = "default",
        wsl_distro: str | None = None,
        shutdown_fence: CompanionShutdownFence | None = None,
        read_only_only: bool = True,
        max_requests: int = 500,
        idle_timeout_s: float = 600.0,
        spawn_timeout_s: float = 20.0,
        popen_factory: Any = None,
    ) -> None:
        self._sandbox_name = sandbox_name
        self._gateway_name = gateway_name
        self._gateway_endpoint = gateway_endpoint
        self._workspace = workspace
        self._wsl_distro = wsl_distro
        self._fence = shutdown_fence or CompanionShutdownFence()
        self._read_only_only = read_only_only
        self._max_requests = max_requests
        self._idle_timeout_s = idle_timeout_s
        self._spawn_timeout_s = spawn_timeout_s
        self._popen_factory = popen_factory or subprocess.Popen

        self._lock = threading.Lock()
        self._proc: subprocess.Popen[str] | None = None
        self._worker_pid: int | None = None
        self._req_id = 0
        self._handled = 0

    @property
    def mode(self) -> TransportMode:
        return TransportMode.PERSISTENT_STDIO_WORKER

    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    @property
    def worker_pid(self) -> int | None:
        with self._lock:
            return self._worker_pid if (self._proc is not None and self._proc.poll() is None) else None

    @property
    def request_count(self) -> int:
        with self._lock:
            return self._handled

    def _spawn_argv(self) -> list[str]:
        script = build_sandbox_worker_script(
            read_only_only=self._read_only_only,
            max_requests=self._max_requests,
            idle_timeout_s=self._idle_timeout_s,
        )
        openshell_argv = [
            "openshell",
            "--gateway",
            self._gateway_name,
            "--gateway-endpoint",
            self._gateway_endpoint,
            "--workspace",
            self._workspace,
            "sandbox",
            "exec",
            "--name",
            self._sandbox_name,
            "--no-tty",
            "--no-login-shell",
            "--timeout",
            "0",
            "--",
            "python3",
            "-u",
            "-c",
            script,
        ]
        return _build_wsl_or_native_argv(openshell_argv, wsl_distro=self._wsl_distro)

    def _readline_with_timeout(self, stream: Any, timeout_s: float) -> str:
        result: list[str] = []
        err: list[BaseException] = []

        def _reader() -> None:
            try:
                result.append(stream.readline())
            except BaseException as exc:  # pragma: no cover - defensive
                err.append(exc)

        t = threading.Thread(target=_reader, daemon=True)
        t.start()
        t.join(timeout_s)
        if t.is_alive():
            raise TimeoutError(f"Timed out reading worker stdout after {timeout_s}s")
        if err:
            raise err[0]
        return result[0] if result else ""

    def _ensure_started_locked(self) -> None:
        self._fence.check_open()
        if self._proc is not None and self._proc.poll() is None:
            return
        self._kill_locked()
        argv = self._spawn_argv()
        proc = self._popen_factory(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=os.environ.copy(),
        )
        try:
            line = self._readline_with_timeout(proc.stdout, self._spawn_timeout_s)
        except TimeoutError:
            proc.kill()
            proc.wait(timeout=5)
            raise CompanionTransportError(
                "worker_spawn_timeout",
                f"Persistent worker in {self._sandbox_name} did not report ready within {self._spawn_timeout_s}s",
                retryable=True,
            )
        if not line:
            stderr_tail = ""
            try:
                stderr_tail = (proc.stderr.read() or "")[:300]
            except Exception:
                pass
            proc.wait(timeout=5)
            raise CompanionTransportError(
                "worker_spawn_failed",
                f"Persistent worker exited before ready (rc={proc.returncode}): {stderr_tail}",
            )
        try:
            msg = json.loads(line)
        except ValueError as exc:
            proc.kill()
            proc.wait(timeout=5)
            raise CompanionTransportError("worker_protocol_error", f"Malformed ready frame: {line[:120]}") from exc
        if msg.get("event") != "ready":
            proc.kill()
            proc.wait(timeout=5)
            raise CompanionTransportError(
                msg.get("error_code") or "worker_startup_error",
                f"Worker failed startup self-check: {msg}",
            )
        self._proc = proc
        self._worker_pid = msg.get("pid")
        self._handled = 0

    def _kill_locked(self) -> None:
        if self._proc is None:
            return
        proc = self._proc
        self._proc = None
        self._worker_pid = None
        try:
            if proc.stdin and not proc.stdin.closed:
                proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=3)
            except Exception:
                pass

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
        route: RouteSpec = match_route(service, method, path, read_only_only=self._read_only_only)
        validate_call_parameters(route, params=params, timeout_s=timeout_s)
        with self._lock:
            self._fence.check_open()
            t0 = time.perf_counter()
            self._ensure_started_locked()
            assert self._proc is not None and self._proc.stdin is not None and self._proc.stdout is not None
            self._req_id += 1
            rid = self._req_id
            frame = {
                "id": rid,
                "service": route.service,
                "method": route.method,
                "path": path,
                "params": params,
                "body": body,
                "timeout_s": timeout_s,
            }
            try:
                self._proc.stdin.write(json.dumps(frame, separators=(",", ":")) + "\n")
                self._proc.stdin.flush()
                raw_line = self._readline_with_timeout(self._proc.stdout, timeout_s + 5.0)
            except TimeoutError:
                self._kill_locked()
                raise CompanionTransportError(
                    "worker_rpc_timeout",
                    f"Persistent worker timed out on {route.name}",
                    retryable=not route.mutating,
                    uncertain=route.mutating,
                )
            except OSError as exc:
                self._kill_locked()
                raise CompanionTransportError(
                    "worker_pipe_broken",
                    f"Persistent worker pipe failed on {route.name}: {exc}",
                    retryable=not route.mutating,
                    uncertain=route.mutating,
                ) from exc

            wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            if not raw_line:
                self._kill_locked()
                raise CompanionTransportError(
                    "worker_eof",
                    f"Persistent worker closed stdout unexpectedly during {route.name}",
                    retryable=not route.mutating,
                    uncertain=route.mutating,
                )
            try:
                resp = json.loads(raw_line)
            except ValueError as exc:
                self._kill_locked()
                raise CompanionTransportError(
                    "worker_protocol_error",
                    f"Malformed response JSON from worker: {raw_line[:160]}",
                    uncertain=route.mutating,
                ) from exc

            if resp.get("id") != rid:
                self._kill_locked()
                raise CompanionTransportError(
                    "worker_protocol_desync",
                    f"Expected response id={rid}, got {resp.get('id')}",
                    uncertain=route.mutating,
                )

            if not resp.get("ok"):
                err_code = str(resp.get("error_code") or "worker_error")
                raise CompanionTransportError(
                    err_code,
                    f"Worker rejected/failed {route.name}: {err_code}",
                    retryable=(err_code in ("service_timeout", "service_transport_error") and not route.mutating),
                    uncertain=bool(resp.get("uncertain", route.mutating)),
                )

            self._handled += 1
            if resp.get("recycle_recommended"):
                self._kill_locked()

            return ControllerCallResult(
                route=route,
                status_code=int(resp["status_code"]),
                ctrl_ms=float(resp.get("ctrl_ms") or 0.0),
                wall_ms=wall_ms,
                raw_bytes=int(resp.get("raw_bytes") or 0),
                body=resp.get("body"),
                headers=dict(resp.get("headers") or {}),
                transport=TransportMode.PERSISTENT_STDIO_WORKER,
            )

    def close(self) -> None:
        with self._lock:
            if self._proc is None or self._proc.poll() is not None:
                self._kill_locked()
                return
            try:
                if self._proc.stdin and not self._proc.stdin.closed:
                    self._req_id += 1
                    self._proc.stdin.write(json.dumps({"id": self._req_id, "op": "shutdown"}) + "\n")
                    self._proc.stdin.flush()
                    self._readline_with_timeout(self._proc.stdout, 3.0)
            except Exception:
                pass
            finally:
                self._kill_locked()


class OuterLiteCliFallbackClient:
    """Documented fallback transport invoking outer `noca task send` on an `interface: lite` sandbox.

    Fails closed if pointed at a `regular` sandbox — never silently attempts unsupported
    Lite CLI operations against a harness sandbox.
    """

    def __init__(
        self,
        *,
        sandbox_name: str,
        sandbox_interface: str = "lite",
        wsl_distro: str | None = None,
        shutdown_fence: CompanionShutdownFence | None = None,
        read_only_only: bool = True,
        run_factory: Any = None,
    ) -> None:
        if sandbox_interface != "lite":
            raise CompanionTransportError(
                "lite_fallback_requires_lite_sandbox",
                f"OuterLiteCliFallbackClient requires sandbox_interface='lite', got {sandbox_interface!r} for {sandbox_name!r}",
            )
        self._sandbox_name = sandbox_name
        self._sandbox_interface = sandbox_interface
        self._wsl_distro = wsl_distro
        self._fence = shutdown_fence or CompanionShutdownFence()
        self._read_only_only = read_only_only
        self._run_factory = run_factory or subprocess.run
        self._handled = 0

    @property
    def mode(self) -> TransportMode:
        return TransportMode.OUTER_LITE_CLI

    @property
    def is_running(self) -> bool:
        return False

    @property
    def worker_pid(self) -> int | None:
        return None

    @property
    def request_count(self) -> int:
        return self._handled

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
        self._fence.check_open()
        if self._sandbox_interface != "lite":
            raise CompanionTransportError(
                "lite_fallback_requires_lite_sandbox",
                f"Refusing Lite CLI call against non-lite sandbox {self._sandbox_name!r}",
            )
        route = match_route(service, method, path, read_only_only=self._read_only_only)
        validate_call_parameters(route, params=params, timeout_s=timeout_s)
        linux_argv = [
            "noca",
            "task",
            "send",
            self._sandbox_name,
            "--service",
            route.service,
            "--method",
            route.method,
            "--path",
            path,
            "--timeout",
            str(max(1, int(timeout_s))),
            "-o",
            "json",
        ]
        for k, v in (params or {}).items():
            linux_argv.extend(["--param", f"{k}={v}"])
        if body is not None:
            linux_argv.extend(["--json", json.dumps(body)])
        argv = _build_wsl_or_native_argv(linux_argv, wsl_distro=self._wsl_distro)

        t0 = time.perf_counter()
        try:
            proc = self._run_factory(argv, capture_output=True, text=True, timeout=timeout_s + 15.0)
        except subprocess.TimeoutExpired as exc:
            raise CompanionTransportError(
                "lite_cli_timeout",
                f"Outer Lite CLI timed out on {route.name}",
                uncertain=route.mutating,
            ) from exc
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        if proc.returncode != 0:
            raise CompanionTransportError(
                f"lite_cli_rc_{proc.returncode}",
                f"Outer Lite CLI failed on {route.name}: {proc.stderr.strip()[:240]}",
                uncertain=route.mutating,
            )
        try:
            parsed = json.loads(proc.stdout)
        except ValueError as exc:
            raise CompanionTransportError(
                "lite_cli_invalid_json",
                f"Malformed outer Lite CLI JSON output: {proc.stdout[:160]}",
            ) from exc
        self._handled += 1
        return ControllerCallResult(
            route=route,
            status_code=int(parsed["status_code"]),
            ctrl_ms=0.0,
            wall_ms=wall_ms,
            raw_bytes=len(proc.stdout.encode("utf-8")),
            body=parsed.get("body"),
            headers=dict(parsed.get("headers") or {}),
            transport=TransportMode.OUTER_LITE_CLI,
        )

    def close(self) -> None:
        return None
