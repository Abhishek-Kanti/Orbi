"""MOD-19: Transport abstraction for NOCA CLI communication and deterministic fake testing."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Protocol
from uuid import uuid4

from orbi.modules.mod19_noca.errors import (
    NocaCancelledError,
    NocaDisabledError,
    NocaEmergencyArgvRejectedError,
    NocaProcessError,
    NocaTimeoutError,
    NocaTransportError,
)
from orbi.modules.mod19_noca.models import NocaCliResult, TransportSource

_EMERGENCY_SANDBOX_RE = re.compile(r"\A[a-z0-9](?:[-a-z0-9]{0,17}[a-z0-9])?\Z")
_EMERGENCY_ID_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_EMERGENCY_VM_NAME_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_EMERGENCY_AFTER_RE = re.compile(r"\A(?:0|[1-9][0-9]{0,9})\Z")
_EMERGENCY_LIMIT_RE = re.compile(r"\A[1-9][0-9]{0,3}\Z")
_EMERGENCY_MAX_AFTER = 2_147_483_647  # 2^31 - 1
_EMERGENCY_MAX_LIMIT = 1000
_FORBIDDEN_SHELL_CHARS = frozenset(";&|`$<>(){}[]*?~'\"!#=")
_ALLOWED_CLI_BASENAMES = frozenset({"noca", "noca.exe"})
_WSL_DISTRO_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_SECRET_REDACTION_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1<REDACTED>"),
    (re.compile(r"\b(?:sk|nvapi|ghp|gho|AIza)[A-Za-z0-9._-]{12,}"), "<REDACTED>"),
    (
        re.compile(
            r"(?i)\b([A-Z0-9_]*(?:API_KEY|SECRET|TOKEN|PASSWORD|PASSWD)[A-Z0-9_]*\s*[=:]\s*)([^\s'\",;]+)"
        ),
        r"\1<REDACTED>",
    ),
)

# Fixed literal Linux reaper script run inside WSL2 with argv[1] = invocation_token (no shell interpolation).
# Scans /proc/<pid>/environ for ORBI_NOCA_INVOCATION_ID=<token>, sends SIGTERM then SIGKILL to survivors,
# and emits compact JSON telemetry to stdout.
_WSL_LINUX_REAPER_SCRIPT = (
    "import json,os,signal,sys,time;"
    "tok=sys.argv[1];"
    "needle=('ORBI_NOCA_INVOCATION_ID='+tok).encode();"
    "me=os.getpid();"
    "find=lambda:[int(p) for p in os.listdir('/proc') if p.isdigit() and int(p)!=me and "
    "(lambda b: needle in b)(open(f'/proc/{p}/environ','rb').read() if os.access(f'/proc/{p}/environ',os.R_OK) else b'')];"
    "pids=[];"
    "\ntry:\n"
    " for p in os.listdir('/proc'):\n"
    "  if not p.isdigit() or int(p)==me: continue\n"
    "  try:\n"
    "   if needle in open(f'/proc/{p}/environ','rb').read(): pids.append(int(p))\n"
    "  except OSError: pass\n"
    " for pid in pids:\n"
    "  try: os.kill(pid,signal.SIGTERM)\n"
    "  except OSError: pass\n"
    " if pids: time.sleep(0.25)\n"
    " surv=[]\n"
    " for pid in pids:\n"
    "  try:\n"
    "   if needle in open(f'/proc/{pid}/environ','rb').read():\n"
    "    os.kill(pid,signal.SIGKILL); surv.append(pid)\n"
    "  except OSError: pass\n"
    " if surv: time.sleep(0.1)\n"
    " rem=[]\n"
    " for pid in pids:\n"
    "  try:\n"
    "   if needle in open(f'/proc/{pid}/environ','rb').read(): rem.append(pid)\n"
    "  except OSError: pass\n"
    " print(json.dumps({'matched':pids,'sigkilled':surv,'remaining':rem}))\n"
    "except Exception as e:\n"
    " print(json.dumps({'error':str(e)}))\n"
)


def redact_noca_secrets(text: str) -> str:
    """Redact credential/token patterns from CLI diagnostics and error strings."""
    if not text:
        return text
    cleaned = text
    for pat, repl in _SECRET_REDACTION_PATTERNS:
        cleaned = pat.sub(repl, cleaned)
    return cleaned


def validate_wsl_distro(distro: str | None) -> str | None:
    """Validate optional WSL2 distribution name against strict identifier rules."""
    if distro is None:
        return None
    cleaned = distro.strip()
    if not cleaned:
        return None
    if cleaned.startswith("-") or not _WSL_DISTRO_RE.match(cleaned):
        raise ValueError(
            "wsl_distro must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ without shell metacharacters"
        )
    return cleaned


def _reject_emergency_argv(reason: str) -> None:
    raise NocaEmergencyArgvRejectedError(f"Emergency-control argv rejected: {reason}")


def _validate_token_characters(token: str, *, allow_path_chars: bool = False) -> None:
    if not token:
        _reject_emergency_argv("empty token")
    for ch in token:
        code = ord(ch)
        if code < 32 or code == 127 or ch.isspace():
            _reject_emergency_argv("control or whitespace character in token")
        if ch in _FORBIDDEN_SHELL_CHARS:
            _reject_emergency_argv("forbidden shell metacharacter or '=' in token")
        if not allow_path_chars and ch in ("/", "\\", ":"):
            _reject_emergency_argv("forbidden path separator or colon in argument token")


def _validate_cli_binary(binary: str) -> None:
    _validate_token_characters(binary, allow_path_chars=True)
    if binary.startswith("-"):
        _reject_emergency_argv("CLI binary must not start with '-'")
    segments = [seg for seg in re.split(r"[/\\]", binary) if seg]
    if not segments or any(seg == ".." for seg in segments):
        _reject_emergency_argv("CLI binary path traversal is prohibited")
    basename = segments[-1].lower()
    if basename not in _ALLOWED_CLI_BASENAMES:
        _reject_emergency_argv(f"CLI binary basename must be 'noca' or 'noca.exe', got {basename!r}")


def _validate_sandbox_token(token: str) -> None:
    if token.startswith("-") or not _EMERGENCY_SANDBOX_RE.match(token):
        _reject_emergency_argv("invalid sandbox identifier")


def _validate_id_token(token: str, label: str) -> None:
    if token.startswith("-") or not _EMERGENCY_ID_RE.match(token):
        _reject_emergency_argv(f"invalid {label} identifier")


def _validate_vm_name_token(token: str) -> None:
    if token.startswith("-") or not _EMERGENCY_VM_NAME_RE.match(token):
        _reject_emergency_argv("invalid vm_name identifier")


def validate_emergency_control_argv(argv: Sequence[str]) -> tuple[str, ...]:
    """Enforce the centralized closed 8-shape emergency-control argv grammar (v7.2 §4.2).

    Permitted shapes ONLY:
      1. ``<cli> task stop <sandbox> --task-id <task_id>``
      2. ``<cli> task status <sandbox> --task-id <task_id>``
      3. ``<cli> task result <sandbox> --task-id <task_id>``
      4. ``<cli> task list <sandbox>``
      5. ``<cli> task events <sandbox> --task-id <task_id> [--after <0..2^31-1>] [--limit <1..1000>]``
      6. ``<cli> task feedback list <sandbox> --task-id <task_id>``
      7. ``<cli> task feedback show <sandbox> --task-id <task_id> --request-id <req_id>``
      8. ``<cli> vm services status <vm_name> -o json``
    """
    if isinstance(argv, (str, bytes, bytearray)) or not isinstance(argv, Sequence):
        _reject_emergency_argv("argv must be a sequence of string tokens")
    if len(argv) < 4:
        _reject_emergency_argv("command has too few tokens for any permitted emergency shape")

    tokens_list: list[str] = []
    for idx, item in enumerate(argv):
        if type(item) is not str:
            _reject_emergency_argv(f"token at index {idx} must be str")
        if idx == 0:
            _validate_cli_binary(item)
        else:
            _validate_token_characters(item, allow_path_chars=False)
        tokens_list.append(item)

    tokens = tuple(tokens_list)
    n = len(tokens)
    sub = tokens[1]

    if sub == "task":
        action = tokens[2]
        # Shapes 1, 2, 3: stop | status | result
        if action in ("stop", "status", "result"):
            if n != 6 or tokens[4] != "--task-id":
                _reject_emergency_argv(f"invalid token layout for 'task {action}'")
            _validate_sandbox_token(tokens[3])
            _validate_id_token(tokens[5], "task_id")
            return tokens

        # Shape 4: task list <sandbox>
        if action == "list":
            if n != 4:
                _reject_emergency_argv("invalid token layout for 'task list'")
            _validate_sandbox_token(tokens[3])
            return tokens

        # Shape 5: task events <sandbox> --task-id <task_id> [--after <n>] [--limit <n>]
        if action == "events":
            if n not in (6, 8, 10) or tokens[4] != "--task-id":
                _reject_emergency_argv("invalid token layout for 'task events'")
            _validate_sandbox_token(tokens[3])
            _validate_id_token(tokens[5], "task_id")
            seen_flags: set[str] = set()
            for idx in range(6, n, 2):
                flag = tokens[idx]
                val = tokens[idx + 1]
                if flag in seen_flags:
                    _reject_emergency_argv(f"duplicate flag {flag!r} in 'task events'")
                if flag == "--after":
                    if not _EMERGENCY_AFTER_RE.match(val):
                        _reject_emergency_argv("invalid integer for '--after'")
                    after_int = int(val)
                    if after_int < 0 or after_int > _EMERGENCY_MAX_AFTER:
                        _reject_emergency_argv("'--after' out of permitted range 0..2^31-1")
                    seen_flags.add(flag)
                elif flag == "--limit":
                    if not _EMERGENCY_LIMIT_RE.match(val):
                        _reject_emergency_argv("invalid integer for '--limit'")
                    limit_int = int(val)
                    if limit_int < 1 or limit_int > _EMERGENCY_MAX_LIMIT:
                        _reject_emergency_argv("'--limit' out of permitted range 1..1000")
                    seen_flags.add(flag)
                else:
                    _reject_emergency_argv(f"unsupported flag {flag!r} in 'task events'")
            return tokens

        # Shapes 6 & 7: task feedback list | show
        if action == "feedback":
            if n < 7:
                _reject_emergency_argv("invalid token layout for 'task feedback'")
            fb_op = tokens[3]
            if fb_op == "list":
                if n != 7 or tokens[5] != "--task-id":
                    _reject_emergency_argv("invalid token layout for 'task feedback list'")
                _validate_sandbox_token(tokens[4])
                _validate_id_token(tokens[6], "task_id")
                return tokens
            if fb_op == "show":
                if n != 9 or tokens[5] != "--task-id" or tokens[7] != "--request-id":
                    _reject_emergency_argv("invalid token layout for 'task feedback show'")
                _validate_sandbox_token(tokens[4])
                _validate_id_token(tokens[6], "task_id")
                _validate_id_token(tokens[8], "request_id")
                return tokens
            _reject_emergency_argv(f"unsupported feedback subcommand {fb_op!r}")

        _reject_emergency_argv(f"unsupported task subcommand {action!r} in emergency-control mode")

    # Shape 8: vm services status <vm_name> -o json
    if sub == "vm":
        if (
            n != 7
            or tokens[2] != "services"
            or tokens[3] != "status"
            or tokens[5] != "-o"
            or tokens[6] != "json"
        ):
            _reject_emergency_argv("invalid token layout for 'vm services status'")
        _validate_vm_name_token(tokens[4])
        return tokens

    _reject_emergency_argv(f"unsupported top-level subcommand {sub!r} in emergency-control mode")
    raise AssertionError("unreachable")  # pragma: no cover


def validate_readonly_diagnostic_argv(argv: Sequence[str]) -> tuple[str, ...]:
    """Enforce strictly read-only, non-mutating P3-0D NOCA CLI diagnostic shapes.

    Permitted read-only shapes ONLY (zero mutating/task-launch/stop/respond commands):
      1. ``<cli> version``
      2. ``<cli> gateway status [-o json]``
      3. ``<cli> router status [-o json]``
      4. ``<cli> sandbox list [-o json]``
      5. ``<cli> vm list [-o json]``
      6. ``<cli> vm services status <vm_name> -o json``
      7. ``<cli> task list <sandbox>``
      8. ``<cli> task status <sandbox> --task-id <task_id>``
      9. ``<cli> task feedback list <sandbox> --task-id <task_id>``
     10. ``<cli> task feedback show <sandbox> --task-id <task_id> --request-id <req_id>``
    """
    if isinstance(argv, (str, bytes, bytearray)) or not isinstance(argv, Sequence):
        _reject_emergency_argv("argv must be a sequence of string tokens")
    if len(argv) < 2:
        _reject_emergency_argv("command has too few tokens for any read-only diagnostic shape")

    tokens_list: list[str] = []
    for idx, item in enumerate(argv):
        if type(item) is not str:
            _reject_emergency_argv(f"token at index {idx} must be str")
        if idx == 0:
            _validate_cli_binary(item)
        else:
            _validate_token_characters(item, allow_path_chars=False)
        tokens_list.append(item)

    tokens = tuple(tokens_list)
    n = len(tokens)
    sub = tokens[1]

    if sub == "version" and n == 2:
        return tokens
    if sub in ("gateway", "router") and n in (3, 5) and tokens[2] == "status":
        if n == 3 or (tokens[3] == "-o" and tokens[4] == "json"):
            return tokens
    if sub in ("sandbox", "vm") and n in (3, 5) and tokens[2] == "list":
        if n == 3 or (tokens[3] == "-o" and tokens[4] == "json"):
            return tokens
    if sub == "vm" and n == 7 and tokens[2:4] == ("services", "status") and tokens[5:7] == ("-o", "json"):
        _validate_vm_name_token(tokens[4])
        return tokens
    if sub == "task" and n >= 4:
        action = tokens[2]
        if action == "list" and n == 4:
            _validate_sandbox_token(tokens[3])
            return tokens
        if action == "status" and n == 6 and tokens[4] == "--task-id":
            _validate_sandbox_token(tokens[3])
            _validate_id_token(tokens[5], "task_id")
            return tokens
        if action == "feedback" and n == 7 and tokens[3] == "list" and tokens[5] == "--task-id":
            _validate_sandbox_token(tokens[4])
            _validate_id_token(tokens[6], "task_id")
            return tokens
        if (
            action == "feedback"
            and n == 9
            and tokens[3] == "show"
            and tokens[5] == "--task-id"
            and tokens[7] == "--request-id"
        ):
            _validate_sandbox_token(tokens[4])
            _validate_id_token(tokens[6], "task_id")
            _validate_id_token(tokens[8], "request_id")
            return tokens

    _reject_emergency_argv(f"command {tokens[1:]!r} is not permitted in read-only diagnostic mode")
    raise AssertionError("unreachable")  # pragma: no cover


class NocaCommandTransport(Protocol):
    """Protocol shared by production CLI subprocess transport and deterministic fakes."""

    @property
    def transport_source(self) -> TransportSource:
        """Identify whether observations came from the real subprocess CLI or an injected fake."""

    def execute(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: float,
        cancel_event: threading.Event | None = None,
    ) -> NocaCliResult:
        """Execute a single CLI command and return raw stdout/stderr/exit_code."""


class SubprocessNocaTransport:
    """Bounded, cancellable subprocess transport with guaranteed process cleanup.

    In Phase 1 and Phase 2, ``allow_live_execution`` defaults to ``False`` so production
    callers cannot accidentally invoke live NOCA new-task execution before explicit enablement.
    When ``allow_live_execution=False`` and ``allow_emergency_control=True``, ONLY the 8 closed
    emergency-control shapes validated by ``validate_emergency_control_argv`` may reach
    ``subprocess.Popen(..., shell=False)``.
    """

    def __init__(
        self,
        *,
        allow_live_execution: bool = False,
        allow_emergency_control: bool = False,
        allow_readonly_diagnostics: bool = False,
        wsl_distro: str | None = None,
        poll_interval_seconds: float = 0.02,
    ) -> None:
        self._allow_live_execution = allow_live_execution
        self._allow_emergency_control = allow_emergency_control
        self._allow_readonly_diagnostics = allow_readonly_diagnostics
        self._wsl_distro = validate_wsl_distro(wsl_distro)
        self._poll_interval_seconds = max(0.005, min(poll_interval_seconds, 0.25))
        self.last_wsl_reap_result: dict[str, Any] | None = None

    @property
    def transport_source(self) -> TransportSource:
        return TransportSource.SUBPROCESS_NOCA_CLI

    @property
    def allow_live_execution(self) -> bool:
        return self._allow_live_execution

    @property
    def allow_emergency_control(self) -> bool:
        return self._allow_emergency_control

    @property
    def allow_readonly_diagnostics(self) -> bool:
        return self._allow_readonly_diagnostics

    @property
    def wsl_distro(self) -> str | None:
        return self._wsl_distro

    def build_command(
        self,
        argv: Sequence[str],
        *,
        invocation_token: str | None = None,
    ) -> list[str]:
        if not argv:
            raise ValueError("argv must not be empty")
        cmd = [str(part) for part in argv]
        if self._wsl_distro is not None:
            if invocation_token is not None:
                return [
                    "wsl.exe",
                    "-d",
                    self._wsl_distro,
                    "--",
                    "/usr/bin/env",
                    f"ORBI_NOCA_INVOCATION_ID={invocation_token}",
                    *cmd,
                ]
            return ["wsl.exe", "-d", self._wsl_distro, "--", *cmd]
        return cmd

    def execute(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: float,
        cancel_event: threading.Event | None = None,
    ) -> NocaCliResult:
        effective_argv: Sequence[str] = argv
        if not self._allow_live_execution:
            if not self._allow_emergency_control and not self._allow_readonly_diagnostics:
                raise NocaDisabledError(
                    "Live NOCA subprocess execution is disabled "
                    "(SubprocessNocaTransport.allow_live_execution=False, "
                    "allow_emergency_control=False, allow_readonly_diagnostics=False)"
                )
            if self._allow_emergency_control and self._allow_readonly_diagnostics:
                try:
                    effective_argv = validate_emergency_control_argv(argv)
                except NocaEmergencyArgvRejectedError:
                    effective_argv = validate_readonly_diagnostic_argv(argv)
            elif self._allow_emergency_control:
                # Enforce closed 8-shape emergency grammar strictly BEFORE Popen
                effective_argv = validate_emergency_control_argv(argv)
            else:
                effective_argv = validate_readonly_diagnostic_argv(argv)
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if cancel_event is not None and cancel_event.is_set():
            raise NocaCancelledError("NOCA CLI invocation cancelled before launch")

        invocation_token = f"orbi-noca-{uuid4().hex}" if self._wsl_distro is not None else None
        cmd = self.build_command(effective_argv, invocation_token=invocation_token)
        started = time.monotonic()
        popen_kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "shell": False,
        }
        if sys.platform != "win32":
            popen_kwargs["start_new_session"] = True
        try:
            proc = subprocess.Popen(cmd, **popen_kwargs)
        except OSError as exc:
            raise NocaProcessError(
                redact_noca_secrets(
                    f"Failed to launch NOCA CLI command {cmd[0]!r}: {type(exc).__name__}: {exc}"
                ),
                exit_code=None,
                stderr=redact_noca_secrets(str(exc)),
                retryable=False,
            ) from exc

        stdout_chunks: list[str] = []
        stderr_chunks: list[str] = []

        def _drain(stream: Any, sink: list[str]) -> None:
            if stream is None:
                return
            try:
                sink.append(stream.read())
            finally:
                try:
                    stream.close()
                except Exception:
                    pass

        out_thread = threading.Thread(target=_drain, args=(proc.stdout, stdout_chunks), daemon=True)
        err_thread = threading.Thread(target=_drain, args=(proc.stderr, stderr_chunks), daemon=True)
        out_thread.start()
        err_thread.start()

        deadline = started + timeout_seconds
        try:
            while True:
                rc = proc.poll()
                if rc is not None:
                    break
                if cancel_event is not None and cancel_event.is_set():
                    self._terminate_and_reap(proc, invocation_token=invocation_token)
                    raise NocaCancelledError("NOCA CLI invocation cancelled while running")
                if time.monotonic() >= deadline:
                    self._terminate_and_reap(proc, invocation_token=invocation_token)
                    raise NocaTimeoutError(
                        f"NOCA CLI command timed out after {timeout_seconds:.2f}s: {cmd[0]}",
                        timeout_seconds=timeout_seconds,
                    )
                time.sleep(self._poll_interval_seconds)
        except BaseException:
            if proc.poll() is None:
                self._terminate_and_reap(proc, invocation_token=invocation_token)
            out_thread.join(timeout=2.0)
            err_thread.join(timeout=2.0)
            raise

        out_thread.join(timeout=2.0)
        err_thread.join(timeout=2.0)
        duration_ms = round((time.monotonic() - started) * 1000.0, 2)
        return NocaCliResult(
            argv=tuple(cmd),
            exit_code=int(proc.returncode if proc.returncode is not None else -1),
            stdout="".join(stdout_chunks),
            stderr=redact_noca_secrets("".join(stderr_chunks)),
            duration_ms=duration_ms,
            timed_out=False,
        )

    def _terminate_and_reap(
        self,
        proc: subprocess.Popen[str],
        *,
        invocation_token: str | None = None,
    ) -> None:
        self._terminate_process(proc)
        if self._wsl_distro is not None and invocation_token is not None:
            self.last_wsl_reap_result = self._reap_wsl_linux_children(
                self._wsl_distro, invocation_token
            )

    @staticmethod
    def _reap_wsl_linux_children(wsl_distro: str, invocation_token: str) -> dict[str, Any]:
        """Deterministically terminate Linux child processes inside WSL2 carrying ``invocation_token``.

        Killing ``wsl.exe`` on Windows does not reliably terminate spawned Linux children.
        Uses ``shell=False`` and a fixed literal Python reaper scanning ``/proc/<pid>/environ``.
        """
        reaper_cmd = [
            "wsl.exe",
            "-d",
            wsl_distro,
            "--",
            "/usr/bin/python3",
            "-c",
            _WSL_LINUX_REAPER_SCRIPT,
            invocation_token,
        ]
        try:
            res = subprocess.run(
                reaper_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=5.0,
                shell=False,
                check=False,
            )
            raw = (res.stdout or "").strip()
            if raw:
                parsed = json.loads(raw.splitlines()[-1])
                if isinstance(parsed, dict):
                    return parsed
            return {"exit_code": res.returncode, "stderr": redact_noca_secrets((res.stderr or "").strip())}
        except Exception as exc:
            return {"error": redact_noca_secrets(f"{type(exc).__name__}: {exc}")}

    @staticmethod
    def _terminate_process(proc: subprocess.Popen[str]) -> None:
        if sys.platform != "win32" and hasattr(os, "killpg"):
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=2.0)
                return
            except Exception:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=2.0)
                    return
                except Exception:
                    pass
        try:
            proc.terminate()
            proc.wait(timeout=2.0)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:
                pass


@dataclass(frozen=True, slots=True)
class RecordedInvocation:
    """Recorded transport call for deterministic test assertions."""

    argv: tuple[str, ...]
    timeout_seconds: float


FakeHandler = Callable[[tuple[str, ...], float], NocaCliResult]


class FakeNocaTransport:
    """Deterministic fake transport supporting queued results, handlers, and fault injection."""

    def __init__(
        self,
        *,
        handler: FakeHandler | None = None,
        enforce_emergency_grammar: bool = False,
    ) -> None:
        self._handler = handler
        self._enforce_emergency_grammar = enforce_emergency_grammar
        self._queue: deque[NocaCliResult | BaseException] = deque()
        self.invocations: list[RecordedInvocation] = []

    @property
    def transport_source(self) -> TransportSource:
        return TransportSource.INJECTED_TEST_TRANSPORT

    def enqueue(self, item: NocaCliResult | BaseException) -> None:
        self._queue.append(item)

    def enqueue_json(
        self,
        payload: dict[str, Any],
        *,
        exit_code: int = 0,
        stderr: str = "",
        duration_ms: float = 1.0,
    ) -> None:
        self._queue.append(
            NocaCliResult(
                argv=(),
                exit_code=exit_code,
                stdout=json.dumps(payload),
                stderr=stderr,
                duration_ms=duration_ms,
            )
        )

    def enqueue_text(
        self,
        text: str,
        *,
        exit_code: int = 0,
        stderr: str = "",
        duration_ms: float = 1.0,
    ) -> None:
        self._queue.append(
            NocaCliResult(
                argv=(),
                exit_code=exit_code,
                stdout=text,
                stderr=stderr,
                duration_ms=duration_ms,
            )
        )

    def enqueue_probe(self, probe: dict[str, Any]) -> None:
        """Enqueue an exact captured probe dictionary from ``tests/fixtures/noca_phase0/``."""
        stdout_json = probe.get("stdout_json")
        stdout = (
            json.dumps(stdout_json)
            if stdout_json is not None
            else str(probe.get("stdout_raw") or "")
        )
        self._queue.append(
            NocaCliResult(
                argv=tuple(probe.get("argv") or ()),
                exit_code=int(probe["exit_code"]),
                stdout=stdout,
                stderr=str(probe.get("stderr") or ""),
                duration_ms=float(probe.get("elapsed_ms") or 1.0),
            )
        )

    def execute(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: float,
        cancel_event: threading.Event | None = None,
    ) -> NocaCliResult:
        if self._enforce_emergency_grammar:
            validate_emergency_control_argv(argv)
        if cancel_event is not None and cancel_event.is_set():
            raise NocaCancelledError("FakeNocaTransport invocation cancelled")
        cmd = tuple(str(part) for part in argv)
        self.invocations.append(RecordedInvocation(argv=cmd, timeout_seconds=timeout_seconds))
        if self._queue:
            item = self._queue.popleft()
            if isinstance(item, BaseException):
                raise item
            return NocaCliResult(
                argv=cmd,
                exit_code=item.exit_code,
                stdout=item.stdout,
                stderr=item.stderr,
                duration_ms=item.duration_ms,
                timed_out=item.timed_out,
            )
        if self._handler is not None:
            return self._handler(cmd, timeout_seconds)
        raise NocaTransportError(
            f"FakeNocaTransport has no queued response or handler for argv={cmd!r}",
            code="fake_transport_exhausted",
            retryable=False,
        )
