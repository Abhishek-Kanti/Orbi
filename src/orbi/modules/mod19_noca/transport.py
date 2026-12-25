"""MOD-19: Transport abstraction for NOCA CLI communication and deterministic fake testing."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
import json
import subprocess
import threading
import time
from typing import Any, Protocol

from orbi.modules.mod19_noca.errors import (
    NocaCancelledError,
    NocaDisabledError,
    NocaProcessError,
    NocaTimeoutError,
    NocaTransportError,
)
from orbi.modules.mod19_noca.models import NocaCliResult


class NocaCommandTransport(Protocol):
    """Protocol shared by production CLI subprocess transport and deterministic fakes."""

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

    In Phase 1, ``allow_live_execution`` defaults to ``False`` so production callers
    cannot accidentally invoke live NOCA or OpenShell processes before explicit enablement.
    """

    def __init__(
        self,
        *,
        allow_live_execution: bool = False,
        wsl_distro: str | None = None,
        poll_interval_seconds: float = 0.02,
    ) -> None:
        self._allow_live_execution = allow_live_execution
        self._wsl_distro = wsl_distro.strip() if wsl_distro and wsl_distro.strip() else None
        self._poll_interval_seconds = max(0.005, min(poll_interval_seconds, 0.25))

    def build_command(self, argv: Sequence[str]) -> list[str]:
        if not argv:
            raise ValueError("argv must not be empty")
        cmd = [str(part) for part in argv]
        if self._wsl_distro is not None:
            return ["wsl.exe", "-d", self._wsl_distro, "--", *cmd]
        return cmd

    def execute(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: float,
        cancel_event: threading.Event | None = None,
    ) -> NocaCliResult:
        if not self._allow_live_execution:
            raise NocaDisabledError(
                "Live NOCA subprocess execution is disabled in Phase 1 "
                "(SubprocessNocaTransport.allow_live_execution=False)"
            )
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if cancel_event is not None and cancel_event.is_set():
            raise NocaCancelledError("NOCA CLI invocation cancelled before launch")

        cmd = self.build_command(argv)
        started = time.monotonic()
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                shell=False,
            )
        except OSError as exc:
            raise NocaProcessError(
                f"Failed to launch NOCA CLI command {cmd[0]!r}: {type(exc).__name__}: {exc}",
                exit_code=None,
                stderr=str(exc),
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
                    self._terminate_process(proc)
                    raise NocaCancelledError("NOCA CLI invocation cancelled while running")
                if time.monotonic() >= deadline:
                    self._terminate_process(proc)
                    raise NocaTimeoutError(
                        f"NOCA CLI command timed out after {timeout_seconds:.2f}s: {cmd[0]}",
                        timeout_seconds=timeout_seconds,
                    )
                time.sleep(self._poll_interval_seconds)
        except BaseException:
            if proc.poll() is None:
                self._terminate_process(proc)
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
            stderr="".join(stderr_chunks),
            duration_ms=duration_ms,
            timed_out=False,
        )

    @staticmethod
    def _terminate_process(proc: subprocess.Popen[str]) -> None:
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

    def __init__(self, *, handler: FakeHandler | None = None) -> None:
        self._handler = handler
        self._queue: deque[NocaCliResult | BaseException] = deque()
        self.invocations: list[RecordedInvocation] = []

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
