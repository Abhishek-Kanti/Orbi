"""1 Hz Docker container resource monitor and host/image reproducibility metadata collector.

Degrades gracefully when Docker CLI is unavailable or a metric cannot be observed —
marks unavailable metrics explicitly with a reason rather than fabricating numbers.
"""

from __future__ import annotations

import json
import os
import platform
import re
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)?\s*$")
_UNIT_TO_MIB: dict[str, float] = {
    "b": 1.0 / (1024 * 1024),
    "kb": 1000.0 / (1024 * 1024),
    "kib": 1.0 / 1024.0,
    "mb": (1000.0 * 1000.0) / (1024 * 1024),
    "mib": 1.0,
    "gb": (1000.0**3) / (1024 * 1024),
    "gib": 1024.0,
    "tb": (1000.0**4) / (1024 * 1024),
    "tib": 1024.0 * 1024.0,
}


def parse_docker_size_mib(raw: str) -> float | None:
    """Parse a Docker stats size token (e.g. ``'245.6MiB'`` or ``'1.2GiB'``) into MiB."""
    match = _SIZE_RE.match(raw or "")
    if not match:
        return None
    val = float(match.group(1))
    unit = (match.group(2) or "b").lower()
    factor = _UNIT_TO_MIB.get(unit)
    if factor is None:
        return None
    return round(val * factor, 3)


def parse_docker_percent(raw: str) -> float | None:
    cleaned = (raw or "").strip().rstrip("%").strip()
    if not cleaned:
        return None
    try:
        return round(float(cleaned), 3)
    except ValueError:
        return None


@dataclass(frozen=True)
class ResourceSample:
    """One 1 Hz Docker container resource observation."""

    timestamp_epoch_s: float
    container_name: str
    cpu_percent: float | None
    mem_rss_mib: float | None
    mem_limit_mib: float | None
    mem_percent: float | None
    block_io_raw: str | None
    net_io_raw: str | None
    pids: int | None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "block_io_raw": self.block_io_raw,
            "container_name": self.container_name,
            "cpu_percent": self.cpu_percent,
            "error": self.error,
            "mem_limit_mib": self.mem_limit_mib,
            "mem_percent": self.mem_percent,
            "mem_rss_mib": self.mem_rss_mib,
            "net_io_raw": self.net_io_raw,
            "pids": self.pids,
            "timestamp_epoch_s": round(self.timestamp_epoch_s, 3),
        }


@dataclass(frozen=True)
class ResourceSummary:
    """Aggregated resource utilization summary across collected samples."""

    container_name: str
    available: bool
    unavailable_reason: str | None
    sample_count: int
    error_count: int
    cpu_mean_pct: float | None
    cpu_p95_pct: float | None
    cpu_peak_pct: float | None
    mem_rss_mean_mib: float | None
    mem_rss_peak_mib: float | None
    mem_limit_mib: float | None
    samples: tuple[ResourceSample, ...] = field(default_factory=tuple)

    def to_dict(self, *, include_samples: bool = False) -> dict[str, Any]:
        out: dict[str, Any] = {
            "available": self.available,
            "container_name": self.container_name,
            "cpu_mean_pct": self.cpu_mean_pct,
            "cpu_p95_pct": self.cpu_p95_pct,
            "cpu_peak_pct": self.cpu_peak_pct,
            "error_count": self.error_count,
            "mem_limit_mib": self.mem_limit_mib,
            "mem_rss_mean_mib": self.mem_rss_mean_mib,
            "mem_rss_peak_mib": self.mem_rss_peak_mib,
            "sample_count": self.sample_count,
            "unavailable_reason": self.unavailable_reason,
        }
        if include_samples:
            out["samples"] = [s.to_dict() for s in self.samples]
        return out


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * frac, 3)


def sample_docker_stats_once(
    container_name: str,
    *,
    timeout_seconds: float = 4.0,
) -> ResourceSample:
    """Collect a single non-streaming ``docker stats`` snapshot for ``container_name``."""
    now_ts = time.time()
    try:
        proc = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", container_name],
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except FileNotFoundError:
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error="docker CLI not found in PATH",
        )
    except subprocess.TimeoutExpired:
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error=f"docker stats timed out after {timeout_seconds}s",
        )
    except Exception as exc:
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error=f"docker stats invocation failed: {type(exc).__name__}: {exc}",
        )

    if proc.returncode != 0 or not proc.stdout.strip():
        err_msg = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error=err_msg[:240],
        )

    try:
        line = proc.stdout.strip().splitlines()[0]
        payload = json.loads(line)
        mem_usage_raw = str(payload.get("MemUsage", ""))
        mem_used_part, _, mem_lim_part = mem_usage_raw.partition("/")
        pids_raw = str(payload.get("PIDs", "")).strip()
        pids_val = int(pids_raw) if pids_raw.isdigit() else None
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=parse_docker_percent(str(payload.get("CPUPerc", ""))),
            mem_rss_mib=parse_docker_size_mib(mem_used_part),
            mem_limit_mib=parse_docker_size_mib(mem_lim_part),
            mem_percent=parse_docker_percent(str(payload.get("MemPerc", ""))),
            block_io_raw=str(payload.get("BlockIO", "")) or None,
            net_io_raw=str(payload.get("NetIO", "")) or None,
            pids=pids_val,
            error=None,
        )
    except Exception as exc:
        return ResourceSample(
            timestamp_epoch_s=now_ts,
            container_name=container_name,
            cpu_percent=None,
            mem_rss_mib=None,
            mem_limit_mib=None,
            mem_percent=None,
            block_io_raw=None,
            net_io_raw=None,
            pids=None,
            error=f"failed to parse docker stats JSON: {exc}",
        )


class DockerResourceMonitor:
    """Background 1 Hz sampler for one Docker container during benchmark execution."""

    def __init__(
        self,
        container_name: str,
        *,
        interval_seconds: float = 1.0,
        sampler_fn: Any = None,
    ) -> None:
        self._container_name = container_name
        self._interval = max(0.1, float(interval_seconds))
        self._sampler_fn = sampler_fn or sample_docker_stats_once
        self._samples: list[ResourceSample] = []
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name=f"m68-resmon-{self._container_name}",
            daemon=True,
        )
        self._thread.start()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            t0 = time.perf_counter()
            sample = self._sampler_fn(self._container_name)
            with self._lock:
                self._samples.append(sample)
            elapsed = time.perf_counter() - t0
            wait_s = max(0.0, self._interval - elapsed)
            self._stop_event.wait(wait_s)

    def stop(self) -> ResourceSummary:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=max(5.0, self._interval * 2))
        return self.summarize()

    def summarize(self) -> ResourceSummary:
        with self._lock:
            samples = tuple(self._samples)
        valid_cpu = [s.cpu_percent for s in samples if s.error is None and s.cpu_percent is not None]
        valid_mem = [s.mem_rss_mib for s in samples if s.error is None and s.mem_rss_mib is not None]
        valid_lim = [s.mem_limit_mib for s in samples if s.error is None and s.mem_limit_mib is not None]
        err_samples = [s for s in samples if s.error is not None]

        if not valid_cpu and not valid_mem:
            reason = (
                err_samples[0].error
                if err_samples
                else "No resource samples collected before monitor stopped"
            )
            return ResourceSummary(
                container_name=self._container_name,
                available=False,
                unavailable_reason=reason,
                sample_count=len(samples),
                error_count=len(err_samples),
                cpu_mean_pct=None,
                cpu_p95_pct=None,
                cpu_peak_pct=None,
                mem_rss_mean_mib=None,
                mem_rss_peak_mib=None,
                mem_limit_mib=None,
                samples=samples,
            )

        return ResourceSummary(
            container_name=self._container_name,
            available=True,
            unavailable_reason=None,
            sample_count=len(samples),
            error_count=len(err_samples),
            cpu_mean_pct=round(sum(valid_cpu) / len(valid_cpu), 3) if valid_cpu else None,
            cpu_p95_pct=_percentile(valid_cpu, 95.0) if valid_cpu else None,
            cpu_peak_pct=round(max(valid_cpu), 3) if valid_cpu else None,
            mem_rss_mean_mib=round(sum(valid_mem) / len(valid_mem), 3) if valid_mem else None,
            mem_rss_peak_mib=round(max(valid_mem), 3) if valid_mem else None,
            mem_limit_mib=valid_lim[-1] if valid_lim else None,
            samples=samples,
        )


def collect_host_and_docker_environment(
    *,
    container_name: str | None = None,
    workspace_path: Path | None = None,
) -> dict[str, Any]:
    """Collect host OS/CPU/RAM/disk, Docker engine version/VM RAM, and container image digest."""
    env: dict[str, Any] = {
        "host_os": platform.platform(),
        "host_machine": platform.machine(),
        "host_cpu_count": os.cpu_count(),
        "python_version": platform.python_version(),
    }

    # Disk space on workspace drive
    ws = workspace_path or Path.cwd()
    try:
        usage = shutil.disk_usage(ws)
        env["workspace_disk_free_gib"] = round(usage.free / (1024**3), 2)
        env["workspace_disk_total_gib"] = round(usage.total / (1024**3), 2)
    except Exception as exc:
        env["workspace_disk_error"] = str(exc)

    # Host RAM via optional psutil or Windows GlobalMemoryStatusEx
    try:
        import psutil  # type: ignore[import-not-found]

        vm = psutil.virtual_memory()
        env["host_ram_total_gib"] = round(vm.total / (1024**3), 2)
        env["host_ram_available_gib"] = round(vm.available / (1024**3), 2)
    except Exception:
        if platform.system() == "Windows":
            try:
                import ctypes

                class _MEMORYSTATUSEX(ctypes.Structure):
                    _fields_ = [
                        ("dwLength", ctypes.c_ulong),
                        ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong),
                        ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong),
                        ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong),
                        ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                    ]

                ms = _MEMORYSTATUSEX()
                ms.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
                ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms))
                env["host_ram_total_gib"] = round(ms.ullTotalPhys / (1024**3), 2)
                env["host_ram_available_gib"] = round(ms.ullAvailPhys / (1024**3), 2)
            except Exception as exc:
                env["host_ram_unavailable_reason"] = str(exc)
        else:
            env["host_ram_unavailable_reason"] = "psutil not installed"

    # Docker engine info
    try:
        d_info = subprocess.run(
            ["docker", "info", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        if d_info.returncode == 0 and d_info.stdout.strip():
            parsed = json.loads(d_info.stdout)
            env["docker_server_version"] = parsed.get("ServerVersion")
            env["docker_ncpu"] = parsed.get("NCPU")
            mem_b = parsed.get("MemTotal")
            if isinstance(mem_b, int) and mem_b > 0:
                env["docker_vm_mem_gib"] = round(mem_b / (1024**3), 2)
        else:
            env["docker_unavailable_reason"] = (d_info.stderr or "docker info failed").strip()[:200]
    except Exception as exc:
        env["docker_unavailable_reason"] = str(exc)

    # Container image digest and cgroup resource limits
    if container_name:
        try:
            insp = subprocess.run(
                [
                    "docker",
                    "inspect",
                    "--format",
                    "{{.Config.Image}}|{{.Image}}|{{.HostConfig.NanoCpus}}|{{.HostConfig.Memory}}|{{.HostConfig.MemorySwap}}|{{.HostConfig.ShmSize}}",
                    container_name,
                ],
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            )
            if insp.returncode == 0 and insp.stdout.strip():
                parts = insp.stdout.strip().split("|")
                env["container_name"] = container_name
                env["container_image"] = parts[0] if len(parts) > 0 else None
                env["container_image_digest"] = parts[1] if len(parts) > 1 else None
                if len(parts) >= 6:
                    env["container_nano_cpus"] = int(parts[2]) if parts[2].isdigit() else None
                    env["container_mem_limit_bytes"] = int(parts[3]) if parts[3].isdigit() else None
                    env["container_memswap_limit_bytes"] = int(parts[4]) if parts[4].isdigit() else None
                    env["container_shm_size_bytes"] = int(parts[5]) if parts[5].isdigit() else None
            else:
                env["container_inspect_unavailable_reason"] = (
                    insp.stderr or f"container {container_name} not found"
                ).strip()[:200]
        except Exception as exc:
            env["container_inspect_unavailable_reason"] = str(exc)

    return env
