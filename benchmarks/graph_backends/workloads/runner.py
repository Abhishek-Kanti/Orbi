"""M6.8 Increment 2 measurement harness, statistical aggregation, and reproducible result writer.

Implements M6.8 §6 & §7 methodology:
- High-resolution ``time.perf_counter_ns()`` latency timing.
- Full outlier retention (never discarding tail latencies or timeouts).
- Warm-up phase (``>= 30s`` AND ``>= 500`` queries by default).
- Multi-run median aggregation across independent repetitions with min–max range,
  coefficient of variation (``CV%``), and automatic ``CV% > 15%`` validity warnings.
- Concurrent workload execution (W-E1, W-E2, W-E3) with timeout/error tracking.
- Explicit ``NOT RUN`` and ``FAIL`` records (never fabricating or extrapolating metrics).
- Zero-plaintext reproducibility manifests and structured Markdown/JSON reports.
"""

from __future__ import annotations

import importlib.metadata
import json
import math
import statistics
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg

from benchmarks.graph_backends.workloads.resource_monitor import (
    DockerResourceMonitor,
    ResourceSummary,
    collect_host_and_docker_environment,
)
from benchmarks.graph_backends.workloads.suites import WorkloadCallableSpec

DEFAULT_WARMUP_SECONDS: float = 30.0
DEFAULT_WARMUP_QUERIES: int = 500
DEFAULT_SINGLE_CLIENT_QUERIES: int = 500
DEFAULT_CONCURRENT_SECONDS: float = 60.0
DEFAULT_REPETITIONS: int = 3
CV_WARNING_THRESHOLD_PCT: float = 15.0


def _is_timeout_exception(exc: BaseException) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    if isinstance(exc, psycopg.errors.QueryCanceled):
        return True
    msg = str(exc).lower()
    return "statement timeout" in msg or "canceling statement due to" in msg or "timed out" in msg


def compute_percentile(sorted_values: Sequence[float], pct: float) -> float:
    """Linear-interpolation percentile preserving all outliers."""
    if not sorted_values:
        return 0.0
    n = len(sorted_values)
    idx = (n - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, n - 1)
    frac = idx - lo
    return float(sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac)


@dataclass(frozen=True)
class LatencyStats:
    """Complete latency, throughput, error, and timeout summary for one run."""

    count: int
    success_count: int
    error_count: int
    timeout_count: int
    elapsed_seconds: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    mean_ms: float
    stddev_ms: float
    qps: float
    error_rate_pct: float
    timeout_rate_pct: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "elapsed_seconds": round(self.elapsed_seconds, 4),
            "error_count": self.error_count,
            "error_rate_pct": round(self.error_rate_pct, 4),
            "max_ms": round(self.max_ms, 4),
            "mean_ms": round(self.mean_ms, 4),
            "p50_ms": round(self.p50_ms, 4),
            "p95_ms": round(self.p95_ms, 4),
            "p99_ms": round(self.p99_ms, 4),
            "qps": round(self.qps, 2),
            "stddev_ms": round(self.stddev_ms, 4),
            "success_count": self.success_count,
            "timeout_count": self.timeout_count,
            "timeout_rate_pct": round(self.timeout_rate_pct, 4),
        }


def compute_latency_stats(
    latencies_ms: Sequence[float],
    *,
    elapsed_seconds: float,
    error_count: int = 0,
    timeout_count: int = 0,
) -> LatencyStats:
    """Compute percentiles, mean, stddev, QPS, and error/timeout rates retaining every sample."""
    total_ops = len(latencies_ms)
    success_count = max(0, total_ops - error_count)
    ordered = sorted(float(v) for v in latencies_ms)

    if not ordered:
        return LatencyStats(
            count=0,
            success_count=0,
            error_count=error_count,
            timeout_count=timeout_count,
            elapsed_seconds=elapsed_seconds,
            p50_ms=0.0,
            p95_ms=0.0,
            p99_ms=0.0,
            max_ms=0.0,
            mean_ms=0.0,
            stddev_ms=0.0,
            qps=0.0,
            error_rate_pct=0.0,
            timeout_rate_pct=0.0,
        )

    mean_v = statistics.fmean(ordered)
    std_v = statistics.stdev(ordered) if len(ordered) >= 2 else 0.0
    qps = total_ops / max(elapsed_seconds, 1e-9)
    return LatencyStats(
        count=total_ops,
        success_count=success_count,
        error_count=error_count,
        timeout_count=timeout_count,
        elapsed_seconds=elapsed_seconds,
        p50_ms=compute_percentile(ordered, 50.0),
        p95_ms=compute_percentile(ordered, 95.0),
        p99_ms=compute_percentile(ordered, 99.0),
        max_ms=ordered[-1],
        mean_ms=mean_v,
        stddev_ms=std_v,
        qps=qps,
        error_rate_pct=(100.0 * error_count / total_ops) if total_ops else 0.0,
        timeout_rate_pct=(100.0 * timeout_count / total_ops) if total_ops else 0.0,
    )


@dataclass(frozen=True)
class MultiRunAggregate:
    """Median, min-max range, and CV% aggregation across independent benchmark repetitions."""

    repetitions: int
    median_p50_ms: float
    median_p95_ms: float
    median_p99_ms: float
    max_ms: float
    median_qps: float
    p95_min_ms: float
    p95_max_ms: float
    qps_min: float
    qps_max: float
    cv_p95_pct: float
    total_errors: int
    total_timeouts: int
    cv_warning: bool
    per_run: tuple[LatencyStats, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "cv_p95_pct": round(self.cv_p95_pct, 3),
            "cv_warning": self.cv_warning,
            "max_ms": round(self.max_ms, 4),
            "median_p50_ms": round(self.median_p50_ms, 4),
            "median_p95_ms": round(self.median_p95_ms, 4),
            "median_p99_ms": round(self.median_p99_ms, 4),
            "median_qps": round(self.median_qps, 2),
            "p95_max_ms": round(self.p95_max_ms, 4),
            "p95_min_ms": round(self.p95_min_ms, 4),
            "per_run": [r.to_dict() for r in self.per_run],
            "qps_max": round(self.qps_max, 2),
            "qps_min": round(self.qps_min, 2),
            "repetitions": self.repetitions,
            "total_errors": self.total_errors,
            "total_timeouts": self.total_timeouts,
        }


def aggregate_multi_run_stats(runs: Sequence[LatencyStats]) -> MultiRunAggregate:
    """Aggregate independent repetitions using median (never single-best run) + min-max + CV%."""
    if not runs:
        raise ValueError("aggregate_multi_run_stats requires at least one run")
    p50s = [r.p50_ms for r in runs]
    p95s = [r.p95_ms for r in runs]
    p99s = [r.p99_ms for r in runs]
    qpss = [r.qps for r in runs]

    mean_p95 = statistics.fmean(p95s)
    if len(p95s) >= 2 and mean_p95 > 0.0:
        cv_p95 = (statistics.stdev(p95s) / mean_p95) * 100.0
    else:
        cv_p95 = 0.0

    return MultiRunAggregate(
        repetitions=len(runs),
        median_p50_ms=float(statistics.median(p50s)),
        median_p95_ms=float(statistics.median(p95s)),
        median_p99_ms=float(statistics.median(p99s)),
        max_ms=max(r.max_ms for r in runs),
        median_qps=float(statistics.median(qpss)),
        p95_min_ms=min(p95s),
        p95_max_ms=max(p95s),
        qps_min=min(qpss),
        qps_max=max(qpss),
        cv_p95_pct=cv_p95,
        total_errors=sum(r.error_count for r in runs),
        total_timeouts=sum(r.timeout_count for r in runs),
        cv_warning=(cv_p95 > CV_WARNING_THRESHOLD_PCT),
        per_run=tuple(runs),
    )


@dataclass(frozen=True)
class WorkloadRunRecord:
    """Full record for one single-client or concurrent workload execution."""

    workload_id: str
    category: str
    mode: str
    scope: str
    status: str  # "OK" | "FAIL" | "NOT_RUN"
    reason: str | None = None
    stats: LatencyStats | None = None
    raw_latencies_ms: tuple[float, ...] = field(default_factory=tuple)
    error_samples: tuple[str, ...] = field(default_factory=tuple)
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self, *, include_raw: bool = False) -> dict[str, Any]:
        out: dict[str, Any] = {
            "category": self.category,
            "error_samples": list(self.error_samples[:10]),
            "extra": dict(self.extra),
            "mode": self.mode,
            "reason": self.reason,
            "scope": self.scope,
            "stats": self.stats.to_dict() if self.stats is not None else None,
            "status": self.status,
            "workload_id": self.workload_id,
        }
        if include_raw:
            out["raw_latencies_ms"] = [round(v, 4) for v in self.raw_latencies_ms]
        return out


def make_not_run_record(
    *,
    workload_id: str,
    category: str,
    mode: str,
    scope: str,
    reason: str,
) -> WorkloadRunRecord:
    """Explicitly record a workload that was not executed without fabricating metrics."""
    return WorkloadRunRecord(
        workload_id=workload_id,
        category=category,
        mode=mode,
        scope=scope,
        status="NOT_RUN",
        reason=reason,
    )


def run_warmup(
    mixed_callables: Sequence[Callable[[int], Any]],
    *,
    min_seconds: float = DEFAULT_WARMUP_SECONDS,
    min_queries: int = DEFAULT_WARMUP_QUERIES,
) -> dict[str, Any]:
    """Execute unmeasured warm-up until BOTH ``min_seconds`` AND ``min_queries`` have completed."""
    if not mixed_callables:
        return {"queries_executed": 0, "elapsed_seconds": 0.0, "errors": 0}
    t0 = time.perf_counter()
    count = 0
    errors = 0
    while True:
        fn = mixed_callables[count % len(mixed_callables)]
        try:
            fn(count)
        except Exception:
            errors += 1
        count += 1
        elapsed = time.perf_counter() - t0
        if count >= min_queries and elapsed >= min_seconds:
            break
    return {
        "elapsed_seconds": round(time.perf_counter() - t0, 3),
        "errors": errors,
        "queries_executed": count,
    }


def run_single_client_workload(
    spec: WorkloadCallableSpec,
    *,
    num_queries: int = DEFAULT_SINGLE_CLIENT_QUERIES,
    sustained_timeout_abort_seconds: float | None = 120.0,
    sustained_timeout_threshold: int = 10,
) -> WorkloadRunRecord:
    """Execute ``num_queries`` parameterized single-client operations timed with ``perf_counter_ns``."""
    latencies_ms: list[float] = []
    error_count = 0
    timeout_count = 0
    error_samples: list[str] = []
    aborted_early = False

    wall_t0 = time.perf_counter()
    for idx in range(num_queries):
        op_t0 = time.perf_counter_ns()
        try:
            spec.fn(idx)
        except Exception as exc:
            error_count += 1
            if _is_timeout_exception(exc):
                timeout_count += 1
            if len(error_samples) < 10:
                error_samples.append(f"{type(exc).__name__}: {str(exc)[:180]}")
        op_t1 = time.perf_counter_ns()
        latencies_ms.append((op_t1 - op_t0) / 1_000_000.0)
        if (
            sustained_timeout_abort_seconds is not None
            and timeout_count >= sustained_timeout_threshold
            and (time.perf_counter() - wall_t0) >= sustained_timeout_abort_seconds
        ):
            aborted_early = True
            break
    wall_elapsed = time.perf_counter() - wall_t0

    stats = compute_latency_stats(
        latencies_ms,
        elapsed_seconds=wall_elapsed,
        error_count=error_count,
        timeout_count=timeout_count,
    )
    status = "OK" if error_count == 0 else "FAIL"
    if aborted_early:
        reason: str | None = (
            f"Aborted after {len(latencies_ms)}/{num_queries} queries due to sustained timeouts "
            f"({timeout_count} timeout(s), {error_count} error(s) in {wall_elapsed:.1f}s)"
        )
    else:
        reason = None if error_count == 0 else f"{error_count} error(s), {timeout_count} timeout(s)"
    return WorkloadRunRecord(
        workload_id=spec.workload_id,
        category=spec.category,
        mode=spec.mode,
        scope=spec.scope,
        status=status,
        reason=reason,
        stats=stats,
        raw_latencies_ms=tuple(latencies_ms),
        error_samples=tuple(error_samples),
        extra={"aborted_early": aborted_early, "planned_queries": num_queries},
    )


def run_concurrent_workload(
    *,
    workload_id: str,
    category: str,
    mode: str,
    scope: str,
    worker_fns: Sequence[tuple[str, Callable[[int], Any]]],
    duration_seconds: float = DEFAULT_CONCURRENT_SECONDS,
) -> WorkloadRunRecord:
    """Execute concurrent workers for ``duration_seconds`` and collect per-group and combined stats."""
    stop_at = time.perf_counter() + duration_seconds
    lock = threading.Lock()
    all_latencies: list[float] = []
    group_latencies: dict[str, list[float]] = {}
    error_count = 0
    timeout_count = 0
    error_samples: list[str] = []

    def _worker_loop(worker_idx: int, group_name: str, fn: Callable[[int], Any]) -> None:
        nonlocal error_count, timeout_count
        local_lats: list[float] = []
        local_errs = 0
        local_timeouts = 0
        local_samples: list[str] = []
        seq = worker_idx * 100_000
        while time.perf_counter() < stop_at:
            t0 = time.perf_counter_ns()
            try:
                fn(seq)
            except Exception as exc:
                local_errs += 1
                if _is_timeout_exception(exc):
                    local_timeouts += 1
                if len(local_samples) < 5:
                    local_samples.append(f"[{group_name}] {type(exc).__name__}: {str(exc)[:160]}")
            t1 = time.perf_counter_ns()
            local_lats.append((t1 - t0) / 1_000_000.0)
            seq += 1

        with lock:
            all_latencies.extend(local_lats)
            group_latencies.setdefault(group_name, []).extend(local_lats)
            error_count += local_errs
            timeout_count += local_timeouts
            for s in local_samples:
                if len(error_samples) < 10:
                    error_samples.append(s)

    wall_t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=len(worker_fns)) as executor:
        futures = [
            executor.submit(_worker_loop, idx, grp, fn)
            for idx, (grp, fn) in enumerate(worker_fns)
        ]
        for fut in futures:
            fut.result()
    wall_elapsed = time.perf_counter() - wall_t0

    stats = compute_latency_stats(
        all_latencies,
        elapsed_seconds=wall_elapsed,
        error_count=error_count,
        timeout_count=timeout_count,
    )
    per_group_stats = {
        grp: compute_latency_stats(lats, elapsed_seconds=wall_elapsed).to_dict()
        for grp, lats in sorted(group_latencies.items())
    }
    status = "OK" if error_count == 0 else "FAIL"
    reason = None if error_count == 0 else f"{error_count} error(s), {timeout_count} timeout(s)"
    return WorkloadRunRecord(
        workload_id=workload_id,
        category=category,
        mode=mode,
        scope=scope,
        status=status,
        reason=reason,
        stats=stats,
        raw_latencies_ms=tuple(all_latencies),
        error_samples=tuple(error_samples),
        extra={"workers": len(worker_fns), "per_group": per_group_stats},
    )


def _git_output(args: Sequence[str], cwd: Path) -> str | None:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except Exception:
        pass
    return None


def _pkg_version(name: str) -> str | None:
    try:
        return importlib.metadata.version(name)
    except Exception:
        return None


def build_reproducibility_manifest(
    *,
    repo_root: Path,
    profile: str,
    tier: str,
    dataset_sha256: str,
    container_name: str | None,
    pg_settings: Mapping[str, Any],
    storage_and_indexes: Mapping[str, Any],
    workload_ids: Sequence[str],
    repetitions: int,
    validity_warnings: Sequence[str] = (),
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a zero-plaintext reproducibility manifest per M6.8 §7.4."""
    env = collect_host_and_docker_environment(
        container_name=container_name,
        workspace_path=repo_root,
    )
    manifest: dict[str, Any] = {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit_sha": _git_output(["rev-parse", "HEAD"], repo_root),
        "git_branch": _git_output(["rev-parse", "--abbrev-ref", "HEAD"], repo_root),
        "profile": profile,
        "dataset_tier": tier,
        "dataset_manifest_sha256": dataset_sha256,
        "environment": env,
        "driver_versions": {
            "psycopg": _pkg_version("psycopg"),
            "psycopg_pool": _pkg_version("psycopg-pool"),
            "httpx": _pkg_version("httpx"),
            "pydantic": _pkg_version("pydantic"),
        },
        "pg_effective_settings": dict(pg_settings),
        "storage_footprint": {
            k: v
            for k, v in storage_and_indexes.items()
            if k != "indexes"
        },
        "index_definitions": storage_and_indexes.get("indexes", []),
        "workload_ids": list(workload_ids),
        "repetitions": repetitions,
        "validity_warnings": list(validity_warnings),
    }
    if extra:
        manifest["extra"] = dict(extra)
    return manifest


def write_benchmark_bundle(
    *,
    results_dir: Path | str,
    report_payload: Mapping[str, Any],
    markdown_report: str,
    manifest_payload: Mapping[str, Any],
    query_plans: Mapping[str, Any],
    resource_samples: Mapping[str, Any],
    raw_latencies: Mapping[str, Any],
) -> Path:
    """Write the complete M6.8 §12 structured result bundle to ``results_dir``."""
    out = Path(results_dir).resolve()
    out.mkdir(parents=True, exist_ok=True)

    def _dump(name: str, obj: Any) -> None:
        (out / name).write_text(
            json.dumps(obj, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    _dump("report.json", report_payload)
    (out / "report.md").write_text(markdown_report, encoding="utf-8")
    _dump("manifest.json", manifest_payload)
    _dump("query_plans.json", query_plans)
    _dump("resource_samples.json", resource_samples)
    _dump("raw_latencies.json", raw_latencies)
    return out
