"""Self-contained sandbox-side persistent NDJSON stdio worker script.

Design safeguards (behavioral & security parity with NVIDIA `noca_agent/lite.py`):
- ZERO imports from internal `noca_agent.*` modules (uses only Python stdlib + `httpx`/`httpx2`).
- Dual-side allowlist + read-only enforcement inside the sandbox (`read_only_only=True` in P3-0F).
- Streaming `MAX_RESPONSE_BYTES` (32 MiB) cap matching `lite.py`.
- `os.stat` (`mtime_ns`, `st_ino`, `st_size`) watch on `config.toml`, `auth_token_file`, and
  `ca_file` with automatic TLS/HTTP client rebuild on credential rotation.
- Single fail-closed reload + retry on HTTP 401/403 or `ssl.SSLError` for read-only calls only.
- Strips `Set-Cookie` headers and never emits bearer tokens or secret contents to stdout/stderr.
- Bounded `max_requests` & `idle_timeout_s` worker recycling; zero unbounded memory caching.
- Immediate clean exit on `stdin` EOF (parent crash safety) or explicit `shutdown` message.
"""

from __future__ import annotations

import json

from .routes import MAX_RESPONSE_BYTES, ROUTES, SAFE_READ_ONLY_OBSERVATION_ROUTES


def build_sandbox_worker_script(
    *,
    config_path: str = "/app/config/config.toml",
    read_only_only: bool = True,
    allow_sensitive_reads: bool = False,
    max_requests: int = 500,
    idle_timeout_s: float = 600.0,
    max_response_bytes: int = MAX_RESPONSE_BYTES,
) -> str:
    """Render the self-contained Python 3.11+ worker source executed inside OpenShell."""
    allowed_routes = [
        (r.name, r.service, r.method, r.path, r.mutating)
        for r in ROUTES
        if (not read_only_only or not r.mutating)
        and (allow_sensitive_reads or r.mutating or r.name in SAFE_READ_ONLY_OBSERVATION_ROUTES)
    ]
    routes_json = json.dumps(allowed_routes)
    return f"""
import asyncio
import base64
import json
import math
import os
from pathlib import Path
import re
import ssl
import sys
import threading
import time
import tomllib

try:
    import httpx as _http_lib
except ImportError:
    import httpx2 as _http_lib

CONFIG_PATH = Path({config_path!r})
READ_ONLY_ONLY = {bool(read_only_only)!r}
MAX_REQUESTS = {int(max_requests)}
IDLE_TIMEOUT_S = {float(idle_timeout_s)}
MAX_RESPONSE_BYTES = {int(max_response_bytes)}
ID_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9_.:-]{{0,127}}"
RAW_ROUTES = json.loads({routes_json!r})
COMPILED_ROUTES = [
    (name, svc, method, path, mutating,
     re.compile("^" + re.sub(r"\\\\\\{{[a-z_]+\\\\\\}}", ID_SEGMENT, re.escape(path)) + "$"))
    for (name, svc, method, path, mutating) in RAW_ROUTES
]


_FORBIDDEN_PATH_CHARS = set("?#%") | {{chr(92), chr(13), chr(10), chr(0)}}


def _match_route(service: str, method: str, path: str):
    m = (method or "").upper()
    if (not isinstance(path, str) or not path.startswith("/") or "//" in path
            or any(c in _FORBIDDEN_PATH_CHARS for c in path)
            or any(part in (".", "..") for part in path.split("/"))):
        return None, "invalid_path"
    for name, svc, rmethod, rpath, mutating, pat in COMPILED_ROUTES:
        if svc == service and rmethod == m and pat.match(path):
            if READ_ONLY_ONLY and mutating:
                return None, "mutation_forbidden_read_only_mode"
            return (name, svc, rmethod, rpath, mutating), None
    return None, "unknown_route_or_forbidden"


def _stat_sig(p: Path | None):
    if p is None:
        return None
    try:
        st = p.stat()
        return (st.st_mtime_ns, st.st_ino, st.st_size)
    except OSError:
        return ("missing", str(p))


def _load_runtime_config():
    if not CONFIG_PATH.is_file():
        raise RuntimeError(f"missing_config_file:{{CONFIG_PATH}}")
    with CONFIG_PATH.open("rb") as f:
        cfg = tomllib.load(f)
    svcs = cfg.get("services") or {{}}
    urls = {{
        "computer": (svcs.get("computer_use_url") or "").rstrip("/"),
        "browser": (svcs.get("browser_url") or "").rstrip("/"),
        "terminal": (svcs.get("terminal_use_url") or "").rstrip("/"),
    }}
    if not any(urls.values()):
        raise RuntimeError("missing_service_urls")
    auth_header = svcs.get("auth_header") or "Authorization"
    tok_raw = svcs.get("auth_token_file")
    ca_raw = svcs.get("ca_file")
    tok_path = Path(tok_raw) if tok_raw else None
    ca_path = Path(ca_raw) if ca_raw else None
    if tok_path is None or not tok_path.is_file():
        raise RuntimeError("missing_auth_token_file")
    token = tok_path.read_text(encoding="utf-8").strip()
    if not token:
        raise RuntimeError("empty_auth_token")
    if ca_path is not None and not ca_path.is_file():
        raise RuntimeError("missing_ca_file")
    sig = (_stat_sig(CONFIG_PATH), _stat_sig(tok_path), _stat_sig(ca_path))
    return {{
        "urls": urls,
        "auth_header": auth_header,
        "token": token,
        "ca_path": ca_path,
        "sig": sig,
        "tok_path": tok_path,
    }}


class _PoolHolder:
    def __init__(self):
        self.cfg = None
        self.client = None
        self.reloads = 0

    async def ensure_client(self, *, force_reload: bool = False):
        if self.cfg is not None and not force_reload:
            cur_sig = (
                _stat_sig(CONFIG_PATH),
                _stat_sig(self.cfg["tok_path"]),
                _stat_sig(self.cfg["ca_path"]),
            )
            if cur_sig == self.cfg["sig"] and self.client is not None:
                return self.client, self.cfg
        if self.client is not None:
            await self.client.aclose()
            self.client = None
        self.cfg = _load_runtime_config()
        ctx = ssl.create_default_context(cafile=str(self.cfg["ca_path"]) if self.cfg["ca_path"] else None)
        headers = {{self.cfg["auth_header"]: "Bearer " + self.cfg["token"]}}
        self.client = _http_lib.AsyncClient(
            headers=headers,
            verify=ctx,
            timeout=30.0,
            follow_redirects=False,
        )
        self.reloads += 1
        return self.client, self.cfg

    async def aclose(self):
        if self.client is not None:
            await self.client.aclose()
            self.client = None


def _decode_response(headers: dict, raw: bytes):
    mt = (headers.get("content-type") or "").split(";")[0].strip().lower()
    if mt == "application/json" or mt.endswith("+json"):
        try:
            return json.loads(raw)
        except ValueError:
            pass
    if mt.startswith("text/") or mt in ("application/json", ""):
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            pass
    return {{"media_type": mt or "application/octet-stream", "base64": base64.b64encode(raw).decode("ascii")}}


def _emit(payload: dict):
    sys.stdout.write(json.dumps(payload, separators=(",", ":")) + "\\n")
    sys.stdout.flush()


async def main():
    holder = _PoolHolder()
    try:
        _, cfg = await holder.ensure_client(force_reload=True)
    except Exception as exc:
        _emit({{"event": "startup_error", "error_code": str(exc)}})
        return 2

    _emit({{
        "event": "ready",
        "pid": os.getpid(),
        "read_only_only": READ_ONLY_ONLY,
        "max_requests": MAX_REQUESTS,
        "idle_timeout_s": IDLE_TIMEOUT_S,
        "services": [k for k, v in cfg["urls"].items() if v],
    }})

    loop = asyncio.get_running_loop()
    line_queue: asyncio.Queue = asyncio.Queue()

    def _stdin_pump():
        try:
            while True:
                data = sys.stdin.readline()
                loop.call_soon_threadsafe(line_queue.put_nowait, data)
                if not data:
                    break
        except Exception:
            loop.call_soon_threadsafe(line_queue.put_nowait, "")

    threading.Thread(target=_stdin_pump, daemon=True).start()
    handled = 0
    try:
        while True:
            try:
                line = await asyncio.wait_for(line_queue.get(), timeout=IDLE_TIMEOUT_S)
            except asyncio.TimeoutError:
                _emit({{"event": "idle_recycle", "handled": handled}})
                break
            if not line:
                break
            try:
                req = json.loads(line)
            except ValueError:
                _emit({{"id": None, "ok": False, "error_code": "invalid_json"}})
                continue

            req_id = req.get("id")
            op = req.get("op")
            if op == "shutdown":
                _emit({{"id": req_id, "ok": True, "event": "bye", "handled": handled, "reloads": holder.reloads}})
                break
            if op == "ping":
                _emit({{"id": req_id, "ok": True, "event": "pong", "pid": os.getpid(), "handled": handled, "reloads": holder.reloads}})
                continue
            if op is not None:
                _emit({{"id": req_id, "ok": False, "error_code": "unknown_op"}})
                continue

            service = req.get("service", "")
            method = req.get("method", "")
            path = req.get("path", "")
            params = req.get("params")
            body = req.get("body")
            raw_timeout = req.get("timeout_s", 30.0)
            if not isinstance(raw_timeout, (int, float)) or math.isnan(raw_timeout) or math.isinf(raw_timeout) or not (0.1 <= float(raw_timeout) <= 600.0):
                _emit({{"id": req_id, "ok": False, "error_code": "invalid_timeout"}})
                continue
            if params is not None and not isinstance(params, dict):
                _emit({{"id": req_id, "ok": False, "error_code": "invalid_params"}})
                continue
            timeout_s = float(raw_timeout)

            route_info, err_code = _match_route(service, method, path)
            if err_code is not None:
                _emit({{"id": req_id, "ok": False, "error_code": err_code}})
                continue

            route_name, _, norm_method, _, mutating = route_info
            handled += 1
            t0 = time.perf_counter()
            attempt = 0
            while True:
                attempt += 1
                try:
                    client, cfg = await holder.ensure_client(force_reload=(attempt > 1))
                    base = cfg["urls"].get(service) or ""
                    if not base:
                        _emit({{"id": req_id, "ok": False, "error_code": "missing_service_url"}})
                        break
                    async with client.stream(
                        norm_method, base + path, params=params, json=body,
                        timeout=_http_lib.Timeout(timeout_s),
                    ) as resp:
                        status_code = resp.status_code
                        if status_code in (401, 403) and not mutating and attempt == 1:
                            continue
                        raw = bytearray()
                        too_large = False
                        async for chunk in resp.aiter_bytes():
                            raw.extend(chunk)
                            if len(raw) > MAX_RESPONSE_BYTES:
                                too_large = True
                                break
                        ctrl_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                        if too_large:
                            _emit({{"id": req_id, "ok": False, "error_code": "response_too_large", "ctrl_ms": ctrl_ms}})
                            break
                        safe_headers = {{k: v for k, v in resp.headers.items() if k.lower() != "set-cookie"}}
                        decoded = _decode_response(safe_headers, bytes(raw))
                        _emit({{
                            "id": req_id,
                            "ok": True,
                            "route": route_name,
                            "mutating": mutating,
                            "status_code": status_code,
                            "ctrl_ms": ctrl_ms,
                            "raw_bytes": len(raw),
                            "headers": safe_headers,
                            "body": decoded,
                            "recycle_recommended": handled >= MAX_REQUESTS,
                            "reloads": holder.reloads,
                        }})
                        break
                except ssl.SSLError:
                    if not mutating and attempt == 1:
                        continue
                    _emit({{"id": req_id, "ok": False, "error_code": "tls_error", "uncertain": mutating,
                            "ctrl_ms": round((time.perf_counter() - t0) * 1000.0, 2)}})
                    break
                except _http_lib.TimeoutException:
                    _emit({{"id": req_id, "ok": False, "error_code": "service_timeout", "uncertain": mutating,
                            "ctrl_ms": round((time.perf_counter() - t0) * 1000.0, 2)}})
                    break
                except Exception as exc:
                    if not mutating and attempt == 1 and "ssl" in str(exc).lower():
                        continue
                    _emit({{"id": req_id, "ok": False, "error_code": "service_transport_error",
                            "detail": type(exc).__name__, "uncertain": mutating,
                            "ctrl_ms": round((time.perf_counter() - t0) * 1000.0, 2)}})
                    break

            if handled >= MAX_REQUESTS:
                _emit({{"event": "max_requests_recycle", "handled": handled}})
                break
    finally:
        await holder.aclose()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
"""
