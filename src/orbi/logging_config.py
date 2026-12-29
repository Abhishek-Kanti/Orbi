"""Centralized, fail-safe structured JSON operational logging for Orbi.

Note: MOD-15 (`orbi.modules.mod15_audit`) remains the authoritative append-only
security audit log. This module configures Python's standard `logging` subsystem
to emit structured single-line JSON logs to console and rotating local `logs/`
files, with secret redaction, private-content omission, and non-blocking file
error handling.
"""

from __future__ import annotations

import json
import logging
import re
import sys
import threading
import traceback
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler, TimedRotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse
from uuid import UUID

from orbi.modules.mod15_audit.redaction import (
    REDACTED,
    _redact_string,
    redact_audit_details,
)

if TYPE_CHECKING:
    from orbi.config import OrbiSettings

_SECRETS_LOCK = threading.Lock()
_REGISTERED_SECRETS: set[str] = set()

_LOG_CORRELATION_ID: ContextVar[str | None] = ContextVar("orbi_log_correlation_id", default=None)
_LOG_TASK_ID: ContextVar[str | None] = ContextVar("orbi_log_task_id", default=None)
_LOG_TRACE_ID: ContextVar[str | None] = ContextVar("orbi_log_trace_id", default=None)

_INLINE_SECRET_KV_RE = re.compile(
    r"(?i)\b("
    r"password|passwd|passphrase|[a-z0-9_-]*api[_-]?key|bot[_-]?token|access[_-]?token|"
    r"refresh[_-]?token|webhook[_-]?secret|client[_-]?secret|secret[_-]?key|hmac[_-]?secret"
    r")\s*([:=])\s*['\"]?([^\s'\",;}\]]+)['\"]?"
)

_EXCLUDED_CONTENT_KEYS: frozenset[str] = frozenset(
    {
        "message_text",
        "rendered_text",
        "final_answer",
        "prompt",
        "prompts",
        "messages",
        "conversation",
        "memory_content",
        "memories",
        "document_content",
        "documents",
        "raw_output",
        "tool_arguments",
        "arguments",
        "body",
        "caption",
        "input_payload",
        "result_payload",
        "queued_query",
    }
)

_MODULE_PREFIX_MAP: tuple[tuple[str, str], ...] = (
    ("orbi.mod01", "MOD-01"),
    ("orbi.modules.mod01", "MOD-01"),
    ("orbi.mod03", "MOD-03"),
    ("orbi.modules.mod03", "MOD-03"),
    ("orbi.mod04", "MOD-04"),
    ("orbi.modules.mod04", "MOD-04"),
    ("orbi.mod06", "MOD-06"),
    ("orbi.modules.mod06", "MOD-06"),
    ("orbi.mod07", "MOD-07"),
    ("orbi.modules.mod07", "MOD-07"),
    ("orbi.mod08", "MOD-08"),
    ("orbi.modules.mod08", "MOD-08"),
    ("orbi.mod09", "MOD-09"),
    ("orbi.modules.mod09", "MOD-09"),
    ("orbi.mod10", "MOD-10"),
    ("orbi.modules.mod10", "MOD-10"),
    ("orbi.mod13", "MOD-13"),
    ("orbi.modules.mod13", "MOD-13"),
    ("orbi.mod14", "MOD-14"),
    ("orbi.modules.mod14", "MOD-14"),
    ("orbi.mod15", "MOD-15"),
    ("orbi.modules.mod15", "MOD-15"),
    ("orbi.mod18", "MOD-18"),
    ("orbi.modules.mod18", "MOD-18"),
    ("orbi.telegram", "MOD-01"),
    ("orbi.app", "APP"),
)


def _infer_orbi_module(logger_name: str) -> str | None:
    lowered = logger_name.lower()
    for prefix, mod_label in _MODULE_PREFIX_MAP:
        if lowered.startswith(prefix):
            return mod_label
    return None


def register_log_secrets(secrets: Sequence[str | None]) -> None:
    """Register literal runtime secrets so operational logs always mask them."""
    cleaned = [s.strip() for s in secrets if isinstance(s, str) and len(s.strip()) >= 4]
    if not cleaned:
        return
    with _SECRETS_LOCK:
        _REGISTERED_SECRETS.update(cleaned)


def clear_log_secrets() -> None:
    """Clear registered literal secrets (primarily for test isolation)."""
    with _SECRETS_LOCK:
        _REGISTERED_SECRETS.clear()


def extract_secrets_from_settings(settings: OrbiSettings) -> tuple[str, ...]:
    """Extract configured secret values from ``OrbiSettings`` without logging them."""
    found: list[str] = []
    for secret_field in (
        settings.telegram_bot_token,
        settings.telegram_webhook_secret,
        settings.model_api_key,
        settings.cohere_api_key,
        settings.approval_hmac_secret,
        settings.local_api_token,
        settings.windows_companion_secret,
        settings.noca_grant_hmac_master_secret,
        settings.noca_grant_previous_hmac_master_secret,
    ):
        if secret_field is not None:
            raw = (
                secret_field.get_secret_value()
                if hasattr(secret_field, "get_secret_value")
                else str(secret_field)
            )
            val = raw.strip()
            if val:
                found.append(val)
    try:
        parsed = urlparse(settings.psycopg_database_url)
        if parsed.password:
            found.append(parsed.password)
    except Exception:
        pass
    return tuple(found)


def _mask_registered_secrets(text: str) -> str:
    with _SECRETS_LOCK:
        if not _REGISTERED_SECRETS:
            return text
        snapshot = sorted(_REGISTERED_SECRETS, key=len, reverse=True)
    result = text
    for secret in snapshot:
        if secret in result:
            result = result.replace(secret, REDACTED)
    return result


def sanitize_log_text(text: str, *, max_string_len: int = 1024) -> str:
    """Redact credentials, inline secret assignments, and token patterns from text."""
    if max_string_len <= 0:
        raise ValueError("max_string_len must be > 0")
    cleaned = _mask_registered_secrets(str(text))
    cleaned = _INLINE_SECRET_KV_RE.sub(rf"\1\2{REDACTED}", cleaned)
    return _redact_string(cleaned, max_string_len=max_string_len)


def sanitize_log_value(value: Any, *, max_string_len: int = 1024) -> Any:
    """Recursively redact secrets and omit private user/memory/document content."""
    if max_string_len <= 0:
        raise ValueError("max_string_len must be > 0")
    if isinstance(value, str):
        return sanitize_log_text(value, max_string_len=max_string_len)
    if isinstance(value, Mapping):
        sanitized: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            key_str = str(raw_key)
            if key_str.lower() in _EXCLUDED_CONTENT_KEYS:
                if isinstance(raw_val, str):
                    sanitized[key_str] = f"[OMITTED_CONTENT len={len(raw_val)}]"
                else:
                    sanitized[key_str] = "[OMITTED_CONTENT]"
            else:
                sanitized[key_str] = sanitize_log_value(
                    raw_val,
                    max_string_len=max_string_len,
                )
        return redact_audit_details(sanitized, max_string_len=max_string_len)
    if isinstance(value, (list, tuple, set, frozenset)):
        return [sanitize_log_value(item, max_string_len=max_string_len) for item in value]
    redacted = redact_audit_details(value, max_string_len=max_string_len)
    if isinstance(redacted, str):
        return sanitize_log_text(redacted, max_string_len=max_string_len)
    return redacted


def get_log_context() -> tuple[str | None, str | None, str | None]:
    """Return current ``(task_id, trace_id, correlation_id)`` bound in log context."""
    return (_LOG_TASK_ID.get(), _LOG_TRACE_ID.get(), _LOG_CORRELATION_ID.get())


@contextmanager
def log_context(
    *,
    correlation_id: UUID | str | None = None,
    task_id: UUID | str | None = None,
    trace_id: UUID | str | None = None,
) -> Iterator[None]:
    """Bind ``correlation_id``, ``task_id``, and/or ``trace_id`` for the current scope."""
    corr_token = (
        _LOG_CORRELATION_ID.set(str(correlation_id))
        if correlation_id is not None
        else None
    )
    task_token = _LOG_TASK_ID.set(str(task_id)) if task_id is not None else None
    trace_token = _LOG_TRACE_ID.set(str(trace_id)) if trace_id is not None else None
    try:
        yield
    finally:
        if trace_token is not None:
            _LOG_TRACE_ID.reset(trace_token)
        if task_token is not None:
            _LOG_TASK_ID.reset(task_token)
        if corr_token is not None:
            _LOG_CORRELATION_ID.reset(corr_token)


class StructuredJsonFormatter(logging.Formatter):
    """Formats operational log records as redacted single-line JSON."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S."
        ) + f"{int(record.msecs):03d}Z"

        orbi_module = (
            getattr(record, "orbi_module", None)
            or _infer_orbi_module(record.name)
            or record.module
        )
        orbi_event = getattr(record, "orbi_event", None)

        raw_task_id = getattr(record, "task_id", None) or _LOG_TASK_ID.get()
        raw_trace_id = getattr(record, "trace_id", None) or _LOG_TRACE_ID.get()
        raw_corr_id = getattr(record, "correlation_id", None) or _LOG_CORRELATION_ID.get()
        raw_duration = getattr(record, "duration_ms", None)
        raw_metadata = getattr(record, "metadata", None)

        payload: dict[str, Any] = {
            "timestamp": ts,
            "level": record.levelname,
            "logger": record.name,
            "module": str(orbi_module),
        }
        if orbi_event:
            payload["event"] = str(orbi_event)
        payload["message"] = sanitize_log_text(record.getMessage(), max_string_len=1024)
        payload["task_id"] = str(raw_task_id) if raw_task_id is not None else None
        payload["trace_id"] = str(raw_trace_id) if raw_trace_id is not None else None
        if raw_corr_id is not None:
            payload["correlation_id"] = str(raw_corr_id)
        if raw_duration is not None:
            payload["duration_ms"] = round(float(raw_duration), 2)
        if isinstance(raw_metadata, Mapping) and raw_metadata:
            payload["metadata"] = sanitize_log_value(raw_metadata, max_string_len=1024)

        if record.exc_info and record.exc_info[0] is not None:
            exc_type, exc_val, _ = record.exc_info
            tb_text = "".join(traceback.format_exception(*record.exc_info))
            payload["exception"] = {
                "type": exc_type.__name__,
                "message": sanitize_log_text(str(exc_val or ""), max_string_len=1024),
                "stacktrace": sanitize_log_text(tb_text, max_string_len=4096),
            }

        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=str)


_PRETTY_CONSOLE_QUIET_EVENTS: frozenset[str] = frozenset(
    {
        "telegram.update.processed",
        "tool_registry.catalog_resolved",
        "worker.turn.finished",
        "delivery.iteration.finished",
        "telegram.api.send_message.succeeded",
        "task.created",
        "task.claimed",
        "task.completed",
        "agent.turn.started",
    }
)


class _PrettyConsoleNoiseFilter(logging.Filter):
    """Suppress redundant low-level INFO echoes on human-readable console (kept in JSONL file)."""

    def __init__(self, *, allow_verbose: bool = False) -> None:
        super().__init__()
        self._allow_verbose = allow_verbose

    def filter(self, record: logging.LogRecord) -> bool:
        if self._allow_verbose or record.levelno >= logging.WARNING:
            return True
        orbi_event = getattr(record, "orbi_event", None)
        if orbi_event and str(orbi_event) in _PRETTY_CONSOLE_QUIET_EVENTS:
            return False
        if record.name == "aiogram.event" and "Update id=" in record.getMessage():
            return False
        return True


def _format_duration(duration_ms: float | None) -> str:
    if duration_ms is None:
        return ""
    val = float(duration_ms)
    if val >= 1000.0:
        return f"({val / 1000.0:.2f}s)"
    return f"({val:.0f}ms)"


def _format_compact_value(val: Any) -> str:
    if isinstance(val, list):
        return "[" + ", ".join(str(v) for v in val) + "]"
    return str(val)


def _format_pretty_event_summary(
    event: str | None,
    message: str,
    meta: Mapping[str, Any],
) -> tuple[str, str]:
    """Return ``(headline, detail_str)`` for common Orbi lifecycle events."""
    if event == "app.started":
        parts = [
            f"model={meta.get('model_provider')}/{meta.get('model_name')}",
            f"telegram={meta.get('telegram_mode') if meta.get('telegram_enabled') else 'off'}",
            f"approvals={meta.get('allow_sensitive_tool_approvals')}",
            f"windows_companion={meta.get('windows_companion_enabled')}",
            f"browser={meta.get('browser_tools_enabled')}",
            f"conv_mem={meta.get('conversation_memory_enabled')}",
            f"memory_tools={meta.get('memory_tools_enabled')}",
            f"memory_curation={meta.get('memory_curation_enabled')}",
            f"memory_extraction={meta.get('memory_extraction_enabled')}",
        ]
        return "Orbi runtime started", " ".join(parts)

    if event == "conversation.context.assembled":
        cid = str(meta.get("conversation_id") or "")[:8]
        parts = [
            f"conv={cid}",
            f"turns={meta.get('included_turns')}",
            f"tokens={meta.get('total_tokens')}/{meta.get('budget_tokens')}",
        ]
        if meta.get("omitted_turns"):
            parts.append(f"omitted={meta.get('omitted_turns')}")
        return "Conversation context loaded", " ".join(parts)

    if event == "telegram.ingress.accepted":
        parts = [
            f"chat={meta.get('chat_type')}",
            f"agent={meta.get('agent_id')}",
            f"chars={meta.get('text_length')}",
            f"update={meta.get('update_id')}",
        ]
        return "Telegram message received", " ".join(parts)

    if event == "telegram.callback.accepted":
        iid = str(meta.get("interaction_id") or "")[:8]
        parts = [
            f"interaction={iid}",
            f"option={meta.get('selected_option_id')}",
        ]
        if meta.get("idempotent_replay"):
            parts.append("replay=True")
        return "Telegram button tapped", " ".join(parts)

    if event == "tool.discovery.completed":
        tools = meta.get("authorized_tool_ids") or []
        denied = meta.get("denied_count", 0)
        detail = f"authorized={_format_compact_value(tools)}"
        if denied:
            detail += f" denied={denied}"
        return "Tools discovered", detail

    if event == "model.request.completed":
        parts = [
            f"{meta.get('provider')}/{meta.get('model_name')}",
        ]
        if meta.get("llm_call_index") is not None:
            parts.append(f"call=#{meta.get('llm_call_index')}")
        parts.append(f"finish={meta.get('finish_reason')}")
        if meta.get("tool_call_count"):
            parts.append(f"tool_calls={meta.get('tool_call_count')}")
        parts.append(
            f"tokens={meta.get('total_tokens')} ({meta.get('prompt_tokens')}in/{meta.get('completion_tokens')}out)"
        )
        if meta.get("cached_input_tokens") is not None:
            parts.append(f"cached={meta.get('cached_input_tokens')}")
        if meta.get("reasoning_tokens") is not None:
            parts.append(f"reasoning={meta.get('reasoning_tokens')}")
        if meta.get("cumulative_task_tokens") is not None and meta.get("llm_call_index"):
            parts.append(f"cum={meta.get('cumulative_task_tokens')}")
        return "LLM response", " ".join(parts)

    if event == "gateway.tool.executed":
        tool_ref = f"{meta.get('tool_id')}@{meta.get('tool_version')}"
        parts = [f"{tool_ref} -> {meta.get('status')}"]
        if meta.get("argument_keys"):
            parts.append(f"args={_format_compact_value(meta['argument_keys'])}")
        if meta.get("replayed"):
            parts.append("replayed=True")
        return "Tool executed", " ".join(parts)

    if event == "gateway.verification_probe.executed":
        tool_ref = f"{meta.get('tool_id')}@{meta.get('tool_version')}"
        return "Verification probe", f"{tool_ref} -> {meta.get('status')}"

    if event in ("agent.turn.completed", "agent.turn.suspended", "agent.turn.failed"):
        parts = [
            str(meta.get("status") or ""),
            f"steps={meta.get('steps_used')}",
            f"tokens={meta.get('total_tokens')}",
        ]
        if meta.get("resumed_from_checkpoint"):
            parts.append("resumed=True")
        if meta.get("error_code"):
            parts.append(f"error={meta.get('error_code')}")
        label = (
            "Turn waiting for user"
            if event == "agent.turn.suspended"
            else "Turn failed"
            if event == "agent.turn.failed"
            else "Turn finished"
        )
        return label, " ".join(p for p in parts if p)

    if event == "memory.deletion.completed":
        req_id = str(meta.get("deletion_request_id") or "")[:8]
        parts = [
            f"req={req_id}",
            f"outcome={meta.get('outcome')}",
            f"units={meta.get('target_count')}",
        ]
        if meta.get("lineage_predecessor_count"):
            parts.append(f"predecessors={meta.get('lineage_predecessor_count')}")
        return "Memory deleted & verified", " ".join(parts)

    if event == "delivery.sent":
        parts = [
            f"channel={meta.get('channel')}",
            f"msg_id={meta.get('external_message_id')}",
        ]
        if meta.get("attempt_count", 1) > 1:
            parts.append(f"attempts={meta.get('attempt_count')}")
        return "Reply delivered", " ".join(parts)

    # Generic concise fallback: show sanitized message + compact key=value metadata.
    detail_parts = [
        f"{k}={_format_compact_value(v)}"
        for k, v in meta.items()
        if v is not None and k not in ("worker_id", "prompt_content_hash", "prompt_version")
    ]
    return message, " ".join(detail_parts[:6])


class HumanReadableConsoleFormatter(logging.Formatter):
    """Formats operational log records as clean, colorized, redacted single-line terminal output."""

    _RESET = "\x1b[0m"
    _DIM = "\x1b[2m"
    _BOLD = "\x1b[1m"
    _CYAN = "\x1b[36m"
    _GREEN = "\x1b[32m"
    _YELLOW = "\x1b[33m"
    _RED = "\x1b[31m"
    _MAGENTA = "\x1b[35m"
    _BLUE = "\x1b[34m"

    def __init__(self, *, use_color: bool | None = None) -> None:
        super().__init__()
        if use_color is None:
            try:
                self._use_color = bool(getattr(sys.stderr, "isatty", lambda: False)())
            except Exception:
                self._use_color = False
        else:
            self._use_color = bool(use_color)

    def _c(self, text: str, *codes: str) -> str:
        if not self._use_color or not codes:
            return text
        return f"{''.join(codes)}{text}{self._RESET}"

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created).strftime("%H:%M:%S")
        orbi_module = str(
            getattr(record, "orbi_module", None)
            or _infer_orbi_module(record.name)
            or record.module
        )
        orbi_event = getattr(record, "orbi_event", None)
        raw_task_id = getattr(record, "task_id", None) or _LOG_TASK_ID.get()
        raw_duration = getattr(record, "duration_ms", None)
        raw_metadata = getattr(record, "metadata", None)

        safe_msg = sanitize_log_text(record.getMessage(), max_string_len=1024)
        safe_meta: dict[str, Any] = (
            sanitize_log_value(raw_metadata, max_string_len=512)
            if isinstance(raw_metadata, Mapping) and raw_metadata
            else {}
        )

        headline, detail = _format_pretty_event_summary(
            str(orbi_event) if orbi_event else None,
            safe_msg,
            safe_meta,
        )

        if record.levelno >= logging.ERROR:
            lvl_color = self._RED
            lvl_tag = f" {self._c(record.levelname, self._BOLD, self._RED)}"
        elif record.levelno >= logging.WARNING:
            lvl_color = self._YELLOW
            lvl_tag = f" {self._c('WARN', self._BOLD, self._YELLOW)}"
        else:
            lvl_color = (
                self._GREEN
                if orbi_event
                in (
                    "gateway.tool.executed",
                    "gateway.verification_probe.executed",
                    "delivery.sent",
                    "agent.turn.completed",
                    "app.started",
                    "memory.deletion.completed",
                )
                else self._MAGENTA
                if orbi_event in ("model.request.completed", "agent.turn.suspended")
                else self._CYAN
                if orbi_module in ("MOD-01", "MOD-18")
                else self._BLUE
            )
            lvl_tag = ""

        mod_tag = self._c(f"[{orbi_module:<6}]", lvl_color)
        task_tag = (
            " " + self._c(f"[{str(raw_task_id)[:8]}]", self._DIM)
            if raw_task_id is not None
            else ""
        )
        dur_str = _format_duration(raw_duration)
        dur_tag = (" " + self._c(dur_str, self._DIM)) if dur_str else ""

        line = f"{self._c(ts, self._DIM)} {mod_tag}{lvl_tag}{task_tag} {self._c(headline, self._BOLD)}"
        if detail:
            line += f" | {detail}"
        line += dur_tag

        if record.exc_info and record.exc_info[0] is not None:
            exc_type, exc_val, _ = record.exc_info
            tb_text = sanitize_log_text(
                "".join(traceback.format_exception(*record.exc_info)),
                max_string_len=4096,
            )
            line += f"\n  {self._c(exc_type.__name__, self._RED)}: {sanitize_log_text(str(exc_val or ''), max_string_len=512)}\n{tb_text.rstrip()}"

        return line


class _FailSafeFileHandlerMixin:
    """Ensures file-write or rotation failures never block or crash agent execution."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.write_failures: int = 0
        self._warned: bool = False
        super().__init__(*args, **kwargs)

    def _record_write_failure(self, exc: Exception) -> None:
        self.write_failures += 1
        if not self._warned:
            self._warned = True
            try:
                sys.stderr.write(
                    f"orbi.logging_config WARNING: persistent file log write failed ({type(exc).__name__}: {exc})\n"
                )
            except Exception:
                pass

    def handleError(self, record: logging.LogRecord) -> None:
        exc = sys.exc_info()[1]
        self._record_write_failure(
            exc if isinstance(exc, Exception) else RuntimeError("Persistent log write error")
        )

    def emit(self, record: logging.LogRecord) -> None:
        try:
            super().emit(record)  # type: ignore[misc]
        except Exception as exc:
            self._record_write_failure(exc)

    def flush(self) -> None:
        try:
            super().flush()  # type: ignore[misc]
        except Exception as exc:
            self._record_write_failure(exc)

    def doRollover(self) -> None:
        try:
            super().doRollover()  # type: ignore[misc]
        except Exception as exc:
            self._record_write_failure(exc)


class FailSafeRotatingFileHandler(_FailSafeFileHandlerMixin, RotatingFileHandler):
    """Size-based rotating JSONL handler that degrades safely on I/O errors."""


class FailSafeTimedRotatingFileHandler(_FailSafeFileHandlerMixin, TimedRotatingFileHandler):
    """Time-based rotating JSONL handler that degrades safely on I/O errors."""


@dataclass(frozen=True)
class LoggingState:
    """Summary of active operational logging handlers and file configuration."""

    log_level: str
    log_file_path: Path | None
    console_enabled: bool
    file_enabled: bool
    console_handler: logging.Handler | None
    file_handler: logging.Handler | None
    file_init_error: str | None = None


def shutdown_logging(*, logger_name: str = "") -> None:
    """Remove and close all Orbi-managed handlers on ``logger_name``."""
    target = logging.getLogger(logger_name) if logger_name else logging.getLogger()
    kept: list[logging.Handler] = []
    for handler in list(target.handlers):
        if getattr(handler, "_orbi_managed", False):
            try:
                handler.flush()
            except Exception:
                pass
            try:
                handler.close()
            except Exception:
                pass
        else:
            kept.append(handler)
    target.handlers[:] = kept


def configure_logging(
    settings: OrbiSettings | None = None,
    *,
    extra_secrets: Sequence[str] = (),
    logger_name: str = "",
) -> LoggingState:
    """Configure stdlib JSON operational logging on root (or named) logger cleanly."""
    if settings is None:
        from orbi.config import get_settings

        resolved_settings = get_settings()
    else:
        resolved_settings = settings

    shutdown_logging(logger_name=logger_name)

    extracted = extract_secrets_from_settings(resolved_settings)
    register_log_secrets((*extracted, *extra_secrets))

    level_str = resolved_settings.log_level.upper()
    numeric_level = getattr(logging, level_str, logging.INFO)

    target = logging.getLogger(logger_name) if logger_name else logging.getLogger()
    target.setLevel(numeric_level)
    if logger_name:
        target.propagate = False

    json_formatter = StructuredJsonFormatter()

    console_handler: logging.Handler | None = None
    if resolved_settings.log_to_console:
        console_handler = logging.StreamHandler(sys.stderr)
        console_handler.setLevel(numeric_level)
        if resolved_settings.log_console_format == "json":
            console_handler.setFormatter(json_formatter)
        else:
            console_handler.setFormatter(HumanReadableConsoleFormatter())
            console_handler.addFilter(
                _PrettyConsoleNoiseFilter(allow_verbose=(numeric_level <= logging.DEBUG))
            )
        console_handler._orbi_managed = True  # type: ignore[attr-defined]
        target.addHandler(console_handler)

    file_handler: logging.Handler | None = None
    log_file_path: Path | None = None
    file_init_error: str | None = None

    if resolved_settings.log_to_file:
        candidate_dir = Path(resolved_settings.log_dir)
        candidate_file = candidate_dir / resolved_settings.log_file_name
        try:
            candidate_dir.mkdir(parents=True, exist_ok=True)
            if resolved_settings.log_rotation_mode == "time":
                file_handler = FailSafeTimedRotatingFileHandler(
                    candidate_file,
                    when="midnight",
                    interval=1,
                    backupCount=resolved_settings.log_backup_count,
                    encoding="utf-8",
                    utc=True,
                )
            else:
                file_handler = FailSafeRotatingFileHandler(
                    candidate_file,
                    maxBytes=resolved_settings.log_max_bytes,
                    backupCount=resolved_settings.log_backup_count,
                    encoding="utf-8",
                )
            file_handler.setLevel(numeric_level)
            file_handler.setFormatter(json_formatter)
            file_handler._orbi_managed = True  # type: ignore[attr-defined]
            target.addHandler(file_handler)
            log_file_path = candidate_file
        except Exception as exc:
            file_init_error = f"{type(exc).__name__}: {exc}"
            file_handler = None
            target.warning(
                "Persistent operational file logging disabled; continuing with console-only logging (%s)",
                file_init_error,
                extra={
                    "orbi_module": "LOGGING",
                    "orbi_event": "logging.file_init_failed",
                    "metadata": {"log_dir": str(candidate_dir)},
                },
            )

    if not logger_name:
        third_party_level = logging.DEBUG if numeric_level == logging.DEBUG else logging.WARNING
        for noisy_name in ("httpx", "httpcore", "httpcore.http11", "urllib3"):
            logging.getLogger(noisy_name).setLevel(third_party_level)
        logging.getLogger("orbi").setLevel(numeric_level)
        logging.getLogger("aiogram").setLevel(numeric_level)

    return LoggingState(
        log_level=level_str,
        log_file_path=log_file_path,
        console_enabled=console_handler is not None,
        file_enabled=file_handler is not None,
        console_handler=console_handler,
        file_handler=file_handler,
        file_init_error=file_init_error,
    )


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    message: str,
    *,
    module: str | None = None,
    task_id: UUID | str | None = None,
    trace_id: UUID | str | None = None,
    correlation_id: UUID | str | None = None,
    duration_ms: float | None = None,
    metadata: Mapping[str, Any] | None = None,
    exc_info: Any = None,
) -> None:
    """Emit a structured operational log entry without copying caller-provided secrets."""
    if not logger.isEnabledFor(level):
        return
    extra: dict[str, Any] = {"orbi_event": event}
    if module is not None:
        extra["orbi_module"] = module
    if task_id is not None:
        extra["task_id"] = str(task_id)
    if trace_id is not None:
        extra["trace_id"] = str(trace_id)
    if correlation_id is not None:
        extra["correlation_id"] = str(correlation_id)
    if duration_ms is not None:
        extra["duration_ms"] = float(duration_ms)
    if metadata:
        extra["metadata"] = dict(metadata)
    logger.log(level, message, extra=extra, exc_info=exc_info)
