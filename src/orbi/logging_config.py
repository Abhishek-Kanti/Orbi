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

    formatter = StructuredJsonFormatter()

    console_handler: logging.Handler | None = None
    if resolved_settings.log_to_console:
        console_handler = logging.StreamHandler(sys.stderr)
        console_handler.setLevel(numeric_level)
        console_handler.setFormatter(formatter)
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
            file_handler.setFormatter(formatter)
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
