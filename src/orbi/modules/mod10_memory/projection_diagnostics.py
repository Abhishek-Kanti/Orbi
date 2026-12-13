"""MOD-10 M6.7 Stage 3: Structured error categorization and diagnostic sanitization.

Treats every diagnostic string (``last_error``, ``prior_last_error``, operator ``reason``,
and inspect DTO summaries) as untrusted:
1. Primary defense: classify exceptions into ``GraphProjectionErrorCategory`` and omit raw
   ``str(exc)`` completely for unclassified/unexpected exceptions.
2. Secondary defense (defense-in-depth): strip control/BiDi characters, bound pre-regex input
   size, redact credentials/tokens/JWTs/headers/query-secrets/payload fragments, and enforce
   strict per-field length caps.

Residual limitation: pattern-based redaction cannot guarantee 100% detection of arbitrary
unstructured prose or custom proprietary secret formats; callers must never interpolate
memory plaintext, prompts, or credentials into domain exception messages.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from enum import StrEnum
from uuid import UUID

from orbi.logging_config import sanitize_log_text
from orbi.modules.mod10_memory.errors import (
    GraphProjectionAdapterConflictError,
    GraphProjectionAdapterError,
    GraphProjectionAdapterUnavailableError,
    GraphProjectionError,
    LeaseBudgetExceededError,
    MemoryDeletionError,
    MemoryProjectionDecommissionError,
    MemoryProjectionLifecycleError,
    MemoryProjectionLiveVerificationMismatchError,
    MemoryProjectionRebuildError,
    MemoryProjectionRepairError,
)
from orbi.modules.mod10_memory.ports import (
    ProjectionAbsenceReport,
    ProjectionEmptyReport,
)
from orbi.modules.mod15_audit.redaction import REDACTED

_RAW_INPUT_CEILING = 4096
MAX_LAST_ERROR_LEN = 256
MAX_PRIOR_LAST_ERROR_LEN = 200
MIN_OPERATOR_REASON_LEN = 3
MAX_OPERATOR_REASON_LEN = 256
MAX_REPLAY_HISTORY_ENTRIES = 10

_CONTROL_AND_BIDI_RE = re.compile(
    r"[\x00-\x1f\x7f-\x9f\u200e\u200f\u202a-\u202e\u2066-\u2069]"
)
_WHITESPACE_RUN_RE = re.compile(r"\s+")
_JWT_RE = re.compile(
    r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b"
)
_HTTP_CREDENTIAL_HEADER_RE = re.compile(
    r"(?i)\b(Authorization|Proxy-Authorization|Cookie|Set-Cookie|X-Api-Key)\s*:\s*([^\s,;]+(?:\s+[^\s,;]+)?)"
)
_QUERY_SECRET_RE = re.compile(
    r"(?i)([?&](?:token|key|api_key|apikey|secret|password|passwd|sig|signature|auth)=)[^&\s]+"
)
_EMBEDDED_PAYLOAD_KV_RE = re.compile(
    r"""(?i)(['"]?(?:content|summary|prompt|prompts|messages|document_content|memory_content|attributes|payload)['"]?\s*[:=]\s*)(?:"[^"]*"|'[^']*'|\{[^}]*\}|\[[^\]]*\])"""
)
_OPAQUE_TOKEN_CANDIDATE_RE = re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9+/_=-]{40,}(?![A-Za-z0-9_-])")
_CATEGORY_PREFIX_RE = re.compile(r"^\[([A-Z0-9_]+)\]\s*(.*)$")


class GraphProjectionErrorCategory(StrEnum):
    """Closed structured error categories for Stage 3 graph projection operations."""

    ADAPTER_UNAVAILABLE = "ADAPTER_UNAVAILABLE"
    ADAPTER_TIMEOUT = "ADAPTER_TIMEOUT"
    ADAPTER_CONFLICT = "ADAPTER_CONFLICT"
    ADAPTER_INVALID_RESPONSE = "ADAPTER_INVALID_RESPONSE"
    LEASE_BUDGET_EXCEEDED = "LEASE_BUDGET_EXCEEDED"
    STALE_OR_CANCELLED = "STALE_OR_CANCELLED"
    MALFORMED_EVENT_METADATA = "MALFORMED_EVENT_METADATA"
    MISSING_GENERATION_ID = "MISSING_GENERATION_ID"
    GENERATION_SEALED = "GENERATION_SEALED"
    DB_ERROR = "DB_ERROR"
    INTERNAL_ERROR = "INTERNAL_ERROR"


_VALID_CATEGORY_VALUES: frozenset[str] = frozenset(c.value for c in GraphProjectionErrorCategory)

_ALLOWLISTED_DOMAIN_EXCEPTIONS: tuple[type[BaseException], ...] = (
    GraphProjectionAdapterUnavailableError,
    GraphProjectionAdapterConflictError,
    GraphProjectionAdapterError,
    LeaseBudgetExceededError,
    MemoryProjectionDecommissionError,
    MemoryProjectionLifecycleError,
    MemoryProjectionLiveVerificationMismatchError,
    MemoryProjectionRebuildError,
    MemoryProjectionRepairError,
    MemoryDeletionError,
    GraphProjectionError,
)


_SNAKE_CASE_IDENTIFIER_RE = re.compile(r"^(?:[a-z]+(?:_[a-z]+)+|[A-Z]+(?:_[A-Z]+)+)$")


def _redact_opaque_token(match: re.Match[str]) -> str:
    token = match.group(0)
    # Preserve pure ASCII snake_case / UPPER_SNAKE_CASE domain error identifiers (zero digits/mixed-case/token punctuation).
    if _SNAKE_CASE_IDENTIFIER_RE.fullmatch(token):
        return token
    # Avoid redacting pure ASCII CamelCase identifiers; target high-entropy tokens containing digits or token punctuation.
    if any(ch.isdigit() or ch in "+/_=-" for ch in token):
        return "[REDACTED_OPAQUE_TOKEN]"
    return token


def _normalize_untrusted_text(raw: str) -> str:
    bounded = str(raw)[:_RAW_INPUT_CEILING]
    no_ctrl = _CONTROL_AND_BIDI_RE.sub(" ", bounded)
    return _WHITESPACE_RUN_RE.sub(" ", no_ctrl).strip()


def sanitize_projection_diagnostic_text(
    raw: str,
    *,
    max_length: int = MAX_LAST_ERROR_LEN,
) -> str:
    """Normalize control/BiDi chars, redact secrets/payload fragments, and cap length."""
    if max_length <= 0:
        raise ValueError("max_length must be > 0")
    cleaned = _normalize_untrusted_text(raw)
    if not cleaned:
        return ""

    # Apply targeted redaction patterns first, then shared Orbi secret scrubber.
    cleaned = _JWT_RE.sub("[REDACTED_JWT]", cleaned)
    cleaned = _HTTP_CREDENTIAL_HEADER_RE.sub(rf"\1: {REDACTED}", cleaned)
    cleaned = _QUERY_SECRET_RE.sub(rf"\1{REDACTED}", cleaned)
    cleaned = _EMBEDDED_PAYLOAD_KV_RE.sub(r'\1"[REDACTED_PAYLOAD]"', cleaned)
    cleaned = sanitize_log_text(cleaned, max_string_len=_RAW_INPUT_CEILING)
    cleaned = _OPAQUE_TOKEN_CANDIDATE_RE.sub(_redact_opaque_token, cleaned)
    cleaned = _WHITESPACE_RUN_RE.sub(" ", cleaned).strip()

    if len(cleaned) > max_length:
        if max_length <= 3:
            return cleaned[:max_length]
        return f"{cleaned[: max_length - 3].rstrip()}..."
    return cleaned


def validate_and_sanitize_operator_reason(raw: str) -> str:
    """Validate and normalize an operator-provided reason, failing closed on secret patterns."""
    if not isinstance(raw, str):
        raise ValueError("Operator reason must be a string")
    normalized = _normalize_untrusted_text(raw)
    if len(normalized) < MIN_OPERATOR_REASON_LEN:
        raise ValueError(
            f"Operator reason must contain at least {MIN_OPERATOR_REASON_LEN} non-whitespace characters"
        )
    if len(normalized) > MAX_OPERATOR_REASON_LEN:
        raise ValueError(
            f"Operator reason must be at most {MAX_OPERATOR_REASON_LEN} characters"
        )
    redacted = sanitize_projection_diagnostic_text(
        normalized,
        max_length=MAX_OPERATOR_REASON_LEN,
    )
    if redacted != normalized:
        raise ValueError(
            "Operator reason rejected fail-closed: contains credential, token, or sensitive payload pattern"
        )
    return normalized


def classify_projection_exception(exc: BaseException) -> GraphProjectionErrorCategory:
    """Map an exception into the closed ``GraphProjectionErrorCategory`` taxonomy."""
    if isinstance(exc, GraphProjectionAdapterError) and exc.category in _VALID_CATEGORY_VALUES:
        return GraphProjectionErrorCategory(exc.category)
    if isinstance(exc, LeaseBudgetExceededError):
        return GraphProjectionErrorCategory.LEASE_BUDGET_EXCEEDED
    if isinstance(exc, TimeoutError):
        return GraphProjectionErrorCategory.ADAPTER_TIMEOUT
    if isinstance(exc, GraphProjectionAdapterUnavailableError):
        return GraphProjectionErrorCategory.ADAPTER_UNAVAILABLE
    if isinstance(exc, GraphProjectionAdapterConflictError):
        return GraphProjectionErrorCategory.ADAPTER_CONFLICT
    if isinstance(exc, GraphProjectionAdapterError):
        return GraphProjectionErrorCategory.ADAPTER_INVALID_RESPONSE
    if isinstance(exc, MemoryProjectionRepairError):
        return GraphProjectionErrorCategory.MALFORMED_EVENT_METADATA
    exc_mod = type(exc).__module__ or ""
    if exc_mod.startswith("psycopg"):
        return GraphProjectionErrorCategory.DB_ERROR
    return GraphProjectionErrorCategory.INTERNAL_ERROR


def format_projection_error(
    exc: BaseException,
    *,
    category: GraphProjectionErrorCategory | None = None,
    max_length: int = MAX_LAST_ERROR_LEN,
) -> tuple[GraphProjectionErrorCategory, str]:
    """Produce ``(category, bounded_sanitized_message)``; omits raw ``str(exc)`` for unexpected exceptions."""
    resolved = category or classify_projection_exception(exc)
    exc_name = type(exc).__name__
    if isinstance(exc, _ALLOWLISTED_DOMAIN_EXCEPTIONS):
        detail = sanitize_projection_diagnostic_text(str(exc), max_length=max_length)
        if detail:
            formatted = sanitize_projection_diagnostic_text(
                f"[{resolved.value}] {exc_name}: {detail}",
                max_length=max_length,
            )
        else:
            formatted = f"[{resolved.value}] {exc_name}"
        return resolved, formatted
    # Unclassified / unexpected third-party or DB driver exceptions: never persist raw str(exc).
    return resolved, sanitize_projection_diagnostic_text(
        f"[{resolved.value}] {exc_name}",
        max_length=max_length,
    )


def parse_and_resanitize_stored_error(
    raw_last_error: str | None,
    *,
    max_length: int = MAX_PRIOR_LAST_ERROR_LEN,
) -> tuple[str, str | None]:
    """Re-sanitize untrusted persisted ``last_error`` into ``(error_category, bounded_summary)``."""
    if raw_last_error is None:
        return GraphProjectionErrorCategory.INTERNAL_ERROR.value, None
    sanitized = sanitize_projection_diagnostic_text(raw_last_error, max_length=max_length)
    if not sanitized:
        return GraphProjectionErrorCategory.INTERNAL_ERROR.value, None
    match = _CATEGORY_PREFIX_RE.match(sanitized)
    if match is not None and match.group(1) in _VALID_CATEGORY_VALUES:
        return match.group(1), sanitized
    return GraphProjectionErrorCategory.INTERNAL_ERROR.value, sanitized


def validate_projection_absence_report(
    report: object,
    *,
    expected_projection_name: str,
    expected_generation_id: int,
    expected_tenant_id: UUID,
    expected_unit_ids: Sequence[UUID],
    required_tombstone_versions: Mapping[UUID, int] | None = None,
    require_resurrection_fence: bool = True,
) -> tuple[bool, str | None]:
    """Fail-closed validation of ``ProjectionAbsenceReport`` identity, counts, lineage, and optional resurrection fence."""
    if not isinstance(report, ProjectionAbsenceReport):
        return False, "ADAPTER_INVALID_RESPONSE: report is not a ProjectionAbsenceReport"
    if not isinstance(report.projection_name, str) or report.projection_name != expected_projection_name:
        return False, "ADAPTER_INVALID_RESPONSE: projection_name mismatch"
    if (
        not isinstance(report.generation_id, int)
        or isinstance(report.generation_id, bool)
        or report.generation_id != expected_generation_id
    ):
        return False, "ADAPTER_INVALID_RESPONSE: generation_id mismatch"
    if report.tenant_id != expected_tenant_id:
        return False, "ADAPTER_INVALID_RESPONSE: tenant_id mismatch"

    expected_set = set(expected_unit_ids)
    try:
        checked_set = set(report.checked_memory_unit_ids or ())
    except TypeError:
        return False, "ADAPTER_INVALID_RESPONSE: malformed checked_memory_unit_ids"
    if checked_set != expected_set:
        return False, "ADAPTER_INVALID_RESPONSE: checked_memory_unit_ids mismatch"

    if (
        not isinstance(report.remaining_assertion_count, int)
        or isinstance(report.remaining_assertion_count, bool)
        or report.remaining_assertion_count < 0
        or not isinstance(report.remaining_edge_source_count, int)
        or isinstance(report.remaining_edge_source_count, bool)
        or report.remaining_edge_source_count < 0
    ):
        return False, "ADAPTER_INVALID_RESPONSE: negative or invalid remaining counts"

    if not isinstance(report.remaining_unit_ids, (tuple, list, frozenset, set)):
        return False, "ADAPTER_INVALID_RESPONSE: malformed remaining_unit_ids"
    for rem_uid in report.remaining_unit_ids:
        if not isinstance(rem_uid, UUID) or rem_uid not in expected_set:
            return False, "ADAPTER_INVALID_RESPONSE: invalid or out-of-scope remaining_unit_ids entry"

    if report.absent is not True:
        return (
            False,
            f"ADAPTER_CONFLICT: projection retains {report.remaining_assertion_count} assertion(s) "
            f"and {report.remaining_edge_source_count} edge source(s) across "
            f"{len(report.remaining_unit_ids)} unit(s)",
        )

    if (
        report.remaining_assertion_count != 0
        or report.remaining_edge_source_count != 0
        or len(report.remaining_unit_ids) != 0
    ):
        return False, "ADAPTER_INVALID_RESPONSE: absent=True contradicts non-zero remaining facts"

    if not require_resurrection_fence:
        return True, None

    if report.fenced_against_resurrection is not True:
        return (
            False,
            "ADAPTER_CONFLICT: generation is not sealed and deletion tombstone fence is missing",
        )

    if report.generation_sealed is True:
        return True, None

    if len(report.missing_tombstone_unit_ids) != 0:
        return (
            False,
            "ADAPTER_INVALID_RESPONSE: fenced_against_resurrection=True contradicts missing_tombstone_unit_ids",
        )

    verified_map: dict[UUID, int] = {}
    for entry in report.verified_tombstone_versions:
        if not isinstance(entry, tuple) or len(entry) != 2:
            return False, "ADAPTER_INVALID_RESPONSE: malformed verified_tombstone_versions entry"
        uid, ver = entry
        if not isinstance(uid, UUID) or not isinstance(ver, int) or isinstance(ver, bool) or ver < 1:
            return False, "ADAPTER_INVALID_RESPONSE: invalid tombstone version entry"
        verified_map[uid] = max(verified_map.get(uid, 0), ver)

    req_map = required_tombstone_versions or {}
    for uid in expected_set:
        req_ver = req_map.get(uid)
        if req_ver is None or req_ver < 1:
            return False, "ADAPTER_INVALID_RESPONSE: missing required_tombstone_version for lineage unit"
        obs_ver = verified_map.get(uid)
        if obs_ver is None or obs_ver < req_ver:
            return (
                False,
                "ADAPTER_CONFLICT: verified tombstone version does not satisfy frozen v_del fence",
            )

    return True, None


def validate_projection_empty_report(
    report: object,
    *,
    expected_projection_name: str,
    expected_generation_id: int,
) -> tuple[bool, str | None]:
    """Fail-closed validation of ``ProjectionEmptyReport`` identity, permanent seal, and zero counts."""
    if not isinstance(report, ProjectionEmptyReport):
        return False, "ADAPTER_INVALID_RESPONSE: report is not a ProjectionEmptyReport"
    if not isinstance(report.projection_name, str) or report.projection_name != expected_projection_name:
        return False, "ADAPTER_INVALID_RESPONSE: projection_name mismatch"
    if (
        not isinstance(report.generation_id, int)
        or isinstance(report.generation_id, bool)
        or report.generation_id != expected_generation_id
    ):
        return False, "ADAPTER_INVALID_RESPONSE: generation_id mismatch"

    count_fields = (
        ("remaining_tenant_count", report.remaining_tenant_count),
        ("remaining_unit_count", report.remaining_unit_count),
        ("remaining_assertion_count", report.remaining_assertion_count),
        ("remaining_edge_source_count", report.remaining_edge_source_count),
        ("remaining_entity_count", report.remaining_entity_count),
        ("remaining_edge_count", report.remaining_edge_count),
    )
    for fname, val in count_fields:
        if not isinstance(val, int) or isinstance(val, bool) or val < 0:
            return False, f"ADAPTER_INVALID_RESPONSE: invalid {fname}"

    if report.generation_sealed is not True:
        return False, "ADAPTER_CONFLICT: generation is not permanently sealed"

    non_zero = [f"{fname}={val}" for fname, val in count_fields if val != 0]
    if report.empty is not True:
        return (
            False,
            f"GENERATION_NOT_EMPTY: remaining {', '.join(non_zero) if non_zero else 'facts detected'}",
        )
    if non_zero:
        return (
            False,
            f"ADAPTER_INVALID_RESPONSE: empty=True contradicts non-zero counts ({', '.join(non_zero)})",
        )
    return True, None
