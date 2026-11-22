"""Stage 1 typed normalization and Stage 2 RFC 8785 (JCS) canonicalization utilities.

Provides deterministic JSON canonicalization backed by ``trailofbits/rfc8785`` and
SHA-256 hashing for idempotency keys and policy/approval fingerprints.
"""

from __future__ import annotations

import hashlib
import hmac
import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import rfc8785


def normalize_uuid(value: UUID | str) -> str:
    """Validate and return lowercase canonical hyphenated UUID string."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ValueError("UUID string must not be empty")
        return str(UUID(stripped))
    raise TypeError(f"Expected UUID or str, got {type(value).__name__}")


def normalize_utc_timestamp(dt: datetime) -> str:
    """Normalize an aware datetime to canonical UTC RFC 3339 without losing fractional seconds.

    Naive datetimes are rejected because silent local-timezone assumptions can alias
    distinct real-world instants or break cross-timezone determinism. Fractional seconds
    are preserved cleanly whenever ``microsecond != 0``.
    """
    if not isinstance(dt, datetime):
        raise TypeError(f"Expected datetime, got {type(dt).__name__}")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware (naive datetime is rejected)")

    utc_dt = dt.astimezone(timezone.utc)
    iso_naive = utc_dt.replace(tzinfo=None).isoformat(timespec="auto")
    return f"{iso_naive}Z"


def validate_json_value(
    value: Any,
    *,
    allow_floats: bool = False,
    _path: str = "$",
) -> None:
    """Recursively verify that ``value`` consists solely of allowed JSON primitives.

    Per Stage 2 strict validation:
    - Dictionary keys must be ``str``.
    - Floats are rejected by default (``allow_floats=False``) to avoid floating-point
      ambiguity across platforms and runtimes; when enabled, non-finite values
      (``NaN``, ``Infinity``, ``-Infinity``) are always rejected.
    - Non-JSON native types (``tuple``, ``set``, ``bytes``, ``datetime``, ``UUID``, etc.)
      must be normalized explicitly in Stage 1 before Stage 2 canonicalization.
    """
    if value is None or isinstance(value, (bool, str)):
        return

    if isinstance(value, int):
        return

    if isinstance(value, float):
        if not allow_floats:
            raise ValueError(
                f"Floating-point values are disallowed at {_path} unless allow_floats=True"
            )
        if not math.isfinite(value):
            raise ValueError(f"Non-finite float value is disallowed at {_path}: {value!r}")
        return

    if isinstance(value, list):
        for idx, item in enumerate(value):
            validate_json_value(item, allow_floats=allow_floats, _path=f"{_path}[{idx}]")
        return

    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(
                    f"Dictionary key must be str at {_path}, got {type(key).__name__}"
                )
            validate_json_value(item, allow_floats=allow_floats, _path=f"{_path}.{key}")
        return

    raise TypeError(
        f"Unsupported non-JSON value at {_path}: {type(value).__name__} "
        "(perform Stage 1 normalization before Stage 2 canonicalization)"
    )


def _to_plain_json(value: Any) -> Any:
    """Recursively convert generic Mapping wrappers into plain dicts for rfc8785."""
    if isinstance(value, Mapping):
        return {k: _to_plain_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_plain_json(item) for item in value]
    return value


def canonicalize_json_bytes(value: Any, *, allow_floats: bool = False) -> bytes:
    """Validate and canonicalize ``value`` to UTF-8 RFC 8785 bytes."""
    validate_json_value(value, allow_floats=allow_floats)
    return rfc8785.dumps(_to_plain_json(value))


def canonicalize_json(value: Any, *, allow_floats: bool = False) -> str:
    """Validate and canonicalize ``value`` to a UTF-8 RFC 8785 string."""
    return canonicalize_json_bytes(value, allow_floats=allow_floats).decode("utf-8")


def sha256_canonical_json(value: Any, *, allow_floats: bool = False) -> str:
    """Return lowercase hexadecimal SHA-256 digest of RFC 8785 canonical JSON bytes."""
    canonical_bytes = canonicalize_json_bytes(value, allow_floats=allow_floats)
    return hashlib.sha256(canonical_bytes).hexdigest()


def compute_canonical_arguments_hash(
    arguments: Mapping[str, Any],
    *,
    semantic_fields: Sequence[str] = (),
    volatile_fields: Sequence[str] = (),
) -> str:
    """Compute SHA-256 over canonical RFC 8785 semantic tool arguments (CON-10).

    If ``semantic_fields`` is non-empty, only keys listed in ``semantic_fields`` and
    present in ``arguments`` are hashed. Otherwise, all argument keys except those in
    ``volatile_fields`` are hashed.
    """
    if not isinstance(arguments, Mapping):
        raise TypeError(f"arguments must be a mapping, got {type(arguments).__name__}")

    if semantic_fields:
        filtered = {k: arguments[k] for k in semantic_fields if k in arguments}
    elif volatile_fields:
        excluded = set(volatile_fields)
        filtered = {k: v for k, v in arguments.items() if k not in excluded}
    else:
        filtered = dict(arguments)

    return sha256_canonical_json(filtered, allow_floats=True)


def compute_step_action_idempotency_key(
    *,
    tenant_id: UUID | str,
    task_id: UUID | str,
    execution_id: UUID | str,
    logical_step_id: str,
    tool_id: str,
    tool_version: str,
    canonical_arguments_hash: str,
    target_resource: str,
    approval_id: UUID | str | None = None,
) -> str:
    """Compute stable logical ``action_idempotency_key`` across crashes and retries (HLD §C.2).

    Worker IDs, ``claim_epoch``, ``attempt_count``, ``resume_token_id``, and recovery
    generations are intentionally excluded so retries preserve byte-for-byte identity.
    """
    for name, val in (
        ("logical_step_id", logical_step_id),
        ("tool_id", tool_id),
        ("tool_version", tool_version),
        ("canonical_arguments_hash", canonical_arguments_hash),
        ("target_resource", target_resource),
    ):
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"{name} must be a non-empty string")

    envelope = {
        "schema": "orbi.step_action_idempotency.v1",
        "tenant_id": normalize_uuid(tenant_id),
        "task_id": normalize_uuid(task_id),
        "execution_id": normalize_uuid(execution_id),
        "logical_step_id": logical_step_id,
        "tool_id": tool_id,
        "tool_version": tool_version,
        "canonical_arguments_hash": canonical_arguments_hash,
        "target_resource": target_resource,
        "approval_id": normalize_uuid(approval_id) if approval_id is not None else None,
    }
    return sha256_canonical_json(envelope, allow_floats=False)


def compute_action_idempotency_key(
    *,
    tenant_id: UUID | str,
    task_id: UUID | str,
    step_id: str,
    tool_id: str,
    action_args: Mapping[str, Any],
    attempt_index: int = 0,
    allow_floats: bool = False,
) -> str:
    """Compute a deterministic SHA-256 idempotency key for an action invocation envelope."""
    if not isinstance(step_id, str) or not step_id.strip():
        raise ValueError("step_id must be a non-empty string")
    if not isinstance(tool_id, str) or not tool_id.strip():
        raise ValueError("tool_id must be a non-empty string")
    if isinstance(attempt_index, bool) or not isinstance(attempt_index, int) or attempt_index < 0:
        raise ValueError("attempt_index must be a non-negative integer")
    if not isinstance(action_args, Mapping):
        raise TypeError(f"action_args must be a mapping, got {type(action_args).__name__}")

    envelope = {
        "schema": "orbi.action_idempotency.v1",
        "tenant_id": normalize_uuid(tenant_id),
        "task_id": normalize_uuid(task_id),
        "step_id": step_id,
        "tool_id": tool_id,
        "attempt_index": attempt_index,
        "args": dict(action_args),
    }
    return sha256_canonical_json(envelope, allow_floats=allow_floats)


def compute_approval_binding_digest(
    *,
    approval_id: UUID | str,
    user_id: str,
    task_id: UUID | str,
    execution_id: UUID | str,
    tool_id: str,
    tool_version: str,
    canonical_arguments_hash: str,
    target_resource: str,
    policy_version: int,
    expires_at: datetime,
    automation_generation: int | None = None,
) -> str:
    """Compute SHA-256 digest over the immutable ADR-004 approval binding payload."""
    for name, val in (
        ("user_id", user_id),
        ("tool_id", tool_id),
        ("tool_version", tool_version),
        ("canonical_arguments_hash", canonical_arguments_hash),
        ("target_resource", target_resource),
    ):
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"{name} must be a non-empty string")
    if isinstance(policy_version, bool) or not isinstance(policy_version, int) or policy_version < 1:
        raise ValueError("policy_version must be a positive integer")
    if automation_generation is not None and (
        isinstance(automation_generation, bool)
        or not isinstance(automation_generation, int)
        or automation_generation < 0
    ):
        raise ValueError("automation_generation must be None or a non-negative integer")

    envelope = {
        "schema": "orbi.adr004.approval_binding.v1",
        "approval_id": normalize_uuid(approval_id),
        "user_id": user_id,
        "task_id": normalize_uuid(task_id),
        "execution_id": normalize_uuid(execution_id),
        "automation_generation": automation_generation,
        "tool_id": tool_id,
        "tool_version": tool_version,
        "canonical_arguments_hash": canonical_arguments_hash,
        "target_resource": target_resource,
        "policy_version": policy_version,
        "expires_at": normalize_utc_timestamp(expires_at),
    }
    return sha256_canonical_json(envelope, allow_floats=False)


def compute_approval_hmac(*, binding_digest: str, secret: bytes | str) -> str:
    """Compute lowercase hexadecimal HMAC-SHA256 tag over an ADR-004 ``binding_digest``."""
    if not isinstance(binding_digest, str) or not binding_digest.strip():
        raise ValueError("binding_digest must be a non-empty string")
    key_bytes = secret.encode("utf-8") if isinstance(secret, str) else secret
    if not isinstance(key_bytes, (bytes, bytearray)) or len(key_bytes) == 0:
        raise ValueError("HMAC secret must be non-empty bytes or str")
    return hmac.new(bytes(key_bytes), binding_digest.encode("utf-8"), hashlib.sha256).hexdigest()


def verify_approval_hmac(
    *,
    binding_digest: str,
    signature_hmac: str,
    secret: bytes | str,
) -> bool:
    """Constant-time verification of an ADR-004 ``signature_hmac``."""
    if not isinstance(signature_hmac, str) or not signature_hmac:
        return False
    expected = compute_approval_hmac(binding_digest=binding_digest, secret=secret)
    return hmac.compare_digest(expected, signature_hmac)
