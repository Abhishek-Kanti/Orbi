"""MOD-07: Central Tool Registry domain models and JSON Schema validators."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

import jsonschema
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from orbi.security.canonical import sha256_canonical_json, validate_json_value

_TOOL_ID_RE = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
_SEMVER_RE = re.compile(
    r"^(?P<major>0|[1-9]\d*)\.(?P<minor>0|[1-9]\d*)\.(?P<patch>0|[1-9]\d*)"
    r"(?:-(?P<pre>[0-9A-Za-z.-]+))?(?:\+(?P<build>[0-9A-Za-z.-]+))?$"
)


class ToolStatus(StrEnum):
    """Registry availability state for a pinned ``(tool_id, tool_version)``."""

    ACTIVE = "ACTIVE"
    DEPRECATED = "DEPRECATED"
    DISABLED = "DISABLED"


class AdapterType(StrEnum):
    """Typed execution adapter category routed via MOD-08."""

    NATIVE_PYTHON = "NATIVE_PYTHON"
    API_SDK = "API_SDK"
    AUTOMATION_PLATFORM = "AUTOMATION_PLATFORM"
    PLAYWRIGHT_RPC = "PLAYWRIGHT_RPC"
    WINDOWS_COMPANION = "WINDOWS_COMPANION"
    MCP_CLIENT = "MCP_CLIENT"
    SKILL_SCRIPT = "SKILL_SCRIPT"


class IsolationZone(StrEnum):
    """Target execution zone (Clarification E / HLD Section A.3)."""

    ZONE_1_API = "ZONE_1_API"
    ZONE_1_AUTOMATION = "ZONE_1_AUTOMATION"
    ZONE_2_BROWSER = "ZONE_2_BROWSER"
    ZONE_2_SANDBOX = "ZONE_2_SANDBOX"
    ZONE_3_WINDOWS = "ZONE_3_WINDOWS"
    FUTURE_IOT = "FUTURE_IOT"


class SensitivityTier(StrEnum):
    """Static tool risk classification used by MOD-07 and MOD-08 HITL gates."""

    READ_ONLY = "READ_ONLY"
    LOW_RISK_WRITE = "LOW_RISK_WRITE"
    SENSITIVE_WRITE = "SENSITIVE_WRITE"
    IRREVERSIBLE = "IRREVERSIBLE"


class ExternalIdempotencyMode(StrEnum):
    """Crash/unknown-outcome reconciliation capability (HLD Section C.1 / C.2)."""

    PROVIDER_IDEMPOTENCY_KEY = "PROVIDER_IDEMPOTENCY_KEY"
    RECONCILABLE_READ_PROBE = "RECONCILABLE_READ_PROBE"
    NON_IDEMPOTENT_NO_RECONCILE = "NON_IDEMPOTENT_NO_RECONCILE"


class ResourceRelation(StrEnum):
    """Minimum OpenFGA ``resource`` relation required for Stage-2 execution checks."""

    READER = "reader"
    WRITER = "writer"
    APPROVER = "approver"
    OWNER = "owner"


class VerificationPolicy(StrEnum):
    """Declarative postcondition verification requirement for a registered tool."""

    NONE = "NONE"
    BEST_EFFORT = "BEST_EFFORT"
    REQUIRED = "REQUIRED"


class VerificationMethod(StrEnum):
    """Deterministic V1 verification mechanism for step or goal evidence."""

    READ_BACK_PROBE = "READ_BACK_PROBE"
    RECEIPT_ASSERTION = "RECEIPT_ASSERTION"
    EVIDENCE_PRESENCE = "EVIDENCE_PRESENCE"


PostconditionAssertionKind = Literal[
    "exists",
    "equals",
    "contains",
    "sha256_matches",
    "non_empty",
    "provider_ref_present",
]

_EXPECTED_VALUE_REQUIRED_ASSERTION_KINDS: frozenset[str] = frozenset(
    {"equals", "contains", "sha256_matches"}
)
_ALLOWED_PROBE_ARG_PREFIXES: tuple[str, ...] = ("action_args.", "action_output.")
_MAX_VERIFICATION_RETRY_DELAYS = 5
_MAX_VERIFICATION_RETRY_DELAY_MS = 10_000
_MAX_UNVERIFIABLE_REASON_CHARS = 500


def parse_semver(version: str) -> tuple[int, int, int, int, str]:
    """Parse SemVer 2.0.0 into a deterministic sort key (stable release > prerelease)."""
    match = _SEMVER_RE.match(version.strip())
    if not match:
        raise ValueError(f"Invalid semantic version: {version!r}")
    major = int(match.group("major"))
    minor = int(match.group("minor"))
    patch = int(match.group("patch"))
    pre = match.group("pre") or ""
    is_stable = 1 if not pre else 0
    return (major, minor, patch, is_stable, pre)


class PostconditionAssertion(BaseModel):
    """Deterministic postcondition check evaluated against probe or receipt output."""

    model_config = ConfigDict(frozen=True)

    kind: PostconditionAssertionKind
    probe_field: str
    expected_from: Literal["action_args", "action_output", "literal"] | None = None
    expected_path_or_value: Any = None

    @field_validator("probe_field")
    @classmethod
    def _validate_probe_field(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("probe_field must not be empty or whitespace")
        return stripped

    @model_validator(mode="after")
    def _validate_assertion_consistency(self) -> PostconditionAssertion:
        if self.kind in _EXPECTED_VALUE_REQUIRED_ASSERTION_KINDS:
            if self.expected_from is None:
                raise ValueError(
                    f"expected_from is required when assertion kind is {self.kind!r}"
                )
        if self.expected_from in ("action_args", "action_output"):
            if (
                not isinstance(self.expected_path_or_value, str)
                or not self.expected_path_or_value.strip()
            ):
                raise ValueError(
                    f"expected_path_or_value must be a non-empty path string when "
                    f"expected_from is {self.expected_from!r}"
                )
        elif self.expected_from == "literal":
            if self.expected_path_or_value is None and self.kind in _EXPECTED_VALUE_REQUIRED_ASSERTION_KINDS:
                raise ValueError(
                    f"expected_path_or_value must not be None for literal {self.kind!r} assertion"
                )
            validate_json_value(self.expected_path_or_value, allow_floats=True)
        elif self.expected_path_or_value is not None:
            raise ValueError(
                "expected_path_or_value must be None when expected_from is None"
            )
        return self


class ToolVerificationSpec(BaseModel):
    """Version-pinned deterministic verification contract attached to a ``ToolDefinition``."""

    model_config = ConfigDict(frozen=True)

    policy: VerificationPolicy = VerificationPolicy.NONE
    method: VerificationMethod | None = None
    probe_tool_id: str | None = None
    probe_tool_version: str | None = None
    probe_arg_mapping: dict[str, str] = Field(default_factory=dict)
    assertions: tuple[PostconditionAssertion, ...] = ()
    retry_delays_ms: tuple[int, ...] = (0, 500)
    unverifiable_reason: str | None = None

    @field_validator("probe_tool_id")
    @classmethod
    def _validate_probe_tool_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not _TOOL_ID_RE.match(stripped):
            raise ValueError(
                f"Invalid verification_spec.probe_tool_id {value!r}; "
                "expected dotted lowercase namespace (e.g. 'notes.list_notes')"
            )
        return stripped

    @field_validator("probe_tool_version")
    @classmethod
    def _validate_probe_tool_version(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        parse_semver(stripped)
        return stripped

    @field_validator("probe_arg_mapping")
    @classmethod
    def _validate_probe_arg_mapping(cls, value: Mapping[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        for raw_key, raw_src in value.items():
            key = str(raw_key).strip()
            src = str(raw_src).strip()
            if not key:
                raise ValueError("probe_arg_mapping keys must be non-empty strings")
            if not any(
                src.startswith(prefix) and len(src) > len(prefix)
                for prefix in _ALLOWED_PROBE_ARG_PREFIXES
            ):
                raise ValueError(
                    f"Invalid probe_arg_mapping source {raw_src!r} for key {key!r}; "
                    "expected 'action_args.<field>' or 'action_output.<field>'"
                )
            cleaned[key] = src
        return cleaned

    @field_validator("retry_delays_ms", mode="before")
    @classmethod
    def _validate_retry_delays(cls, value: Any) -> tuple[int, ...]:
        if value is None:
            return ()
        delays: list[int] = []
        for item in value:
            if isinstance(item, bool) or not isinstance(item, int):
                raise ValueError("retry_delays_ms entries must be integers")
            if item < 0 or item > _MAX_VERIFICATION_RETRY_DELAY_MS:
                raise ValueError(
                    f"retry_delays_ms entries must be between 0 and {_MAX_VERIFICATION_RETRY_DELAY_MS}"
                )
            delays.append(item)
        if len(delays) > _MAX_VERIFICATION_RETRY_DELAYS:
            raise ValueError(
                f"retry_delays_ms supports at most {_MAX_VERIFICATION_RETRY_DELAYS} entries"
            )
        return tuple(delays)

    @field_validator("unverifiable_reason")
    @classmethod
    def _validate_unverifiable_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("unverifiable_reason must not be empty or whitespace when provided")
        if len(stripped) > _MAX_UNVERIFIABLE_REASON_CHARS:
            raise ValueError(
                f"unverifiable_reason exceeds maximum length of {_MAX_UNVERIFIABLE_REASON_CHARS} chars"
            )
        return stripped

    @model_validator(mode="after")
    def _validate_spec_consistency(self) -> ToolVerificationSpec:
        if self.policy == VerificationPolicy.NONE:
            if self.method is not None:
                raise ValueError("method must be None when verification policy is NONE")
            if self.probe_tool_id is not None:
                raise ValueError("probe_tool_id must be None when verification policy is NONE")
            if self.probe_tool_version is not None:
                raise ValueError("probe_tool_version must be None when verification policy is NONE")
            if self.probe_arg_mapping:
                raise ValueError("probe_arg_mapping must be empty when verification policy is NONE")
            if self.assertions:
                raise ValueError("assertions must be empty when verification policy is NONE")
            return self

        if self.policy == VerificationPolicy.REQUIRED and self.method is None:
            raise ValueError("method is required when verification policy is REQUIRED")

        if self.policy == VerificationPolicy.BEST_EFFORT and self.method is None:
            if (
                self.probe_tool_id is not None
                or self.probe_tool_version is not None
                or self.probe_arg_mapping
                or self.assertions
            ):
                raise ValueError(
                    "probe_tool_id, probe_tool_version, probe_arg_mapping, and assertions "
                    "require an explicit method"
                )
            if self.unverifiable_reason is None:
                raise ValueError(
                    "BEST_EFFORT verification policy with no method requires unverifiable_reason"
                )
            return self

        assert self.method is not None
        if self.method == VerificationMethod.READ_BACK_PROBE:
            if self.probe_tool_id is None:
                raise ValueError("probe_tool_id is required for READ_BACK_PROBE verification")
            if self.probe_tool_version is None:
                raise ValueError("probe_tool_version is required for READ_BACK_PROBE verification")
            if not self.assertions:
                raise ValueError("READ_BACK_PROBE verification requires at least one assertion")
            if not self.retry_delays_ms:
                raise ValueError("READ_BACK_PROBE verification requires at least one retry delay entry")
        elif self.method == VerificationMethod.RECEIPT_ASSERTION:
            if self.probe_tool_id is not None:
                raise ValueError("probe_tool_id must be None for RECEIPT_ASSERTION verification")
            if self.probe_tool_version is not None:
                raise ValueError("probe_tool_version must be None for RECEIPT_ASSERTION verification")
            if self.probe_arg_mapping:
                raise ValueError("probe_arg_mapping must be empty for RECEIPT_ASSERTION verification")
            if not self.assertions:
                raise ValueError("RECEIPT_ASSERTION verification requires at least one assertion")
        elif self.method == VerificationMethod.EVIDENCE_PRESENCE:
            if self.probe_tool_id is not None:
                raise ValueError("probe_tool_id must be None for EVIDENCE_PRESENCE verification")
            if self.probe_tool_version is not None:
                raise ValueError("probe_tool_version must be None for EVIDENCE_PRESENCE verification")
            if self.probe_arg_mapping:
                raise ValueError("probe_arg_mapping must be empty for EVIDENCE_PRESENCE verification")
        return self


def _dedupe_field_names(values: Any, *, field_name: str) -> tuple[str, ...]:
    if values is None:
        return ()
    seen: set[str] = set()
    ordered: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        stripped = item.strip()
        if stripped not in seen:
            seen.add(stripped)
            ordered.append(stripped)
    return tuple(ordered)


class ToolDefinition(BaseModel):
    """Version-pinned tool metadata contract stored in ``orbi_app.tool_definitions``."""

    model_config = ConfigDict(frozen=True)

    tool_id: str
    tool_version: str
    status: ToolStatus = ToolStatus.ACTIVE
    display_name: str
    description: str
    adapter_type: AdapterType
    isolation_zone: IsolationZone
    sensitivity_tier: SensitivityTier
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
    semantic_argument_fields: tuple[str, ...] = ()
    volatile_argument_fields: tuple[str, ...] = ()
    idempotent: bool = False
    external_idempotency_mode: ExternalIdempotencyMode = (
        ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE
    )
    idempotency_window_seconds: int | None = Field(default=None, gt=0)
    reconciliation_probe_tool_id: str | None = None
    timeout_ms: int = Field(default=30000, ge=100)
    rate_limit_bucket: str | None = None
    required_resource_relation: ResourceRelation = ResourceRelation.READER
    verification_spec: ToolVerificationSpec | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @model_validator(mode="before")
    @classmethod
    def _default_resource_relation(cls, data: Any) -> Any:
        if isinstance(data, Mapping) and data.get("required_resource_relation") is None:
            copied = dict(data)
            tier_raw = copied.get("sensitivity_tier")
            tier_val = tier_raw.value if isinstance(tier_raw, SensitivityTier) else str(tier_raw)
            copied["required_resource_relation"] = (
                ResourceRelation.READER
                if tier_val == SensitivityTier.READ_ONLY.value
                else ResourceRelation.WRITER
            )
            return copied
        return data

    @field_validator("tool_id")
    @classmethod
    def _validate_tool_id(cls, value: str) -> str:
        stripped = value.strip()
        if not _TOOL_ID_RE.match(stripped):
            raise ValueError(
                f"Invalid tool_id {value!r}; expected dotted lowercase namespace (e.g. 'notes.list_notes')"
            )
        return stripped

    @field_validator("tool_version")
    @classmethod
    def _validate_tool_version(cls, value: str) -> str:
        stripped = value.strip()
        parse_semver(stripped)
        return stripped

    @field_validator("display_name", "description")
    @classmethod
    def _validate_nonempty_text(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Field must not be empty or whitespace")
        return stripped

    @field_validator("input_schema", "output_schema")
    @classmethod
    def _validate_json_schema(cls, value: Any) -> dict[str, Any]:
        if not isinstance(value, dict):
            raise ValueError("JSON schema must be a mapping/object")
        try:
            jsonschema.Draft202012Validator.check_schema(value)
        except jsonschema.SchemaError as exc:
            raise ValueError(f"Invalid JSON Schema Draft 2020-12: {exc.message}") from exc
        return value

    @field_validator("semantic_argument_fields", mode="before")
    @classmethod
    def _validate_semantic_fields(cls, value: Any) -> tuple[str, ...]:
        return _dedupe_field_names(value, field_name="semantic_argument_fields")

    @field_validator("volatile_argument_fields", mode="before")
    @classmethod
    def _validate_volatile_fields(cls, value: Any) -> tuple[str, ...]:
        return _dedupe_field_names(value, field_name="volatile_argument_fields")

    @model_validator(mode="after")
    def _validate_contract_consistency(self) -> ToolDefinition:
        overlap = set(self.semantic_argument_fields) & set(self.volatile_argument_fields)
        if overlap:
            raise ValueError(
                f"semantic_argument_fields and volatile_argument_fields overlap: {sorted(overlap)}"
            )
        if self.external_idempotency_mode == ExternalIdempotencyMode.RECONCILABLE_READ_PROBE:
            probe = (self.reconciliation_probe_tool_id or "").strip()
            if not _TOOL_ID_RE.match(probe):
                raise ValueError(
                    "reconciliation_probe_tool_id must be a valid tool_id when "
                    "external_idempotency_mode is RECONCILABLE_READ_PROBE"
                )
        elif self.reconciliation_probe_tool_id is not None:
            probe = self.reconciliation_probe_tool_id.strip()
            if not _TOOL_ID_RE.match(probe):
                raise ValueError(f"Invalid reconciliation_probe_tool_id {probe!r}")
        if (
            self.verification_spec is not None
            and self.verification_spec.probe_tool_id is not None
            and self.verification_spec.probe_tool_id == self.tool_id
        ):
            raise ValueError(
                f"verification_spec.probe_tool_id cannot reference the tool itself ({self.tool_id!r})"
            )
        return self

    @property
    def openfga_object(self) -> str:
        """Return OpenFGA ``tool`` object reference for this tool."""
        return f"tool:{self.tool_id}"

    def validate_arguments(self, arguments: Mapping[str, Any]) -> None:
        """Validate candidate tool call arguments against pinned ``input_schema``."""
        if not isinstance(arguments, Mapping):
            raise TypeError(f"arguments must be a mapping, got {type(arguments).__name__}")
        jsonschema.Draft202012Validator(self.input_schema).validate(dict(arguments))

    def immutable_contract_payload(self) -> dict[str, Any]:
        """Return version-pinned fields that cannot change without bumping ``tool_version``."""
        return {
            "tool_id": self.tool_id,
            "tool_version": self.tool_version,
            "display_name": self.display_name,
            "description": self.description,
            "adapter_type": self.adapter_type.value,
            "isolation_zone": self.isolation_zone.value,
            "sensitivity_tier": self.sensitivity_tier.value,
            "input_schema": self.input_schema,
            "output_schema": self.output_schema,
            "semantic_argument_fields": list(self.semantic_argument_fields),
            "volatile_argument_fields": list(self.volatile_argument_fields),
            "idempotent": self.idempotent,
            "external_idempotency_mode": self.external_idempotency_mode.value,
            "idempotency_window_seconds": self.idempotency_window_seconds,
            "reconciliation_probe_tool_id": self.reconciliation_probe_tool_id,
            "timeout_ms": self.timeout_ms,
            "rate_limit_bucket": self.rate_limit_bucket,
            "required_resource_relation": self.required_resource_relation.value,
            "verification_spec": (
                self.verification_spec.model_dump(mode="json")
                if self.verification_spec is not None
                else None
            ),
            "metadata": self.metadata,
        }

    def contract_fingerprint(self) -> str:
        """Return deterministic SHA-256 fingerprint over the immutable version-pinned contract."""
        return sha256_canonical_json(self.immutable_contract_payload(), allow_floats=True)
