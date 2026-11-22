"""MOD-07: Central Tool Registry domain models and JSON Schema validators."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any

import jsonschema
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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
            "metadata": self.metadata,
        }
