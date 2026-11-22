"""MOD-06: Central Agent Registry domain models."""

from __future__ import annotations

import re
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

_AGENT_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_TOOL_ID_RE = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")


class AgentKind(StrEnum):
    """Architectural role of a registered agent persona."""

    MANAGER = "MANAGER"
    SPECIALIST = "SPECIALIST"


class AgentStatus(StrEnum):
    """Lifecycle availability status in MOD-06."""

    ACTIVE = "ACTIVE"
    DISABLED = "DISABLED"


def _dedupe_nonempty_strings(values: Any, *, field_name: str) -> tuple[str, ...]:
    if values is None:
        return ()
    seen: set[str] = set()
    ordered: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        normalized = item.strip()
        if normalized not in seen:
            seen.add(normalized)
            ordered.append(normalized)
    return tuple(ordered)


class AgentDefinition(BaseModel):
    """Declarative metadata contract for a registered Orbi agent persona."""

    model_config = ConfigDict(frozen=True)

    agent_id: str
    display_name: str
    role_description: str
    agent_kind: AgentKind = AgentKind.SPECIALIST
    status: AgentStatus = AgentStatus.ACTIVE
    model_profile: str = "default"
    max_steps_per_turn: int = Field(default=8, ge=1)
    max_tokens_per_turn: int = Field(default=16000, ge=1)
    configured_tool_ids: tuple[str, ...] = ()
    configured_skill_ids: tuple[str, ...] = ()
    capabilities: tuple[str, ...] = ()
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @field_validator("agent_id")
    @classmethod
    def _validate_agent_id(cls, value: str) -> str:
        stripped = value.strip()
        if not _AGENT_ID_RE.match(stripped):
            raise ValueError(
                "agent_id must match ^[a-z][a-z0-9_-]{0,63}$ (e.g. 'notes_agent')"
            )
        return stripped

    @field_validator("display_name", "role_description", "model_profile")
    @classmethod
    def _validate_nonempty_text(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Field must not be empty or whitespace")
        return stripped

    @field_validator("configured_tool_ids", mode="before")
    @classmethod
    def _validate_configured_tool_ids(cls, value: Any) -> tuple[str, ...]:
        tools = _dedupe_nonempty_strings(value, field_name="configured_tool_ids")
        for tool_id in tools:
            if not _TOOL_ID_RE.match(tool_id):
                raise ValueError(
                    f"Invalid configured tool_id {tool_id!r}; expected dotted identifier"
                )
        return tools

    @field_validator("configured_skill_ids", mode="before")
    @classmethod
    def _validate_configured_skill_ids(cls, value: Any) -> tuple[str, ...]:
        return _dedupe_nonempty_strings(value, field_name="configured_skill_ids")

    @field_validator("capabilities", mode="before")
    @classmethod
    def _validate_capabilities(cls, value: Any) -> tuple[str, ...]:
        return _dedupe_nonempty_strings(value, field_name="capabilities")

    @property
    def openfga_principal(self) -> str:
        """Return OpenFGA typed entity identifier for this agent."""
        return f"agent:{self.agent_id}"
