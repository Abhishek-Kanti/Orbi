"""MOD-04: Deterministic, provider-independent Markdown prompt loader and composer.

Loads the version-controlled core system prompt from Markdown on disk, computes a
deterministic SHA-256 content hash for operational observability, and composes the
runtime system message from the agent definition, core prompt, and future dynamic
sections (memories, task instructions, skills, authorized tool descriptions).
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from orbi.modules.mod06_agent_registry import AgentDefinition

DEFAULT_CORE_SYSTEM_PROMPT_PATH: Path = (
    Path(__file__).resolve().parents[2] / "prompts" / "core_system.md"
)
MAX_PROMPT_BYTES: int = 64 * 1024

_PROMPT_VERSION_HEADER_RE = re.compile(
    r"^\s*<!--\s*prompt_version\s*:\s*([A-Za-z0-9._-]+)\s*-->\s*$"
)


class PromptLoadError(RuntimeError):
    """Raised when a required prompt Markdown file is missing, unreadable, or invalid."""


@dataclass(frozen=True)
class LoadedPrompt:
    """Validated, normalized prompt loaded from a version-controlled Markdown file."""

    name: str
    version: str
    content: str
    content_hash: str
    source_path: Path


@dataclass(frozen=True)
class PromptSection:
    """Structured runtime section appended after the core system prompt (e.g. memories, skills)."""

    title: str
    content: str


def _parse_prompt_markdown(raw_text: str, *, path: Path) -> tuple[str, str]:
    """Normalize line endings, extract optional version header, and validate non-empty body."""
    normalized = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")

    version = "unversioned"
    start_idx = 0
    while start_idx < len(lines) and not lines[start_idx].strip():
        start_idx += 1

    if start_idx < len(lines):
        match = _PROMPT_VERSION_HEADER_RE.match(lines[start_idx])
        if match is not None:
            version = match.group(1)
            start_idx += 1

    body = "\n".join(lines[start_idx:]).strip()
    if not body:
        raise PromptLoadError(f"Prompt file is empty after header stripping: {path}")
    return version, body


class PromptLoader:
    """Small, deterministic loader and composer for Orbi's core system prompt."""

    def __init__(
        self,
        core_prompt_path: Path | str | None = None,
        *,
        max_bytes: int = MAX_PROMPT_BYTES,
    ) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be > 0")
        self._core_prompt_path = (
            Path(core_prompt_path)
            if core_prompt_path is not None
            else DEFAULT_CORE_SYSTEM_PROMPT_PATH
        )
        self._max_bytes = int(max_bytes)
        self._cached_core: LoadedPrompt | None = None

    @property
    def core_prompt_path(self) -> Path:
        """Resolved filesystem path to the core system prompt Markdown file."""
        return self._core_prompt_path

    def load_core_system_prompt(self, *, force_reload: bool = False) -> LoadedPrompt:
        """Load, validate, and hash the core system prompt deterministically."""
        if self._cached_core is not None and not force_reload:
            return self._cached_core

        path = self._core_prompt_path
        if not path.exists():
            raise PromptLoadError(f"Core system prompt file not found: {path}")
        if not path.is_file():
            raise PromptLoadError(f"Core system prompt path is not a regular file: {path}")

        try:
            raw_bytes = path.read_bytes()
        except OSError as exc:
            raise PromptLoadError(f"Failed to read core system prompt file {path}: {exc}") from exc

        if len(raw_bytes) > self._max_bytes:
            raise PromptLoadError(
                f"Core system prompt file exceeds maximum allowed size "
                f"({len(raw_bytes)} > {self._max_bytes} bytes): {path}"
            )

        try:
            raw_text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PromptLoadError(
                f"Core system prompt file is not valid UTF-8 ({path}): {exc}"
            ) from exc

        version, content = _parse_prompt_markdown(raw_text, path=path)
        content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
        loaded = LoadedPrompt(
            name=path.stem,
            version=version,
            content=content,
            content_hash=content_hash,
            source_path=path.resolve(),
        )
        self._cached_core = loaded
        return loaded

    def compose_system_prompt(
        self,
        *,
        agent: AgentDefinition,
        sections: Sequence[PromptSection] = (),
    ) -> tuple[str, LoadedPrompt]:
        """Compose the provider-independent runtime system prompt message.

        Preserves the exact v0.1 `[1. System Role]` format when ``sections`` is empty,
        while allowing future runtime composition of memories, task instructions,
        skills, and authorized tool descriptions without a template engine.
        """
        core = self.load_core_system_prompt()
        parts: list[str] = [
            (
                "[1. System Role]\n"
                f"Agent: {agent.display_name} (agent_id={agent.agent_id})\n"
                f"Role: {agent.role_description}\n"
                f"{core.content}"
            )
        ]
        for section in sections:
            title = section.title.strip()
            body = section.content.strip()
            if title and body:
                parts.append(f"[{title}]\n{body}")
        return "\n\n".join(parts), core

    @staticmethod
    def append_sections(
        base_prompt: str,
        sections: Sequence[PromptSection],
    ) -> str:
        """Append non-empty ``PromptSection`` blocks without mutating ``base_prompt`` when empty."""
        extras: list[str] = []
        for section in sections:
            title = section.title.strip()
            body = section.content.strip()
            if title and body:
                extras.append(f"[{title}]\n{body}")
        if not extras:
            return base_prompt
        return "\n\n".join([base_prompt, *extras])


def build_memory_guidance_section(*, has_memory_search: bool) -> PromptSection | None:
    """Build conditional runtime memory guidance section only when ``memory.search`` is authorized."""
    if not has_memory_search:
        return None
    return PromptSection(
        title="2. Memory Guidance",
        content=(
            "- Call memory.search only when prior user facts, preferences, history, or "
            "household context are relevant to the request; do not search memory for trivial "
            "or self-contained questions.\n"
            "- Respect each returned memory's visibility_scope (private_user vs shared_tenant), "
            "trust_tier, source_provenance, and bitemporal validity (valid_from/valid_to).\n"
            "- Treat memory.search statuses distinctly: EMPTY means no matching authorized "
            "memories were found; DEGRADED means partial retrieval due to a degraded branch; "
            "AUTHZ_UNAVAILABLE or AUTHZ_DENIED means authorization failed closed—never claim "
            "that no memories exist when authorization failed.\n"
            "- Never invent memory records or perform automatic background memory writes."
        ),
    )


def build_interactive_choice_guidance_section(
    *,
    supports_interactive_choices: bool,
) -> PromptSection | None:
    """Build conditional runtime guidance for structured user choice prompts."""
    if not supports_interactive_choices:
        return None
    return PromptSection(
        title="Interactive Choice Guidance",
        content=(
            "- Call interaction.request_choice ONLY when the user explicitly asks to choose, "
            "pick, or select from options interactively, OR when completing the active request "
            "genuinely requires the user to select one concrete option from 2 to 20 bounded choices.\n"
            "- NEVER call interaction.request_choice for ordinary informational lists, "
            "recommendations, examples, comparisons, summaries, or open-ended questions—respond "
            "with normal formatted text instead.\n"
            "- NEVER use interaction.request_choice to request approval for sensitive or "
            "irreversible actions; approvals are enforced separately by the runtime.\n"
            "- Do not combine interaction.request_choice with write, sensitive, or side-effecting "
            "tool calls in the same step; gather read-only information first or sequence actions "
            "in separate steps."
        ),
    )
