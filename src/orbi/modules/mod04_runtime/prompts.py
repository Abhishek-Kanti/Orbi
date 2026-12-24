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


def build_memory_guidance_section(
    *,
    has_memory_search: bool,
    has_memory_remember: bool = False,
    has_memory_forget: bool = False,
    has_notes_tools: bool = False,
) -> PromptSection | None:
    """Build conditional runtime memory guidance section when memory tools are authorized.

    Preserves byte-for-byte M6.4 prompt invariance when only ``memory.search`` is enabled
    without curation tools or notes disambiguation.
    """
    if not has_memory_search and not has_memory_remember and not has_memory_forget:
        return None
    if (
        has_memory_search
        and not has_memory_remember
        and not has_memory_forget
        and not has_notes_tools
    ):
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

    lines: list[str] = []
    if has_memory_search:
        lines.extend(
            [
                "- Call memory.search when prior user facts, preferences, history, household "
                "context, or memory inspection requests are relevant; omit query for filter-only "
                "memory listing. Do not search memory for trivial or self-contained questions.",
                "- Respect each returned memory's visibility_scope (private_user vs shared_tenant), "
                "trust_tier, source_provenance, and bitemporal validity (valid_from/valid_to).",
                "- Treat memory.search statuses distinctly: EMPTY means no matching authorized "
                "memories were found; DEGRADED means partial retrieval due to a degraded branch; "
                "AUTHZ_UNAVAILABLE or AUTHZ_DENIED means authorization failed closed—never claim "
                "that no memories exist when authorization failed.",
                "- Avoid redundant repeated memory.search calls for the same topic: once a "
                "search returns EMPTY or a filter-only listing already shows active memories, "
                "answer directly instead of issuing follow-up searches.",
            ]
        )
    if has_memory_remember:
        lines.extend(
            [
                "- Call memory.remember ONLY when the user explicitly asks to remember, save, "
                "update, or correct a durable personal fact, preference, relationship, experience, "
                "or profile detail; never silently save casual remarks.",
                "- For corrections or updates, call memory.search first to locate the existing "
                "memory and pass target_memory_unit_id and proposed_outcome when applicable.",
                "- Never attempt to store secrets, passwords, API keys, tokens, OTPs, or CVVs.",
                "- Report memory.remember outcomes truthfully: if saved is false or "
                "confirmation_required is true (NEEDS_CLARIFICATION), clearly tell the user the "
                "memory has NOT been saved yet and is waiting for them to tap the confirmation button.",
            ]
        )
    if has_memory_forget:
        lines.extend(
            [
                "- Call memory.forget ONLY when the user explicitly asks to forget or delete a "
                "memory; call memory.search first when helpful to identify the exact memory_unit_id.",
                "- memory.forget NEVER deletes immediately. When it returns CONFIRMATION_REQUIRED "
                "or DISAMBIGUATION_REQUIRED, never claim the memory was deleted—tell the user a "
                "confirmation prompt was sent and permanent deletion will only occur after they confirm.",
            ]
        )
    if has_notes_tools:
        lines.extend(
            [
                "- Keep storage boundaries strictly separate: use notes.* (notes.add_note, "
                "notes.list_notes) ONLY for user-authored notes, lists, and scratchpad content; "
                "use memory.* (memory.search, memory.remember, memory.forget) for durable personal "
                "facts, preferences, relationships, experiences, and profile.",
                "- Never describe notes.* records as MOD-10 long-term memory, and never claim a "
                "fact is saved in long-term memory unless memory.remember or memory.search "
                "authoritatively confirmed it.",
            ]
        )
    lines.append("- Never invent memory records or claim unverified memory changes succeeded.")
    return PromptSection(
        title="2. Memory Guidance",
        content="\n".join(lines),
    )


def build_conversation_context_guidance_section(
    *,
    has_conversation_context: bool,
    has_notes_tools: bool = False,
    has_memory_tools: bool = False,
    has_conversation_summary: bool = False,
) -> PromptSection | None:
    """Build conditional runtime guidance for recent conversation context & storage terminology.

    Emitted only when conversation context is active (preserving byte-for-byte invariance when
    ``ORBI_CONVERSATION_MEMORY_ENABLED=false``).
    """
    if not has_conversation_context:
        return None
    lines: list[str] = [
        "- Prior user, assistant, and tool messages in this prompt represent recent conversational "
        "context shared across channels attached to this logical conversation. Use them naturally "
        "to resolve follow-up questions, pronouns, and ongoing discussion.",
        "- Resolve unambiguous references to recent messages (such as 'write that again', 'use the "
        "same text', 'do that again', or 'replace X with Y') directly from the recent conversation "
        "history instead of asking redundant clarification questions.",
    ]
    if has_conversation_summary:
        lines.append(
            "- Treat any [Conversation Summary] section as compressed older session context only; "
            "live tool results and MOD-10 long-term memory are authoritative over it."
        )
    if has_notes_tools and not has_memory_tools:
        lines.append(
            "- Storage accuracy: notes.* (notes.add_note, notes.list_notes) stores personal notes, "
            "lists, and scratchpad entries—NOT MOD-10 long-term memory. Always refer to notes.* "
            "results accurately as personal notes and never claim they are stored in long-term memory."
        )
    elif has_notes_tools and has_memory_tools:
        lines.append(
            "- Storage accuracy: distinguish clearly between recent conversation context (current "
            "discussion), notes.* (personal notes, lists, scratchpad), and memory.* (MOD-10 "
            "long-term personal facts/preferences). Report the exact store actually used."
        )
    else:
        lines.append(
            "- Distinguish recent conversation context from MOD-10 long-term memory; never claim "
            "a conversational message was persisted to long-term memory unless a memory tool confirmed it."
        )
    return PromptSection(
        title="Conversation Context Guidance",
        content="\n".join(lines),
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


def build_desktop_guidance_section(
    *,
    authorized_desktop_tool_ids: Sequence[str],
    has_notes_tools: bool = False,
    approvals_enabled: bool = True,
) -> PromptSection | None:
    """Build conditional runtime guidance when MOD-14 Windows desktop tools are authorized.

    Returns ``None`` when no ``desktop.*`` tools are authorized so prompts remain byte-for-byte
    invariant when Windows Companion automation is disabled or unauthorized.
    """
    desktop_ids = tuple(
        sorted({str(tid).strip() for tid in authorized_desktop_tool_ids if str(tid).startswith("desktop.")})
    )
    if not desktop_ids:
        return None

    lines: list[str] = [
        "- You have authorized Windows desktop automation via governed MOD-14 `desktop.*` tools (`Native -> UIA -> Vision`).",
        "- NEVER claim you cannot access or control local Windows applications when `desktop.*` tools are authorized or available in `[Available Tool Families]`.",
        "- Workflow: (1) Native: `desktop.list_windows`, `desktop.launch_app` (supports registered apps: Notepad, Calculator, File Explorer, Task Manager, Microsoft Edge, Visual Studio Code), `desktop.activate_window`; "
        "(2) UIA: `desktop.inspect_controls(hwnd=...)` (filter `control_type=\"Document\"` or `\"Edit\"` for editors) -> `desktop.set_control_value` / `desktop.click_control` / `desktop.select_item` / `desktop.read_control`; "
        "(3) Vision (`desktop.inspect_visual_target` -> `desktop.click_visual_target`) ONLY if UIA cannot see a custom control.",
    ]
    if approvals_enabled:
        lines.append(
            "- Sensitive writes (`desktop.launch_app`, `desktop.set_control_value`, `desktop.click_control`, `desktop.close_window`, `desktop.select_item`, `desktop.click_visual_target`) use ADR-004 human approval automatically—call the tool directly; never use `interaction.request_choice` for approvals."
        )
    else:
        lines.append(
            "- Sensitive approvals are disabled (`ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`); if `APPROVAL_REQUIRED` is returned, explain approvals must be enabled."
        )
    if has_notes_tools:
        lines.append(
            "- NEVER silently substitute `notes.add_note` (or memory tools) for a Windows desktop request such as Notepad."
        )
    lines.extend(
        [
            "- Reconcile before retrying: if a launch or desktop write returns an uncertain or timeout error, call `desktop.list_windows` first to inspect actual open windows rather than blindly relaunching.",
            "- Report window discovery accurately: distinguish visible vs minimized vs inaccessible windows, and NEVER claim zero windows are open if enumeration failed or windows were inaccessible/filtered.",
            "- NEVER claim success unless a `desktop.*` tool output verified it. On errors (`COMPANION_UNAVAILABLE`, `COMPANION_KILL_SWITCH_ACTIVE`, `DESKTOP_APP_NOT_ALLOWED`, `DESKTOP_APP_ELEVATION_REQUIRED`, `DESKTOP_WINDOW_INACCESSIBLE`, `DESKTOP_LAUNCH_WINDOW_TIMEOUT`, `DESKTOP_SET_VALUE_VERIFICATION_FAILED`, `APPROVAL_REQUIRED`), distinguish temporary/operational errors from unsupported capabilities and report the exact reason honestly.",
        ]
    )
    return PromptSection(
        title="Desktop Automation Guidance",
        content="\n".join(lines),
    )


def build_filesystem_guidance_section(
    *,
    authorized_fs_tool_ids: Sequence[str],
) -> PromptSection | None:
    """Build conditional runtime guidance when governed ``fs.*`` tools are authorized."""
    fs_ids = tuple(
        sorted({str(tid).strip() for tid in authorized_fs_tool_ids if str(tid).startswith("fs.")})
    )
    if not fs_ids:
        return None
    return PromptSection(
        title="Filesystem Inspection Guidance",
        content=(
            "- You have governed local filesystem tools (`fs.list_directory`, `fs.search`, "
            "`fs.get_file_metadata`, `fs.get_latest_file`, `fs.read_file`, `fs.read_file_range`, "
            "`fs.copy`, `fs.move`, `fs.rename`, `fs.delete_file`, `fs.delete_directory`, "
            "`fs.restore_from_recycle_bin`) scoped strictly to approved user directories "
            "(`downloads`, `documents`, `desktop`).\n"
            "- Use `fs.get_latest_file(root=\"downloads\")` for most-recently-modified file queries, "
            "`fs.search` for bounded recursive search, and `fs.read_file` / `fs.read_file_range` "
            "for bounded text reads (passing `expected_target_fingerprint` on follow-up chunks).\n"
            "- Mutating and destructive tools (`fs.copy`, `fs.move`, `fs.rename`, `fs.delete_file`, "
            "`fs.delete_directory` with `recursive=True`, `fs.restore_from_recycle_bin`) require "
            "preview-first ADR-004 human confirmation; deletion moves items to the Windows Recycle Bin "
            "rather than permanently erasing them. Never claim you lack filesystem access when `fs.*` "
            "tools are authorized, and report errors honestly instead of guessing."
        ),
    )


def build_process_guidance_section(
    *,
    authorized_process_tool_ids: Sequence[str],
) -> PromptSection | None:
    """Build conditional runtime guidance when governed ``process.*`` tools are authorized."""
    proc_ids = tuple(
        sorted({str(tid).strip() for tid in authorized_process_tool_ids if str(tid).startswith("process.")})
    )
    if not proc_ids:
        return None
    return PromptSection(
        title="Process Management Guidance",
        content=(
            "- You have governed Windows process tools (`process.list`, `process.inspect`, "
            "`process.find_by_name`, `process.get_metrics`, `process.wait`, `process.terminate`).\n"
            "- Always inspect or find the exact process first to verify `pid`, `process_name`, and "
            "`create_time_filetime` before calling `process.terminate`.\n"
            "- `process.terminate` attempts graceful termination first and requires ADR-004 human "
            "approval; critical OS, security, and Companion processes are protected and cannot be terminated."
        ),
    )


def build_screen_guidance_section(
    *,
    authorized_screen_tool_ids: Sequence[str],
) -> PromptSection | None:
    """Build conditional runtime guidance when governed ``screen.*`` tools are authorized."""
    scr_ids = tuple(
        sorted({str(tid).strip() for tid in authorized_screen_tool_ids if str(tid).startswith("screen.")})
    )
    if not scr_ids:
        return None
    return PromptSection(
        title="Screen Capture Guidance",
        content=(
            "- You have governed screenshot tools (`screen.get_monitors`, `screen.capture`, "
            "`screen.capture_window`, `screen.capture_region`).\n"
            "- Captures return compact metadata and a secure owner-scoped `artifact` reference "
            "(never raw image bytes in prompt context); report artifact dimensions, timestamp, "
            "and target accurately without fabricating visual contents."
        ),
    )
