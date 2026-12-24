"""MOD-04: Progressive, OpenFGA-filtered tool-family discovery (CM-2).

Reduces per-call tool-schema token overhead without creating a second tool registry or
bypassing MOD-07 / MOD-09 / MOD-08 governance:
- All grouping operates strictly over the live OpenFGA-filtered tool definitions returned
  by ``ToolDiscoveryService.discover_tools_for_agent``.
- Families are derived deterministically from the existing dotted tool namespace prefix
  (e.g. ``utility``, ``notes``, ``memory``, ``desktop``, ``browser``, ``calendar``).
- Startup exposes only appropriate initial authorized families plus a compact directory of
  deferred authorized families and the governed ``runtime.discover_tools`` control action.
- Unauthorized families never appear in the directory and can never be enabled.
- Selected families are monotonically additive during a task and bounded by a per-task
  discovery budget to prevent repeated discovery loops.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from orbi.modules.mod04_runtime.context_manager import TaskWorkingState
from orbi.modules.mod04_runtime.models import ToolSchemaSpec
from orbi.modules.mod04_runtime.prompts import PromptSection
from orbi.modules.mod07_tool_registry import ToolDefinition

RUNTIME_DISCOVER_TOOLS_ACTION = "runtime.discover_tools"
DEFAULT_INITIAL_TOOL_FAMILIES: tuple[str, ...] = ("utility", "notes", "memory")
DEFAULT_MAX_TOOL_DISCOVERY_CALLS_PER_TASK = 4
_MAX_FAMILIES_PER_DISCOVERY_CALL = 6

_KNOWN_FAMILY_DESCRIPTIONS: dict[str, str] = {
    "utility": "Core local utility tools (time/date)",
    "notes": "Personal notes and scratchpad lists",
    "memory": "MOD-10 long-term personal memory search and curation",
    "desktop": "Windows desktop Native/UIA/Vision automation and window management via Windows Companion",
    "fs": "Governed local filesystem inspection, search, text reading, safe copy/move/rename, and Recycle Bin delete/restore (Downloads, Documents, Desktop)",
    "process": "Governed Windows process inspection, CPU/memory metrics, waiting, and safe termination",
    "screen": "Governed desktop, window, and region screenshot capture with owner-scoped artifact refs",
    "browser": "Playwright web browser navigation, extraction, screenshots, and form actions",
}

_GOAL_PREACTIVATE_PATTERNS: dict[str, re.Pattern[str]] = {
    "desktop": re.compile(
        r"\b(notepad|calculator|calc(?:\.exe)?|task\s*manager|taskmgr(?:\.exe)?|"
        r"file\s*explorer|explorer(?:\.exe)?|microsoft\s*edge|msedge|vs\s*code|vscode|"
        r"docker\s*desktop|antigravity|desktop|windows|window|currently\s+open|"
        r"running\s+apps?|open\s+apps?|close\s+window|minimize|maximize|restore\s+window|"
        r"move\s+window|resize\s+window|uia|companion|gui|win32|"
        r"launch\s+app|visual\s+button|canvas)\b",
        re.IGNORECASE,
    ),
    "fs": re.compile(
        r"\b(downloads?|documents?|desktop\s+folder|most\s+recent(?:ly)?\s+(?:modified\s+)?file|"
        r"latest\s+file|newest\s+file|recent\s+files?|files?\s+in|list\s+files|folder|directory|"
        r"file\s+metadata|search\s+(?:for\s+)?files?|find\s+files?|read\s+(?:the\s+)?file|"
        r"copy\s+(?:the\s+)?(?:file|folder|directory)|move\s+(?:the\s+)?(?:file|folder|directory)|"
        r"rename\s+(?:the\s+)?(?:file|folder|directory)|delete\s+(?:the\s+)?(?:file|folder|directory)|"
        r"recycle\s*bin|restore\s+(?:the\s+)?(?:file|folder|directory))\b",
        re.IGNORECASE,
    ),
    "process": re.compile(
        r"\b(process(?:es)?|pid|cpu\s+usage|memory\s+usage|ram\s+usage|terminate\s+process|"
        r"kill\s+process|running\s+process(?:es)?|process\s+metrics|wait\s+for\s+process)\b",
        re.IGNORECASE,
    ),
    "screen": re.compile(
        r"\b(screenshot|screen\s*shot|capture\s+(?:the\s+)?(?:screen|desktop|window|region|monitor)|"
        r"take\s+a?\s*screenshot|monitors?|displays?)\b",
        re.IGNORECASE,
    ),
    "browser": re.compile(
        r"(https?://|\b(browser|website|webpage|web page|playwright|storefront|checkout|web form)\b)",
        re.IGNORECASE,
    ),
}


def extract_tool_family(tool_id: str) -> str:
    """Deterministically map a dotted ``tool_id`` to its lowercase namespace family."""
    cleaned = str(tool_id or "").strip().lower()
    if "." in cleaned:
        prefix = cleaned.split(".", 1)[0].strip()
        if prefix:
            return prefix
    return cleaned or "general"


def parse_initial_tool_families(raw: str | Sequence[str] | None) -> tuple[str, ...]:
    """Parse a comma-separated string or sequence of family names into a canonical sorted tuple."""
    if raw is None:
        return DEFAULT_INITIAL_TOOL_FAMILIES
    if isinstance(raw, str):
        items = [part.strip().lower() for part in raw.split(",") if part.strip()]
    else:
        items = [str(part).strip().lower() for part in raw if str(part).strip()]
    return tuple(dict.fromkeys(items))


def group_authorized_tools_by_family(
    authorized_tools: Sequence[ToolDefinition],
) -> dict[str, tuple[ToolDefinition, ...]]:
    """Group OpenFGA-authorized ``ToolDefinition``s deterministically by namespace family."""
    buckets: dict[str, list[ToolDefinition]] = {}
    for tool in authorized_tools:
        family = extract_tool_family(tool.tool_id)
        buckets.setdefault(family, []).append(tool)
    return {
        family: tuple(sorted(tools, key=lambda t: (t.tool_id, t.tool_version)))
        for family, tools in sorted(buckets.items(), key=lambda kv: kv[0])
    }


def _families_referenced_by_working_state(
    working_state: TaskWorkingState | None,
) -> set[str]:
    if working_state is None:
        return set()
    families: set[str] = set()
    for step in working_state.completed_steps:
        families.add(extract_tool_family(step.tool_id))
    for unc in working_state.uncertain_outcomes:
        families.add(extract_tool_family(unc.tool_id))
    for err in working_state.significant_errors:
        families.add(extract_tool_family(err.tool_id))
    for appr in working_state.pending_approvals:
        if appr.tool_id:
            families.add(extract_tool_family(appr.tool_id))
    return families


def select_initial_tool_families(
    *,
    authorized_by_family: Mapping[str, Sequence[ToolDefinition]],
    goal: str,
    base_initial_families: Sequence[str] = DEFAULT_INITIAL_TOOL_FAMILIES,
    working_state: TaskWorkingState | None = None,
    previously_enabled_families: Sequence[str] = (),
    progressive_enabled: bool = True,
) -> tuple[str, ...]:
    """Deterministically select the active subset of OpenFGA-authorized tool families.

    - When ``progressive_enabled`` is ``False``, enables every authorized family.
    - Otherwise enables only:
      1. Authorized core families in ``base_initial_families`` (default: utility, notes, memory),
      2. Authorized families already enabled earlier in the task (monotonic additive),
      3. Authorized families referenced by reconstructed ``TaskWorkingState`` receipts/approvals
         (ensuring crash/restart recovery preserves needed schemas), and
      4. Narrow high-precision intent-matched authorized families (``desktop`` / ``browser``)
         when explicitly requested in ``goal``.
    """
    authorized_keys = set(authorized_by_family.keys())
    if not authorized_keys:
        return ()
    if not progressive_enabled:
        return tuple(sorted(authorized_keys))

    selected: set[str] = set()
    for fam in base_initial_families:
        cleaned = str(fam).strip().lower()
        if cleaned in authorized_keys:
            selected.add(cleaned)

    for fam in previously_enabled_families:
        cleaned = str(fam).strip().lower()
        if cleaned in authorized_keys:
            selected.add(cleaned)

    for fam in _families_referenced_by_working_state(working_state):
        if fam in authorized_keys:
            selected.add(fam)

    goal_text = str(goal or "")
    if goal_text:
        for fam, pattern in _GOAL_PREACTIVATE_PATTERNS.items():
            if fam in authorized_keys and pattern.search(goal_text):
                selected.add(fam)

    return tuple(sorted(selected))


def build_runtime_discover_tools_tool_spec(
    deferred_families: Sequence[str],
) -> ToolSchemaSpec:
    """Build compact provider-independent schema for ``runtime.discover_tools``."""
    fam_preview = ", ".join(sorted({str(f).strip().lower() for f in deferred_families if str(f).strip()}))
    desc = (
        "Enable full schemas for one or more deferred authorized tool families listed in "
        "[Available Tool Families] so they can be called on the next step. "
        "Do not call for families already enabled."
    )
    if fam_preview:
        desc = f"{desc} Deferred families: {fam_preview}."
    return ToolSchemaSpec(
        tool_id=RUNTIME_DISCOVER_TOOLS_ACTION,
        tool_version="1.0.0",
        display_name="Discover Tool Families",
        description=desc,
        sensitivity_tier="RUNTIME_CONTROL",
        input_schema={
            "type": "object",
            "required": ["families"],
            "additionalProperties": False,
            "properties": {
                "families": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": _MAX_FAMILIES_PER_DISCOVERY_CALL,
                    "items": {"type": "string"},
                    "description": "List of deferred authorized tool family names to enable.",
                },
            },
        },
        include_target_resource=False,
    )


def build_tool_family_directory_section(
    *,
    authorized_by_family: Mapping[str, Sequence[ToolDefinition]],
    enabled_families: Sequence[str],
) -> PromptSection | None:
    """Build a compact deterministic directory of deferred OpenFGA-authorized tool families.

    Returns ``None`` when no authorized tool families are deferred so prompts remain compact
    and byte-for-byte invariant when all authorized families are already active.
    """
    enabled_set = {str(f).strip().lower() for f in enabled_families}
    deferred_keys = sorted(f for f in authorized_by_family.keys() if f not in enabled_set)
    if not deferred_keys:
        return None

    lines: list[str] = [
        "Additional authorized tool families are deferred to keep context compact. "
        "Do NOT call deferred tools directly before enabling their family; "
        f"call `{RUNTIME_DISCOVER_TOOLS_ACTION}(families=[...])` first so their schemas become "
        "available on the next step (never reload already enabled families):"
    ]
    for fam in deferred_keys:
        tools = tuple(authorized_by_family[fam])
        summary = _KNOWN_FAMILY_DESCRIPTIONS.get(fam)
        if summary:
            lines.append(f"- {fam} ({len(tools)} tools): {summary}")
        else:
            first_desc = tools[0].description.strip()[:90] if tools else fam
            lines.append(f"- {fam} ({len(tools)} tools): {first_desc}")

    return PromptSection(
        title="Available Tool Families",
        content="\n".join(lines),
    )


@dataclass(frozen=True)
class DiscoverToolsOutcome:
    """Result of executing a governed ``runtime.discover_tools`` runtime control action."""

    status: str
    updated_enabled_families: tuple[str, ...]
    newly_enabled_families: tuple[str, ...]
    already_enabled_families: tuple[str, ...]
    rejected_families: tuple[str, ...]
    enabled_tool_ids: tuple[str, ...]
    payload: dict[str, Any]


def handle_discover_tools_call(
    *,
    raw_args: Any,
    authorized_by_family: Mapping[str, Sequence[ToolDefinition]],
    currently_enabled_families: Sequence[str],
    discovery_calls_used: int,
    max_discovery_calls: int = DEFAULT_MAX_TOOL_DISCOVERY_CALLS_PER_TASK,
) -> DiscoverToolsOutcome:
    """Validate and apply a bounded, monotonic, OpenFGA-filtered tool-family discovery call.

    Never reveals whether a rejected family exists for another tenant/user/agent.
    """
    enabled_set = {
        str(f).strip().lower()
        for f in currently_enabled_families
        if str(f).strip().lower() in authorized_by_family
    }
    current_sorted = tuple(sorted(enabled_set))

    if int(discovery_calls_used) >= max(1, int(max_discovery_calls)):
        payload = {
            "status": "DISCOVERY_BUDGET_EXCEEDED",
            "newly_enabled_families": [],
            "already_enabled_families": list(current_sorted),
            "rejected_families": [],
            "enabled_families": list(current_sorted),
            "error": (
                f"Tool-family discovery call limit reached ({max_discovery_calls} per task). "
                "Proceed using currently enabled tools or answer directly."
            ),
        }
        return DiscoverToolsOutcome(
            status="DISCOVERY_BUDGET_EXCEEDED",
            updated_enabled_families=current_sorted,
            newly_enabled_families=(),
            already_enabled_families=current_sorted,
            rejected_families=(),
            enabled_tool_ids=(),
            payload=payload,
        )

    if not isinstance(raw_args, Mapping):
        payload = {
            "status": "INVALID_ARGUMENTS",
            "error": "runtime.discover_tools arguments must be an object with 'families'.",
            "enabled_families": list(current_sorted),
        }
        return DiscoverToolsOutcome(
            status="INVALID_ARGUMENTS",
            updated_enabled_families=current_sorted,
            newly_enabled_families=(),
            already_enabled_families=(),
            rejected_families=(),
            enabled_tool_ids=(),
            payload=payload,
        )

    raw_families = raw_args.get("families")
    if (
        not isinstance(raw_families, list)
        or not (1 <= len(raw_families) <= _MAX_FAMILIES_PER_DISCOVERY_CALL)
        or any(not isinstance(item, str) or not item.strip() for item in raw_families)
    ):
        payload = {
            "status": "INVALID_ARGUMENTS",
            "error": (
                f"'families' must be a list of 1 to {_MAX_FAMILIES_PER_DISCOVERY_CALL} "
                "non-empty family name strings."
            ),
            "enabled_families": list(current_sorted),
        }
        return DiscoverToolsOutcome(
            status="INVALID_ARGUMENTS",
            updated_enabled_families=current_sorted,
            newly_enabled_families=(),
            already_enabled_families=(),
            rejected_families=(),
            enabled_tool_ids=(),
            payload=payload,
        )

    requested = list(dict.fromkeys(item.strip().lower() for item in raw_families))
    newly_enabled: list[str] = []
    already_enabled: list[str] = []
    rejected: list[str] = []
    enabled_tool_ids: list[str] = []

    for fam in requested:
        if fam not in authorized_by_family:
            rejected.append(fam)
        elif fam in enabled_set:
            already_enabled.append(fam)
        else:
            newly_enabled.append(fam)
            enabled_set.add(fam)
            enabled_tool_ids.extend(t.tool_id for t in authorized_by_family[fam])

    updated_sorted = tuple(sorted(enabled_set))
    enabled_tool_ids_sorted = tuple(sorted(dict.fromkeys(enabled_tool_ids)))

    if newly_enabled:
        status = "ENABLED" if not rejected else "PARTIALLY_ENABLED"
    elif already_enabled and not rejected:
        status = "ALREADY_ENABLED"
    else:
        status = "UNAUTHORIZED_OR_UNKNOWN_FAMILY"

    payload = {
        "status": status,
        "newly_enabled_families": newly_enabled,
        "already_enabled_families": already_enabled,
        "rejected_families": rejected,
        "enabled_tool_ids": list(enabled_tool_ids_sorted),
        "enabled_families": list(updated_sorted),
        "remaining_deferred_families": sorted(
            f for f in authorized_by_family.keys() if f not in enabled_set
        ),
    }
    if already_enabled and not newly_enabled:
        payload["message"] = (
            "Requested family/families are already enabled in this task; do not call "
            "runtime.discover_tools again for them."
        )
    elif rejected and not newly_enabled:
        payload["error"] = (
            "Requested tool family is not authorized or unavailable in this scope."
        )

    return DiscoverToolsOutcome(
        status=status,
        updated_enabled_families=updated_sorted,
        newly_enabled_families=tuple(newly_enabled),
        already_enabled_families=tuple(already_enabled),
        rejected_families=tuple(rejected),
        enabled_tool_ids=enabled_tool_ids_sorted,
        payload=payload,
    )
