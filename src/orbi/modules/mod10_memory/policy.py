"""MOD-10: Deterministic memory visibility & sharing policy (zero LLM / zero JEV dependency).

Separates visibility governance cleanly:
- LLM: extracts candidate facts, subjects, relationships, and optionally proposes visibility.
- MOD-10 (this policy): validates visibility deterministically; defaults every memory to
  ``PRIVATE_USER`` and forbids automatic sharing of sensitive memories.
- MOD-03: collects explicit user confirmation when sharing is proposed without authorization.
- MOD-09 (OpenFGA): enforces actual runtime read/curate/delete permissions.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from orbi.modules.mod10_memory.models import VisibilityScope


@dataclass(frozen=True)
class ApprovedSharingRule:
    """A narrowly scoped, previously approved household-sharing rule for a specific tenant."""

    rule_id: str
    tenant_id: UUID
    allowed_categories: frozenset[str]
    active: bool = True
    description: str = ""


@dataclass(frozen=True)
class VisibilityDecision:
    """Deterministic visibility classification result emitted by ``MemoryVisibilityPolicy``."""

    resolved_visibility: VisibilityScope
    sharing_basis: str | None
    requires_user_confirmation: bool
    reason: str


class MemoryVisibilityPolicy:
    """Deterministic policy defaulting all memories to ``PRIVATE_USER``.

    A memory may become ``SHARED_TENANT`` ONLY when:
    1. The contributor explicitly confirms sharing (``explicit_user_confirmation=True``), OR
    2. A previously approved, narrowly scoped ``ApprovedSharingRule`` for the exact
       ``tenant_id`` and ``category`` authorizes it AND ``is_sensitive`` is ``False``.

    Sensitive memories are NEVER automatically shared.
    """

    def __init__(self, approved_rules: Sequence[ApprovedSharingRule] = ()) -> None:
        self._rules: dict[tuple[UUID, str], ApprovedSharingRule] = {}
        for rule in approved_rules:
            self.register_rule(rule)

    def register_rule(self, rule: ApprovedSharingRule) -> None:
        """Register a narrowly scoped household-sharing rule for ``(tenant_id, rule_id)``."""
        cleaned_id = rule.rule_id.strip()
        if not cleaned_id:
            raise ValueError("rule_id must not be empty")
        if not rule.allowed_categories:
            raise ValueError("ApprovedSharingRule must declare at least one allowed_category")
        self._rules[(rule.tenant_id, cleaned_id)] = rule

    def evaluate(
        self,
        *,
        tenant_id: UUID,
        proposed_visibility: VisibilityScope | None = None,
        explicit_user_confirmation: bool = False,
        approved_sharing_rule_id: str | None = None,
        category: str | None = None,
        is_sensitive: bool = False,
        custom_reader_user_ids: Sequence[UUID] = (),
    ) -> VisibilityDecision:
        """Deterministically evaluate requested visibility without invoking any LLM."""
        target = proposed_visibility or VisibilityScope.PRIVATE_USER

        if target == VisibilityScope.PRIVATE_USER:
            return VisibilityDecision(
                resolved_visibility=VisibilityScope.PRIVATE_USER,
                sharing_basis=None,
                requires_user_confirmation=False,
                reason="DEFAULT_PRIVATE_USER",
            )

        if target == VisibilityScope.CUSTOM_ACL:
            if not custom_reader_user_ids:
                return VisibilityDecision(
                    resolved_visibility=VisibilityScope.PRIVATE_USER,
                    sharing_basis=None,
                    requires_user_confirmation=True,
                    reason="CUSTOM_ACL_REQUIRES_TARGET_READERS",
                )
            if not explicit_user_confirmation:
                return VisibilityDecision(
                    resolved_visibility=VisibilityScope.PRIVATE_USER,
                    sharing_basis=None,
                    requires_user_confirmation=True,
                    reason="CUSTOM_ACL_REQUIRES_EXPLICIT_CONFIRMATION",
                )
            return VisibilityDecision(
                resolved_visibility=VisibilityScope.CUSTOM_ACL,
                sharing_basis="EXPLICIT_USER_ACTION",
                requires_user_confirmation=False,
                reason="EXPLICIT_CUSTOM_ACL_CONFIRMED",
            )

        # target == VisibilityScope.SHARED_TENANT
        if explicit_user_confirmation:
            return VisibilityDecision(
                resolved_visibility=VisibilityScope.SHARED_TENANT,
                sharing_basis="EXPLICIT_USER_ACTION",
                requires_user_confirmation=False,
                reason="EXPLICIT_SHARING_CONFIRMED",
            )

        # Sensitive memories must NEVER be automatically shared by a rule.
        if is_sensitive:
            return VisibilityDecision(
                resolved_visibility=VisibilityScope.PRIVATE_USER,
                sharing_basis=None,
                requires_user_confirmation=True,
                reason="SENSITIVE_MEMORY_NO_AUTO_SHARE",
            )

        if approved_sharing_rule_id:
            rule = self._rules.get((tenant_id, approved_sharing_rule_id.strip()))
            normalized_cat = (category or "").strip().lower()
            if (
                rule is not None
                and rule.active
                and normalized_cat
                and normalized_cat in {c.strip().lower() for c in rule.allowed_categories}
            ):
                return VisibilityDecision(
                    resolved_visibility=VisibilityScope.SHARED_TENANT,
                    sharing_basis=f"GOVERNED_RULE:{rule.rule_id}",
                    requires_user_confirmation=False,
                    reason="APPROVED_SHARING_RULE_MATCHED",
                )

        return VisibilityDecision(
            resolved_visibility=VisibilityScope.PRIVATE_USER,
            sharing_basis=None,
            requires_user_confirmation=True,
            reason="SHARING_CONFIRMATION_REQUIRED",
        )
