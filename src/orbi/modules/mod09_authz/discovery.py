"""MOD-09 / ADR-002 Stage-1 discovery orchestrator combining MOD-06, MOD-07, and MOD-09."""

from __future__ import annotations

from uuid import UUID

from orbi.modules.mod06_agent_registry import AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod09_authz.service import AuthorizationService, Stage1DiscoveryResult


class ToolDiscoveryService:
    """Implements ADR-002 Steps 1-4: MOD-06 agent -> MOD-07 catalog -> MOD-09 Stage-1 filter."""

    def __init__(
        self,
        agent_registry: AgentRegistry,
        tool_registry: ToolRegistry,
        authz_service: AuthorizationService,
    ) -> None:
        self._agent_registry = agent_registry
        self._tool_registry = tool_registry
        self._authz_service = authz_service

    def discover_tools_for_agent(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        agent_id: str,
        instance_id: str,
        correlation_id: UUID | None = None,
    ) -> Stage1DiscoveryResult:
        """Resolve an active agent's configured tools and filter strictly via OpenFGA."""
        agent = self._agent_registry.get_agent_definition(agent_id, include_disabled=False)
        if agent is None:
            return Stage1DiscoveryResult(
                authorized_tools=(),
                denied_tool_ids=(),
                policy_version=None,
                failed_closed=True,
                reason="AGENT_NOT_FOUND_OR_DISABLED",
            )

        candidate_tools = self._tool_registry.get_tools_for_agent_config(
            agent.configured_tool_ids,
            include_disabled=False,
        )
        return self._authz_service.filter_authorized_tools(
            tenant_id=tenant_id,
            user_id=user_id,
            agent_id=agent.agent_id,
            instance_id=instance_id,
            candidate_tools=candidate_tools,
            correlation_id=correlation_id,
        )
