"""CM-2: Progressive Tool-Family Discovery & Stage B Rolling Conversation Summaries tests.

Verifies against real PostgreSQL + OpenFGA:
1. Migration 0020 schema columns, constraints, active-job partial unique index, and outbox index.
2. OpenFGA-filtered progressive tool-family discovery, dynamic enabling across model calls,
   measurable tool-schema token reduction, loop/reload prevention, and discovery budget bounds.
3. Cross-tenant and cross-user tool-family isolation (fail-closed, zero unauthorized leakage).
4. Tool-family discovery followed by task crash/restart recovery + CM-1 UNKNOWN_OUTCOME and
   pending approval recovery preservation.
5. Stage B async rolling conversation summaries: non-blocking turn completion, outbox drain,
   exact sequence advancement & versioning, exclusion of bulky tool transcripts, boundary
   correctness (zero duplication), user-instruction precedence, and measurable token reduction.
6. Summary worker crash, lease expiry/reclamation, stale-worker lease fencing, failure retries,
   DEAD_LETTERED fallback preserving usable conversation history.
7. Concurrent summary enqueue deduplication, duplicate jobs, new messages arriving during summary
   generation, follow-up job chaining without re-summarizing prior turns, and restart recovery
   with a partially summarized conversation.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod03_tasks import ConversationMessageInput, TaskStatus
from orbi.modules.mod04_runtime import (
    RUNTIME_DISCOVER_TOOLS_ACTION,
    ConversationSummaryJobStatus,
    ConversationSummaryWorker,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelMessage,
    ModelRole,
    ModelToolCall,
    TokenUsage,
    ToolSchemaSpec,
    build_tool_family_directory_section,
    estimate_tool_declarations_tokens,
    group_authorized_tools_by_family,
    handle_discover_tools_call,
)
from orbi.modules.mod04_runtime.model_adapter import _build_provider_tool_definitions
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    SensitivityTier,
    ToolDefinition,
)
from orbi.modules.mod08_gateway import (
    ToolCallIntent,
    ToolExecutionContext,
    UncertainExecutionEscalationError,
)
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.tools import NOTES_ADD_NOTE_ID
from tests.m5.test_telegram_and_app import _FakeTelegramSender, _build_isolated_settings
from tests.m7.test_stage_a_conversation_context import (
    _ScriptedModelAdapter,
    _cleanup_conversations_and_tasks,
    _create_second_tenant_and_user,
    _create_second_user_in_tenant,
    _fresh_int,
    _tg_msg,
)
from tests.v01.test_cm1_context_manager import _cleanup_cm1, _register_and_authorize_tool


def _cm2_settings(
    tg_uid: int,
    *,
    conversation_memory_enabled: bool = False,
    conversation_summary_enabled: bool = True,
    conversation_summary_trigger_turns: int = 4,
    conversation_summary_trigger_tokens: int = 400,
    conversation_summary_keep_recent_turns: int = 2,
    conversation_summary_max_tokens: int = 300,
    progressive_tool_discovery_enabled: bool = True,
    max_tool_discovery_calls_per_task: int = 4,
    allow_sensitive_tool_approvals: bool = False,
) -> OrbiSettings:
    base = _build_isolated_settings(
        OrbiSettings(_env_file=None),
        suffix=f"cm2-{tg_uid}-{uuid4().hex[:6]}",
        tg_owner_id=tg_uid,
    )
    return base.model_copy(
        update={
            "conversation_memory_enabled": conversation_memory_enabled,
            "conversation_summary_enabled": conversation_summary_enabled,
            "conversation_summary_trigger_turns": conversation_summary_trigger_turns,
            "conversation_summary_trigger_tokens": conversation_summary_trigger_tokens,
            "conversation_summary_keep_recent_turns": conversation_summary_keep_recent_turns,
            "conversation_summary_max_tokens": conversation_summary_max_tokens,
            "progressive_tool_discovery_enabled": progressive_tool_discovery_enabled,
            "max_tool_discovery_calls_per_task": max_tool_discovery_calls_per_task,
            "memory_tools_enabled": False,
            "memory_curation_enabled": False,
            "allow_sensitive_tool_approvals": allow_sensitive_tool_approvals,
        }
    )


def _register_tool_without_user_grant(
    container: OrbiRuntimeContainer,
    *,
    tool_id: str,
) -> None:
    """Register tool on MOD-07 + agent configured_tool_ids WITHOUT granting OpenFGA allowed_user."""
    assert container.tool_registry is not None
    assert container.agent_registry is not None
    assert container.owner_bootstrap is not None
    container.tool_registry.register_tool(
        ToolDefinition(
            tool_id=tool_id,
            tool_version="1.0.0",
            display_name=f"Unauthorized {tool_id}",
            description=f"Restricted administrative tool {tool_id}",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            idempotent=True,
            external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
            input_schema={"type": "object", "properties": {}, "additionalProperties": False},
            output_schema={"type": "object"},
        ),
        actor="test:cm2",
    )
    existing_agent = container.agent_registry.get_agent_definition(container.owner_bootstrap.agent_id)
    assert existing_agent is not None
    if tool_id not in existing_agent.configured_tool_ids:
        updated = existing_agent.model_copy(
            update={"configured_tool_ids": (*existing_agent.configured_tool_ids, tool_id)}
        )
        container.agent_registry.register_agent(updated, actor="test:cm2")


# ---------------------------------------------------------------------------
# 1. Migration 0020 Schema & Constraints Verification
# ---------------------------------------------------------------------------


def test_cm2_migration_0020_schema_and_constraints() -> None:
    """Migration 0020 adds Stage B summary columns, job table, and partial uniqueness indexes."""
    settings = OrbiSettings(_env_file=None)
    pools = DatabasePools(settings)
    pools.open()
    try:
        with pools.app_connection() as conn:
            conv_cols = {
                r["column_name"]
                for r in conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'orbi_app'
                      AND table_name = 'conversations'
                    """
                ).fetchall()
            }
            assert {
                "summary_text",
                "summarized_through_msg_seq",
                "summarized_through_turn_seq",
                "summary_version",
                "summary_updated_at",
                "summary_token_estimate",
            }.issubset(conv_cols)

            job_table = conn.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'orbi_app'
                  AND table_name = 'conversation_summary_jobs'
                """
            ).fetchone()
            assert job_table is not None

            indexes = {
                r["indexname"]
                for r in conn.execute(
                    """
                    SELECT indexname
                    FROM pg_indexes
                    WHERE schemaname = 'orbi_app'
                      AND indexname IN (
                          'uq_conversation_summary_jobs_active_per_conv',
                          'idx_conversation_summary_jobs_claimable',
                          'idx_conversation_summary_jobs_lease',
                          'uq_task_lifecycle_outbox_conv_summary_once'
                      )
                    """
                ).fetchall()
            }
            assert len(indexes) == 4
    finally:
        pools.close()


# ---------------------------------------------------------------------------
# 2. OpenFGA-Filtered Progressive Tool-Family Discovery, Dynamic Enabling,
#    Loop Prevention & Measurable Schema Token Reduction
# ---------------------------------------------------------------------------


def test_cm2_progressive_tool_discovery_openfga_filtered_and_schema_token_reduction() -> None:
    """Deferred families stay off Call 1, unauthorized families stay hidden, and discovery reduces tokens."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(
        tg_uid,
        progressive_tool_discovery_enabled=True,
        max_tool_discovery_calls_per_task=2,
    )
    suffix = uuid4().hex[:6]
    cal_fam = f"cal_{suffix}"
    admin_fam = f"adm_{suffix}"
    cal_tools = [
        f"{cal_fam}.list_events",
        f"{cal_fam}.create_event",
        f"{cal_fam}.update_event",
        f"{cal_fam}.cancel_event",
    ]
    admin_tool = f"{admin_fam}.wipe_cluster"
    all_test_tools = [*cal_tools, admin_tool]
    observed_requests: list[ModelGenerateRequest] = []

    def _rich_schema() -> dict[str, Any]:
        return {
            "type": "object",
            "required": ["calendar_id"],
            "additionalProperties": False,
            "properties": {
                "calendar_id": {"type": "string", "description": "Target calendar identifier for query"},
                "start_iso": {"type": "string", "description": "ISO-8601 window start timestamp"},
                "end_iso": {"type": "string", "description": "ISO-8601 window end timestamp"},
                "timezone": {"type": "string", "description": "IANA timezone name e.g. Asia/Kolkata"},
                "include_declined": {"type": "boolean", "description": "Include declined invitations"},
                "max_results": {"type": "integer", "description": "Maximum events to return per page"},
            },
        }

    def _handler(req: ModelGenerateRequest, idx: int) -> ModelGenerateResponse:
        observed_requests.append(req)
        exposed_ids = {t.tool_id for t in req.authorized_tools}
        sys_text = req.messages[0].content

        if idx == 0:
            # Call 1: Deferred calendar family NOT exposed yet; unauthorized admin family completely invisible!
            assert all(t not in exposed_ids for t in cal_tools)
            assert admin_tool not in exposed_ids
            assert RUNTIME_DISCOVER_TOOLS_ACTION in exposed_ids
            assert "[Available Tool Families]" in sys_text
            assert f"- {cal_fam} (4 tools)" in sys_text
            assert admin_fam not in sys_text

            # Request BOTH authorized cal_fam and unauthorized admin_fam.
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-disc-1",
                        tool_id=RUNTIME_DISCOVER_TOOLS_ACTION,
                        arguments={"families": [cal_fam, admin_fam]},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=10, total_tokens=40),
            )

        if idx == 1:
            # Call 2: All 4 calendar tools are now enabled & sorted deterministically; admin still absent!
            disc_msg = next(m for m in reversed(req.messages) if m.role == ModelRole.TOOL)
            disc_payload = json.loads(disc_msg.content)
            assert disc_payload["status"] == "PARTIALLY_ENABLED"
            assert disc_payload["newly_enabled_families"] == [cal_fam]
            assert disc_payload["rejected_families"] == [admin_fam]
            assert set(cal_tools).issubset(exposed_ids)
            assert admin_tool not in exposed_ids
            # Sorted deterministically:
            tool_id_list = [t.tool_id for t in req.authorized_tools]
            assert tool_id_list == sorted(tool_id_list)
            # No remaining deferred families -> runtime.discover_tools is not even needed now,
            # but test calling it again for an already-enabled family to verify loop prevention!
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-disc-dup",
                        tool_id=RUNTIME_DISCOVER_TOOLS_ACTION,
                        arguments={"families": [cal_fam]},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=40, completion_tokens=10, total_tokens=50),
            )

        if idx == 2:
            dup_msg = next(m for m in reversed(req.messages) if m.role == ModelRole.TOOL)
            dup_payload = json.loads(dup_msg.content)
            assert dup_payload["status"] == "ALREADY_ENABLED"
            assert dup_payload["already_enabled_families"] == [cal_fam]
            assert dup_payload["newly_enabled_families"] == []

            # Attempt a 3rd discovery call -> must hit max_tool_discovery_calls_per_task=2!
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-disc-budget",
                        tool_id=RUNTIME_DISCOVER_TOOLS_ACTION,
                        arguments={"families": [cal_fam]},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=45, completion_tokens=10, total_tokens=55),
            )

        if idx == 3:
            budget_msg = next(m for m in reversed(req.messages) if m.role == ModelRole.TOOL)
            budget_payload = json.loads(budget_msg.content)
            assert budget_payload["status"] == "DISCOVERY_BUDGET_EXCEEDED"
            # Now invoke one of the dynamically enabled calendar tools through MOD-08!
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-cal-list",
                        tool_id=cal_tools[0],
                        arguments={"calendar_id": "primary"},
                        target_resource="resource:cm1_test",
                    ),
                ),
                usage=TokenUsage(prompt_tokens=50, completion_tokens=15, total_tokens=65),
            )

        return ModelGenerateResponse(
            content="Listed 2 upcoming events from primary calendar.",
            usage=TokenUsage(prompt_tokens=60, completion_tokens=15, total_tokens=75),
        )

    model = _ScriptedModelAdapter(_handler)
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=_FakeTelegramSender())
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        for tname in cal_tools:
            _register_and_authorize_tool(
                container,
                tool_id=tname,
                adapter_type=AdapterType.NATIVE_PYTHON,
                sensitivity_tier=SensitivityTier.READ_ONLY,
                idempotent=True,
                external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
                input_schema=_rich_schema(),
                output_schema={"type": "object"},
                adapter=lambda _ctx, _args: {"events": [{"title": "Standup"}, {"title": "Design Review"}]},
            )
        _register_tool_without_user_grant(container, tool_id=admin_tool)

        task = container.task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=container.owner_bootstrap.agent_id,
            title="CM2 Progressive Discovery",
            input_payload={"goal": "Help me organize my week"},
        )
        out = container.agent_runtime.poll_and_run_once(worker_id="w-cm2-disc")
        assert out is not None and out.status == TaskStatus.COMPLETED
        assert len(observed_requests) == 5

        # Quantitative evidence of tool-schema token reduction on Call 1 vs Call 2 (after enabling cal_fam):
        decls_call1, _ = _build_provider_tool_definitions(observed_requests[0].authorized_tools)
        decls_call2, _ = _build_provider_tool_definitions(observed_requests[1].authorized_tools)
        toks_call1 = estimate_tool_declarations_tokens(decls_call1)
        toks_call2 = estimate_tool_declarations_tokens(decls_call2)
        assert toks_call1 < toks_call2
        assert (toks_call2 - toks_call1) >= 200
    finally:
        _cleanup_cm1(container.pools, tid, all_test_tools)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 3. Cross-Tenant and Cross-User Tool-Family Isolation
# ---------------------------------------------------------------------------


def test_cm2_cross_tenant_and_cross_user_tool_family_isolation() -> None:
    """Unauthorized users in same or different tenants never see or enable restricted tool families."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(tg_uid)
    fin_fam = f"fin_{uuid4().hex[:6]}"
    fin_tool = f"{fin_fam}.export_ledger"
    tool_ids = [fin_tool]

    model = _ScriptedModelAdapter(
        lambda _req, _idx: ModelGenerateResponse(
            content="ok",
            usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
        )
    )
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=_FakeTelegramSender())
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.discovery_service is not None
    tid_a = container.owner_bootstrap.tenant_id
    uid_a = container.owner_bootstrap.owner_user_id
    agent_id = container.owner_bootstrap.agent_id
    uid_b = _create_second_user_in_tenant(container.pools, tenant_id=tid_a)
    tid_other, uid_other = _create_second_tenant_and_user(container.pools)

    try:
        _register_and_authorize_tool(
            container,
            tool_id=fin_tool,
            adapter_type=AdapterType.NATIVE_PYTHON,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            idempotent=True,
            external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
            input_schema={"type": "object", "properties": {}},
            output_schema={"type": "object"},
            adapter=lambda _ctx, _args: {"rows": 10},
        )

        # Owner (Tenant A, User A): sees finance family in OpenFGA-filtered directory and can enable it.
        disc_a = container.discovery_service.discover_tools_for_agent(
            tenant_id=tid_a,
            user_id=uid_a,
            agent_id=agent_id,
            instance_id=settings.instance_id,
        )
        grouped_a = group_authorized_tools_by_family(disc_a.authorized_tools)
        assert fin_fam in grouped_a
        dir_a = build_tool_family_directory_section(
            authorized_by_family=grouped_a,
            enabled_families=("utility", "notes"),
        )
        assert dir_a is not None and fin_fam in dir_a.content
        en_a = handle_discover_tools_call(
            raw_args={"families": [fin_fam]},
            authorized_by_family=grouped_a,
            currently_enabled_families=("utility", "notes"),
            discovery_calls_used=0,
        )
        assert en_a.status == "ENABLED"
        assert fin_fam in en_a.updated_enabled_families

        # Unauthorized User B (same Tenant A) and User C (Tenant B): ZERO visibility & fail-closed rejection!
        for bad_tid, bad_uid in ((tid_a, uid_b), (tid_other, uid_other)):
            disc_bad = container.discovery_service.discover_tools_for_agent(
                tenant_id=bad_tid,
                user_id=bad_uid,
                agent_id=agent_id,
                instance_id=settings.instance_id,
            )
            grouped_bad = group_authorized_tools_by_family(disc_bad.authorized_tools)
            assert fin_fam not in grouped_bad
            dir_bad = build_tool_family_directory_section(
                authorized_by_family=grouped_bad,
                enabled_families=(),
            )
            assert dir_bad is None or fin_fam not in dir_bad.content
            en_bad = handle_discover_tools_call(
                raw_args={"families": [fin_fam]},
                authorized_by_family=grouped_bad,
                currently_enabled_families=(),
                discovery_calls_used=0,
            )
            assert en_bad.status == "UNAUTHORIZED_OR_UNKNOWN_FAMILY"
            assert fin_fam not in en_bad.updated_enabled_families
    finally:
        _cleanup_cm1(container.pools, tid_a, tool_ids)
        _cleanup_conversations_and_tasks(container.pools, tid_other)
        with container.pools.app_connection() as conn:
            conn.execute("DELETE FROM orbi_app.tenant_memberships WHERE tenant_id = %s", (tid_other,))
            conn.execute("DELETE FROM orbi_app.tenant_memberships WHERE user_id = %s", (uid_b,))
            conn.execute("DELETE FROM orbi_app.users WHERE user_id IN (%s, %s)", (uid_b, uid_other))
            conn.execute("DELETE FROM orbi_app.tenants WHERE tenant_id = %s", (tid_other,))
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 4. Tool-Family Discovery Followed by Task Restart + UNKNOWN_OUTCOME Preservation
# ---------------------------------------------------------------------------


def test_cm2_tool_family_discovery_followed_by_task_restart_and_unknown_outcome() -> None:
    """After crash/restart, previously used deferred family stays active and UNKNOWN_OUTCOME is never retried."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(tg_uid, progressive_tool_discovery_enabled=True)
    wh_fam = f"wh_{uuid4().hex[:6]}"
    check_tool = f"{wh_fam}.check_stock"
    ship_tool = f"{wh_fam}.ship_order"
    tool_ids = [check_tool, ship_tool]
    ship_calls = 0

    def _failing_ship(_ctx: ToolExecutionContext, _args: dict[str, Any]) -> dict[str, Any]:
        nonlocal ship_calls
        ship_calls += 1
        raise RuntimeError("carrier socket dropped after transmit")

    def _recovered_handler(req: ModelGenerateRequest, idx: int) -> ModelGenerateResponse:
        exposed_ids = {t.tool_id for t in req.authorized_tools}
        sys_text = req.messages[0].content
        if idx == 0:
            # Deferred family wh_fam MUST be automatically re-enabled from reconstructed TaskWorkingState!
            assert check_tool in exposed_ids
            assert ship_tool in exposed_ids
            assert "[Task Working State]" in sys_text
            assert "UNCERTAIN OUTCOMES (DO NOT BLINDLY RETRY)" in sys_text
            # Attempt blind retry of ship_tool -> must be blocked by runtime without calling adapter!
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-retry-ship",
                        tool_id=ship_tool,
                        arguments={"order_id": "ORD-1"},
                        target_resource="resource:cm1_test",
                    ),
                ),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=15, total_tokens=45),
            )
        tool_msg = next(m for m in reversed(req.messages) if m.role == ModelRole.TOOL)
        assert "NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED" in tool_msg.content
        return ModelGenerateResponse(
            content="Escalating uncertain shipment ORD-1 without retrying.",
            usage=TokenUsage(prompt_tokens=40, completion_tokens=15, total_tokens=55),
        )

    model = _ScriptedModelAdapter(_recovered_handler)
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=_FakeTelegramSender())
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.task_manager is not None
    assert container.gateway is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        _register_and_authorize_tool(
            container,
            tool_id=check_tool,
            adapter_type=AdapterType.NATIVE_PYTHON,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            idempotent=True,
            external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
            input_schema={"type": "object", "properties": {}},
            output_schema={"type": "object"},
            adapter=lambda _ctx, _args: {"status": "in_stock", "count": 5},
        )
        _register_and_authorize_tool(
            container,
            tool_id=ship_tool,
            adapter_type=AdapterType.MCP_CLIENT,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            idempotent=False,
            external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
            input_schema={
                "type": "object",
                "required": ["order_id"],
                "properties": {"order_id": {"type": "string"}},
                "additionalProperties": False,
            },
            output_schema={"type": "object"},
            adapter=_failing_ship,
        )

        task = container.task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=container.owner_bootstrap.agent_id,
            title="CM2 Recovery With Deferred Family",
            input_payload={"goal": "Fulfill customer order ORD-1"},
        )
        w1 = container.task_manager.claim_next_task(worker_id="w-cm2-crash-1")
        assert w1 is not None

        container.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tid,
                actor_user_id=uid,
                agent_id=container.owner_bootstrap.agent_id,
                instance_id=settings.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-1",
                tool_id=check_tool,
                arguments={},
                target_resource="resource:cm1_test",
                worker_id="w-cm2-crash-1",
                claim_epoch=w1.claim_epoch,
            )
        )
        with pytest.raises(UncertainExecutionEscalationError):
            container.gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tid,
                    actor_user_id=uid,
                    agent_id=container.owner_bootstrap.agent_id,
                    instance_id=settings.instance_id,
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    logical_step_id="step-2",
                    tool_id=ship_tool,
                    arguments={"order_id": "ORD-1"},
                    target_resource="resource:cm1_test",
                    worker_id="w-cm2-crash-1",
                    claim_epoch=w1.claim_epoch,
                )
            )
        assert ship_calls == 1

        # Crash worker 1 and recover on worker 2.
        with container.pools.app_connection() as conn:
            conn.execute(
                "UPDATE orbi_app.tasks SET lease_expires_at = now() - interval '60 seconds' WHERE task_id = %s",
                (task.task_id,),
            )
        container.task_manager.reconcile_stale_state()

        out = container.agent_runtime.poll_and_run_once(worker_id="w-cm2-recover-2")
        assert out is not None and out.status == TaskStatus.COMPLETED
        assert ship_calls == 1
    finally:
        _cleanup_cm1(container.pools, tid, tool_ids)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 5. Stage B Rolling Summary E2E: Non-Blocking Outbox, Boundary Correctness,
#    Tool Transcript Exclusion, Precedence, and Token Reduction
# ---------------------------------------------------------------------------


def test_cm2_stage_b_rolling_summary_async_sequence_boundary_and_token_reduction() -> None:
    """Async Stage B summary advances version/sequence, avoids duplication, and reduces context tokens."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(
        tg_uid,
        conversation_memory_enabled=True,
        conversation_summary_enabled=True,
        conversation_summary_trigger_turns=4,
        conversation_summary_trigger_tokens=200,
        conversation_summary_keep_recent_turns=2,
        conversation_summary_max_tokens=220,
    )

    chat_requests: list[ModelGenerateRequest] = []
    summary_requests: list[ModelGenerateRequest] = []

    def _chat_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        chat_requests.append(req)
        goal = next(m.content for m in reversed(req.messages) if m.role == ModelRole.USER)
        has_note_res = any(m.role == ModelRole.TOOL and m.tool_name == NOTES_ADD_NOTE_ID for m in req.messages)
        if "Turn 1:" in goal:
            return ModelGenerateResponse(
                content="Understood: Project Aurora uses Python and deadline is Wednesday. " + ("detail " * 80),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=40, total_tokens=70),
            )
        if "Turn 2:" in goal:
            if not has_note_res:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call-t2-note",
                            tool_id=NOTES_ADD_NOTE_ID,
                            arguments={
                                "title": "Aurora Spec",
                                "body": "HUGE_RAW_TOOL_TRANSCRIPT_MARKER " + ("X" * 350),
                            },
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=30, completion_tokens=20, total_tokens=50),
                )
            return ModelGenerateResponse(
                content="Saved personal note 'Aurora Spec' with initial milestones. " + ("milestone " * 60),
                usage=TokenUsage(prompt_tokens=45, completion_tokens=30, total_tokens=75),
            )
        if "Turn 3:" in goal:
            return ModelGenerateResponse(
                content="Agreed to add automated PostgreSQL backup verification before launch.",
                usage=TokenUsage(prompt_tokens=40, completion_tokens=20, total_tokens=60),
            )
        if "Turn 4:" in goal:
            return ModelGenerateResponse(
                content="Open question remains: confirm staging port assignment.",
                usage=TokenUsage(prompt_tokens=40, completion_tokens=20, total_tokens=60),
            )
        if "Turn 5:" in goal:
            # Verify Stage B summary is present, Turns 1-2 raw messages are NOT duplicated,
            # and Turns 3-4 raw messages ARE present!
            sys_prompt = req.messages[0].content
            assert "[Conversation Summary]" in sys_prompt
            assert "Rolling summary v1" in sys_prompt
            assert "Project Aurora" in sys_prompt
            assert "newer explicit user messages below always take precedence" in sys_prompt
            prior_history = "\n".join(m.content for m in req.messages[1:-1])
            assert "Turn 1:" not in prior_history
            assert "Turn 2:" not in prior_history
            assert "Turn 3:" in prior_history
            assert "Turn 4:" in prior_history
            return ModelGenerateResponse(
                content="Updated Project Aurora deadline to Friday (overriding Wednesday) and kept backup verification.",
                usage=TokenUsage(prompt_tokens=60, completion_tokens=25, total_tokens=85),
            )
        raise AssertionError(f"Unexpected chat goal: {goal!r}")

    def _summary_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        summary_requests.append(req)
        prompt_text = req.messages[1].content
        # Summarizer received Turns 1-2 only (not Turns 3-4) and excluded raw tool transcript!
        assert "Turn 1:" in prompt_text
        assert "Turn 2:" in prompt_text
        assert "Turn 3:" not in prompt_text
        assert "HUGE_RAW_TOOL_TRANSCRIPT_MARKER" not in prompt_text
        return ModelGenerateResponse(
            content=(
                "- Project Aurora uses Python; initial deadline Wednesday.\n"
                "- Saved personal note 'Aurora Spec' with initial milestones."
            ),
            usage=TokenUsage(prompt_tokens=100, completion_tokens=30, total_tokens=130),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(_chat_handler),
        summary_model_adapter=_ScriptedModelAdapter(_summary_handler),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.telegram_ingress is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        # Execute Turns 1..4 synchronously; user responses finish without calling summarizer!
        for idx, text in enumerate(
            (
                "Turn 1: We are building Project Aurora in Python with a Wednesday deadline. " + ("context " * 40),
                "Turn 2: Save an Aurora Spec note with our milestones.",
                "Turn 3: Also require automated PostgreSQL backup verification.",
                "Turn 4: Remind me what staging port question is still open.",
            ),
            start=1,
        ):
            ing = container.telegram_ingress.handle_update(_tg_msg(920100 + idx, tg_uid, text))
            assert ing.outcome == IngressOutcome.ACCEPTED
            out = container.agent_runtime.poll_and_run_once(worker_id=f"w-cm2-sum-{idx}")
            assert out is not None and out.status == TaskStatus.COMPLETED

        # User responses were NOT blocked by summary generation!
        assert len(summary_requests) == 0

        # Measure raw Stage A token footprint across all 4 turns BEFORE Stage B summarization.
        convs = container.task_manager.conversations.list_conversations(
            tenant_id=tid, owner_user_id=uid
        )
        assert len(convs) == 1
        cid = convs[0].conversation_id
        snap_before = container.task_manager.conversations.load_recent_context(
            conversation_id=cid, tenant_id=tid, owner_user_id=uid
        )
        raw_assembled = container.agent_runtime.context_manager.conversation_assembler.assemble(snap_before)

        # Now run async Stage B summary worker reconciliation!
        rec_summary = container.reconcile_conversation_summaries_once()
        assert rec_summary["enabled"] is True
        assert rec_summary["outbox_drained"] >= 1
        assert rec_summary["jobs_completed"] == 1
        assert len(summary_requests) == 1

        # Verify authoritative conversation columns advanced monotonically!
        conv_after = container.task_manager.conversations.get_conversation(
            conversation_id=cid, tenant_id=tid, owner_user_id=uid
        )
        assert conv_after.summary_version == 1
        assert conv_after.summarized_through_turn_seq == 2
        assert conv_after.summarized_through_msg_seq > 0
        assert conv_after.summary_text is not None and "Project Aurora" in conv_after.summary_text

        # Measure assembled context tokens AFTER Stage B rolling summary -> measurable reduction!
        snap_after = container.task_manager.conversations.load_recent_context(
            conversation_id=cid, tenant_id=tid, owner_user_id=uid
        )
        assert all(m.msg_seq > conv_after.summarized_through_msg_seq for m in snap_after.messages)
        sum_assembled = container.agent_runtime.context_manager.conversation_assembler.assemble(snap_after)
        assert sum_assembled.summary_section is not None
        assert sum_assembled.total_tokens < raw_assembled.total_tokens

        # Turn 5: newer explicit instruction overrides earlier Wednesday deadline cleanly!
        ing5 = container.telegram_ingress.handle_update(
            _tg_msg(920105, tg_uid, "Turn 5: Actually move the deadline to Friday instead of Wednesday.")
        )
        assert ing5.outcome == IngressOutcome.ACCEPTED
        out5 = container.agent_runtime.poll_and_run_once(worker_id="w-cm2-sum-5")
        assert out5 is not None and out5.status == TaskStatus.COMPLETED
        assert "Friday" in (out5.final_answer or "")

        # Idempotent re-run of reconciler does zero redundant work!
        rec_again = container.reconcile_conversation_summaries_once()
        assert rec_again["jobs_completed"] == 0
        assert len(summary_requests) == 1
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 6. Worker Crash, Lease Reclamation, Stale-Lease Fencing & Retry/DLQ Fallback
# ---------------------------------------------------------------------------


def test_cm2_summary_worker_crash_stale_lease_fencing_and_retry_dead_letter() -> None:
    """Crashed summary worker is fenced on late commit; failures retry & DLQ without losing history."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(tg_uid, conversation_memory_enabled=True, conversation_summary_enabled=True)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(
            lambda _r, _i: ModelGenerateResponse(
                content="chat", usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15)
            )
        ),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.task_manager is not None
    assert container.audit_service is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id
    agent_id = container.owner_bootstrap.agent_id

    try:
        conv = container.task_manager.conversations.create_conversation(
            tenant_id=tid, owner_user_id=uid, agent_id=agent_id, title="Crash Fence Conv"
        )
        for idx in range(1, 5):
            t = container.task_manager.create_task(
                tenant_id=tid,
                owner_user_id=uid,
                agent_id=agent_id,
                title=f"T{idx}",
                input_payload={"goal": f"Message {idx}"},
                conversation_id=conv.conversation_id,
            )
            container.task_manager.conversations.append_completed_turn(
                conversation_id=conv.conversation_id,
                tenant_id=tid,
                owner_user_id=uid,
                task_id=t.task_id,
                messages=(
                    ConversationMessageInput(role="user", content=f"User turn {idx}", estimated_tokens=20),
                    ConversationMessageInput(role="assistant", content=f"Reply turn {idx}", estimated_tokens=20),
                ),
            )

        # Part A: Worker 1 crashes mid-generation -> lease expires -> Worker 2 commits -> Worker 1 fenced!
        w1_adapter = _ScriptedModelAdapter(
            lambda _r, _i: ModelGenerateResponse(
                content="STALE WORKER 1 SUMMARY",
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            )
        )
        w2_adapter = _ScriptedModelAdapter(
            lambda _r, _i: ModelGenerateResponse(
                content="AUTHORITATIVE WORKER 2 SUMMARY",
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            )
        )
        worker1 = ConversationSummaryWorker(
            container.pools,
            model_adapter=w1_adapter,
            audit_service=container.audit_service,
            keep_recent_turns=2,
            max_attempts=3,
            lease_ttl_seconds=5.0,
        )
        worker2 = ConversationSummaryWorker(
            container.pools,
            model_adapter=w2_adapter,
            audit_service=container.audit_service,
            keep_recent_turns=2,
            max_attempts=3,
            lease_ttl_seconds=30.0,
        )

        job = worker1.enqueue_summary_job(
            conversation_id=conv.conversation_id,
            tenant_id=tid,
            owner_user_id=uid,
        )
        assert job is not None

        def _simulate_crash_and_takeover(claimed_job: Any) -> None:
            # While worker 1 is mid-flight, expire its lease, reclaim, and let worker 2 finish!
            with container.pools.app_connection() as conn:
                conn.execute(
                    "UPDATE orbi_app.conversation_summary_jobs SET locked_until = now() - interval '60 seconds' WHERE job_id = %s",
                    (claimed_job.job_id,),
                )
            reclaimed, dlq = worker2.reclaim_expired_leases()
            assert reclaimed == 1 and dlq == 0
            res2 = worker2.process_next_job(worker_id="worker-2")
            assert res2 == "COMPLETED"

        res1 = worker1.process_next_job(
            worker_id="worker-1",
            before_commit_hook=_simulate_crash_and_takeover,
        )
        assert res1 == "STALE_LEASE"

        conv_live = container.task_manager.conversations.get_conversation(
            conversation_id=conv.conversation_id, tenant_id=tid, owner_user_id=uid
        )
        assert conv_live.summary_version == 1
        assert conv_live.summary_text == "AUTHORITATIVE WORKER 2 SUMMARY"

        # Part B: Repeated model failures -> retry then DEAD_LETTERED while raw history stays intact!
        conv_fail = container.task_manager.conversations.create_conversation(
            tenant_id=tid, owner_user_id=uid, agent_id=agent_id, title="Failure Retry Conv"
        )
        for idx in range(1, 5):
            t = container.task_manager.create_task(
                tenant_id=tid,
                owner_user_id=uid,
                agent_id=agent_id,
                title=f"F{idx}",
                input_payload={"goal": f"Fail conv msg {idx}"},
                conversation_id=conv_fail.conversation_id,
            )
            container.task_manager.conversations.append_completed_turn(
                conversation_id=conv_fail.conversation_id,
                tenant_id=tid,
                owner_user_id=uid,
                task_id=t.task_id,
                messages=(
                    ConversationMessageInput(role="user", content=f"Important user note {idx}", estimated_tokens=20),
                    ConversationMessageInput(role="assistant", content=f"Ack {idx}", estimated_tokens=20),
                ),
            )

        def _always_fail(_r: ModelGenerateRequest, _i: int) -> ModelGenerateResponse:
            raise RuntimeError("upstream provider 503 unavailable")

        failing_worker = ConversationSummaryWorker(
            container.pools,
            model_adapter=_ScriptedModelAdapter(_always_fail),
            audit_service=container.audit_service,
            keep_recent_turns=2,
            max_attempts=2,
            retry_base_delay_seconds=0.0,
        )
        fjob = failing_worker.enqueue_summary_job(
            conversation_id=conv_fail.conversation_id,
            tenant_id=tid,
            owner_user_id=uid,
        )
        assert fjob is not None
        assert failing_worker.process_next_job(worker_id="w-fail-1") == "RETRIED"
        j_mid = failing_worker.get_job(tenant_id=tid, job_id=fjob.job_id)
        assert j_mid is not None and j_mid.status == ConversationSummaryJobStatus.PENDING
        assert j_mid.attempt_count == 1

        assert failing_worker.process_next_job(worker_id="w-fail-2") == "DEAD_LETTERED"
        j_end = failing_worker.get_job(tenant_id=tid, job_id=fjob.job_id)
        assert j_end is not None and j_end.status == ConversationSummaryJobStatus.DEAD_LETTERED
        assert j_end.attempt_count == 2

        # Usable raw conversation history is completely preserved despite summary failure!
        snap_fail = container.task_manager.conversations.load_recent_context(
            conversation_id=conv_fail.conversation_id, tenant_id=tid, owner_user_id=uid
        )
        assert snap_fail.summary_text is None
        assert len(snap_fail.messages) == 8
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 7. Concurrent Summary Requests, New Messages During Generation, Follow-Up
#    Chaining Without Re-Summarizing, and Restart With Partial Summary
# ---------------------------------------------------------------------------


def test_cm2_concurrent_enqueue_new_messages_during_generation_and_partial_restart() -> None:
    """Concurrent enqueues coalesce to 1 active job; mid-flight messages are preserved & chained cleanly."""
    tg_uid = _fresh_int()
    settings = _cm2_settings(
        tg_uid,
        conversation_memory_enabled=True,
        conversation_summary_enabled=True,
        conversation_summary_trigger_turns=4,
        conversation_summary_trigger_tokens=100,
        conversation_summary_keep_recent_turns=2,
    )
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(
            lambda _r, _i: ModelGenerateResponse(
                content="ok", usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15)
            )
        ),
        channel_sender=_FakeTelegramSender(),
    )
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.task_manager is not None
    assert container.audit_service is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id
    agent_id = container.owner_bootstrap.agent_id

    try:
        conv = container.task_manager.conversations.create_conversation(
            tenant_id=tid, owner_user_id=uid, agent_id=agent_id, title="Concurrent Summary Conv"
        )

        def _append_turn(n: int) -> None:
            t = container.task_manager.create_task(
                tenant_id=tid,
                owner_user_id=uid,
                agent_id=agent_id,
                title=f"Turn {n}",
                input_payload={"goal": f"Turn {n} goal"},
                conversation_id=conv.conversation_id,
            )
            container.task_manager.conversations.append_completed_turn(
                conversation_id=conv.conversation_id,
                tenant_id=tid,
                owner_user_id=uid,
                task_id=t.task_id,
                messages=(
                    ConversationMessageInput(
                        role="user", content=f"UNIQUE_TURN_{n}_USER", estimated_tokens=40
                    ),
                    ConversationMessageInput(
                        role="assistant", content=f"UNIQUE_TURN_{n}_ASSISTANT", estimated_tokens=40
                    ),
                ),
            )

        for n in range(1, 5):
            _append_turn(n)

        seen_summary_prompts: list[str] = []

        def _sum_handler(req: ModelGenerateRequest, idx: int) -> ModelGenerateResponse:
            seen_summary_prompts.append(req.messages[1].content)
            return ModelGenerateResponse(
                content=f"Rolling summary pass {idx + 1}",
                usage=TokenUsage(prompt_tokens=50, completion_tokens=20, total_tokens=70),
            )

        worker = ConversationSummaryWorker(
            container.pools,
            model_adapter=_ScriptedModelAdapter(_sum_handler),
            audit_service=container.audit_service,
            trigger_turns=4,
            trigger_tokens=100,
            keep_recent_turns=2,
        )

        # 1. Fire 6 concurrent enqueue requests across threads -> strictly ONE active job created!
        def _concurrent_enqueue(_i: int) -> UUID | None:
            j = worker.enqueue_summary_job(
                conversation_id=conv.conversation_id,
                tenant_id=tid,
                owner_user_id=uid,
            )
            return j.job_id if j is not None else None

        with ThreadPoolExecutor(max_workers=6) as pool:
            job_ids = list(pool.map(_concurrent_enqueue, range(6)))
        assert len({jid for jid in job_ids if jid is not None}) == 1
        jobs_initial = worker.list_jobs_for_conversation(
            tenant_id=tid, conversation_id=conv.conversation_id
        )
        assert len(jobs_initial) == 1

        # 2. While Job 1 (Turns 1..2) is in flight, Turns 5 and 6 arrive and commit!
        def _arrive_mid_flight(_j: Any) -> None:
            _append_turn(5)
            _append_turn(6)
            # Concurrent enqueue while Job 1 is PROCESSING must coalesce (no duplicate active job)!
            during = worker.enqueue_summary_job(
                conversation_id=conv.conversation_id,
                tenant_id=tid,
                owner_user_id=uid,
            )
            assert during is not None and during.job_id == jobs_initial[0].job_id

        res_pass1 = worker.process_next_job(
            worker_id="w-conc-1",
            before_commit_hook=_arrive_mid_flight,
        )
        assert res_pass1 == "COMPLETED"

        # Verify partial summary state after pass 1 (simulating restart with partially summarized conv):
        snap_mid = container.task_manager.conversations.load_recent_context(
            conversation_id=conv.conversation_id, tenant_id=tid, owner_user_id=uid
        )
        assert snap_mid.summary_version == 1
        assert snap_mid.summarized_through_turn_seq == 2
        # Turns 3, 4, 5, 6 are ALL intact & unsummarized (Turns 1-2 NOT duplicated)!
        mid_turns = sorted({m.turn_seq for m in snap_mid.messages})
        assert mid_turns == [3, 4, 5, 6]

        # Commit of Job 1 saw Turns 3..6 exceeded threshold and atomically chained follow-up Job 2!
        jobs_after_p1 = worker.list_jobs_for_conversation(
            tenant_id=tid, conversation_id=conv.conversation_id
        )
        assert len(jobs_after_p1) == 2
        assert jobs_after_p1[0].status == ConversationSummaryJobStatus.COMPLETED
        assert jobs_after_p1[1].status == ConversationSummaryJobStatus.PENDING

        # 3. Process chained Job 2 -> MUST summarize ONLY Turns 3..4 (never re-summarize Turns 1..2)!
        res_pass2 = worker.process_next_job(worker_id="w-conc-2")
        assert res_pass2 == "COMPLETED"
        assert len(seen_summary_prompts) == 2
        assert "UNIQUE_TURN_1_USER" not in seen_summary_prompts[1]
        assert "UNIQUE_TURN_2_USER" not in seen_summary_prompts[1]
        assert "UNIQUE_TURN_3_USER" in seen_summary_prompts[1]
        assert "UNIQUE_TURN_4_USER" in seen_summary_prompts[1]
        assert "UNIQUE_TURN_5_USER" not in seen_summary_prompts[1]

        snap_final = container.task_manager.conversations.load_recent_context(
            conversation_id=conv.conversation_id, tenant_id=tid, owner_user_id=uid
        )
        assert snap_final.summary_version == 2
        assert snap_final.summarized_through_turn_seq == 4
        assert sorted({m.turn_seq for m in snap_final.messages}) == [5, 6]
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())
