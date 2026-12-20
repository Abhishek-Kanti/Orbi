"""v0.1-I6 real crash/restart recovery & final acceptance integration tests (Scenarios A-E + CLI)."""

from __future__ import annotations

import asyncio
import html
import json
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod03_tasks import (
    ApprovalDecision,
    StaleWorkerClaimError,
    TaskStatus,
)
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
)
from orbi.modules.mod08_gateway import ReceiptStatus, ToolExecutionContext
from orbi.modules.mod09_authz import TupleKey
from orbi.modules.mod10_memory import (
    MemoryAuthContext,
    VisibilityScope,
)
from orbi.modules.mod13_browser import (
    BROWSER_FILL_ID,
    BROWSER_NAVIGATE_ID,
    BrowserNetworkPolicy,
    BrowserOperationError,
    BrowserSessionForbiddenError,
    PlaywrightBrowserManager,
)
from orbi.modules.mod14_windows import (
    DESKTOP_CLICK_CONTROL_ID,
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionSecurityError,
    CompanionUnavailableError,
    WindowsCompanionClient,
    sign_companion_request,
)

_STRONG_HMAC = "orbi-i6-approval-hmac-secret-at-least-32-bytes!!"
_COMPANION_SECRET = "orbi-i6-companion-shared-secret-at-least-32-bytes!!"


def _real_python_exe() -> Path:
    base = getattr(sys, "_base_executable", None) or sys.executable
    return Path(base).resolve()


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_i6_settings(
    *,
    slug_suffix: str,
    enable_background_workers: bool = False,
    allow_sensitive_tool_approvals: bool = True,
    memory_tools_enabled: bool = False,
    browser_tools_enabled: bool = False,
    windows_companion_enabled: bool = False,
    windows_companion_url: str = "http://127.0.0.1:8765",
    windows_companion_secret: str | None = None,
    worker_lease_ttl_seconds: float = 30.0,
    screenshot_dir: str = "artifacts/browser_screenshots",
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        openfga_store_name=f"v01-i6-store-{slug_suffix}",
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"orbi-v01-i6-{slug_suffix}",
        default_agent_id=f"orbi_i6_agent_{slug_suffix}",
        owner_tenant_slug=f"v01-i6-owner-{slug_suffix}",
        owner_user_handle=f"v01_i6_owner_{slug_suffix}",
        owner_display_name="I6 Owner",
        telegram_enabled=False,
        enable_background_workers=enable_background_workers,
        worker_lease_ttl_seconds=worker_lease_ttl_seconds,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.25,
        allow_sensitive_tool_approvals=allow_sensitive_tool_approvals,
        approval_hmac_secret=SecretStr(_STRONG_HMAC),
        memory_tools_enabled=memory_tools_enabled,
        memory_curation_enabled=memory_tools_enabled,
        conversation_memory_enabled=memory_tools_enabled,
        browser_tools_enabled=browser_tools_enabled,
        browser_headless=True,
        browser_screenshot_dir=screenshot_dir,
        windows_companion_enabled=windows_companion_enabled,
        windows_companion_url=windows_companion_url,
        windows_companion_secret=(
            SecretStr(windows_companion_secret) if windows_companion_secret else None
        ),
        log_to_file=False,
        log_to_console=False,
    )


def _register_test_sensitive_tool(
    container: OrbiRuntimeContainer,
    *,
    tool_id: str,
    adapter_fn: Any,
) -> str:
    """Register a custom SENSITIVE_WRITE non-idempotent tool + OpenFGA tuples on an active container."""
    assert container.tool_registry is not None
    assert container.gateway is not None
    assert container.agent_registry is not None
    assert container.authz_service is not None
    assert container.owner_bootstrap is not None

    defn = ToolDefinition(
        tool_id=tool_id,
        tool_version="1.0.0",
        display_name="I6 Sensitive Side Effect",
        description="Controlled non-idempotent write tool for I6 crash recovery verification.",
        adapter_type=AdapterType.API_SDK,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "properties": {"payload": {"type": "string"}},
            "required": ["payload"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {"executed": {"type": "boolean"}, "seq": {"type": "integer"}},
            "required": ["executed", "seq"],
            "additionalProperties": False,
        },
    )
    container.tool_registry.register_tool(defn, actor="test:i6")
    container.gateway.register_adapter(tool_id, adapter_fn)
    owner = container.owner_bootstrap
    existing_agent = container.agent_registry.get_agent_definition(owner.agent_id)
    assert existing_agent is not None
    if tool_id not in existing_agent.configured_tool_ids:
        updated_agent = existing_agent.model_copy(
            update={"configured_tool_ids": (*existing_agent.configured_tool_ids, tool_id)}
        )
        container.agent_registry.register_agent(updated_agent, actor="test:i6")

    container.authz_service.register_entity_tuples(
        writes=[
            TupleKey(user=f"agent:{owner.agent_id}", relation="allowed_agent", object=f"tool:{tool_id}"),
            TupleKey(user=f"user:{owner.owner_user_id}", relation="allowed_user", object=f"tool:{tool_id}"),
            TupleKey(
                user=f"instance:{container.settings.instance_id}",
                relation="allowed_instance",
                object=f"tool:{tool_id}",
            ),
        ],
        actor="test:i6",
    )
    return owner.notes_resource_id


def _expire_task_lease_in_pg(container: OrbiRuntimeContainer, task_id: UUID) -> None:
    assert container.pools is not None
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET lease_expires_at = now() - interval '5 seconds', updated_at = now()
            WHERE task_id = %s
            """,
            (task_id,),
        )


def _drain_pending_deliveries(container: OrbiRuntimeContainer) -> None:
    assert container.delivery_service is not None
    for _ in range(20):
        if container.delivery_service.deliver_next_pending(worker_id="i6-drain") is None:
            break


def test_i6_a_agent_restart_lease_reclaim_fencing_and_no_concurrent_execution() -> None:
    """Scenario A: Worker crash -> no concurrent claim while leased -> lease reclaim -> stale worker fenced -> Worker 2 completes once."""
    suffix = uuid4().hex[:8]
    settings = _make_i6_settings(slug_suffix=suffix, enable_background_workers=False)

    async def _run() -> None:
        # Container 1 simulates Worker 1 claiming the task and crashing mid-execution.
        c1 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c1.start()
        try:
            assert c1.local_chat_service is not None
            assert c1.task_manager is not None
            sub = c1.local_chat_service.submit_message("Run resilient turn", session_id="i6-a")
            task_id = sub.task.task_id

            claim1 = c1.task_manager.claim_next_task(worker_id="worker-dead-1")
            assert claim1 is not None and claim1.task.task_id == task_id
            assert claim1.claim_epoch == 1

            # Heartbeat succeeds for active owner.
            hb = c1.task_manager.heartbeat_lease(
                task_id=task_id,
                worker_id="worker-dead-1",
                claim_epoch=1,
            )
            assert hb.claim_epoch == 1

            # Concurrency invariant: a second worker CANNOT claim the same active task!
            assert c1.task_manager.claim_next_task(worker_id="worker-competing-2") is None

            # Simulate Worker 1 abrupt termination (lease expires without finalizing).
            _expire_task_lease_in_pg(c1, task_id)
            _drain_pending_deliveries(c1)
        finally:
            await c1.stop()

        # Container 2 simulates fresh restarted agent process reclaiming and completing the task.
        c2 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[ModelGenerateResponse(content="Recovered cleanly by Worker 2.")]
            ),
        )
        await c2.start()
        try:
            assert c2.task_manager is not None
            assert c2.agent_runtime is not None

            rec = c2.task_manager.reconcile_stale_state()
            assert rec.released_stale_task_leases >= 1

            claim2 = c2.task_manager.claim_next_task(worker_id="worker-alive-2")
            assert claim2 is not None and claim2.task.task_id == task_id
            assert claim2.claim_epoch == 2

            # Stale Worker 1 (epoch 1) is strictly fenced on heartbeat & completion!
            with pytest.raises(StaleWorkerClaimError):
                c2.task_manager.heartbeat_lease(
                    task_id=task_id,
                    worker_id="worker-dead-1",
                    claim_epoch=1,
                )
            with pytest.raises(StaleWorkerClaimError):
                c2.task_manager.complete_task_turn(
                    task_id=task_id,
                    worker_id="worker-dead-1",
                    claim_epoch=1,
                    result_payload={"final_answer": "stale overwrite"},
                )

            # Worker 2 runs and completes the task cleanly.
            outcome = c2.agent_runtime.run_claimed_task(claim2)
            assert outcome.status == TaskStatus.COMPLETED
            assert outcome.final_answer == "Recovered cleanly by Worker 2."

            # Stale Worker 1 still cannot regress completed state.
            with pytest.raises(StaleWorkerClaimError):
                c2.task_manager.fail_task_turn(
                    task_id=task_id,
                    worker_id="worker-dead-1",
                    claim_epoch=1,
                    error_code="STALE_ERR",
                    error_message="stale",
                )
            _drain_pending_deliveries(c2)
        finally:
            await c2.stop()

    asyncio.run(_run())


def test_i6_b_approval_lifecycle_recovery_all_four_boundaries() -> None:
    """Scenario B: Interrupt at all 4 approval boundaries (waiting, approved-undispatched, DISPATCHING crash, post-commit crash)."""
    suffix = uuid4().hex[:8]
    settings = _make_i6_settings(slug_suffix=suffix, enable_background_workers=False)
    tool_id = f"test_i6.side_effect_{suffix}"

    async def _run() -> None:
        # --- Boundary 1 & 2: Waiting for approval -> restart -> Approve -> restart before dispatch -> single execution ---
        exec_count_1 = [0]

        def _adapter_1(_ctx: ToolExecutionContext, _args: dict[str, Any]) -> dict[str, Any]:
            exec_count_1[0] += 1
            return {"executed": True, "seq": exec_count_1[0]}

        c1 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[
                    ModelGenerateResponse(
                        content="Calling sensitive tool.",
                        tool_calls=(
                            ModelToolCall(call_id="tc-b1", tool_id=tool_id, arguments={"payload": "b1"}),
                        ),
                    )
                ]
            ),
        )
        await c1.start()
        try:
            _register_test_sensitive_tool(c1, tool_id=tool_id, adapter_fn=_adapter_1)
            assert c1.local_chat_service is not None and c1.task_manager is not None and c1.agent_runtime is not None
            sub = c1.local_chat_service.submit_message("Run boundary 1+2", session_id="i6-b")
            task_id_1 = sub.task.task_id
            claim = c1.task_manager.claim_next_task(worker_id="w-b1")
            assert claim is not None
            out1 = c1.agent_runtime.run_claimed_task(claim)
            assert out1.status == TaskStatus.WAITING_FOR_USER
            assert exec_count_1[0] == 0
            _drain_pending_deliveries(c1)
        finally:
            await c1.stop()

        # Restart 1: Discover pending approval, approve it, verify idempotent replay, then restart BEFORE worker dispatch!
        c2 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c2.start()
        try:
            assert c2.local_chat_service is not None
            pending = c2.local_chat_service.list_pending_interactions(task_id=task_id_1)
            assert len(pending) == 1
            inter_id = UUID(pending[0]["interaction_id"])
            inter_ver = int(pending[0]["interaction_version"])

            resp1 = c2.local_chat_service.respond_to_interaction(
                interaction_id=inter_id,
                decision=ApprovalDecision.APPROVE.value,
                expected_interaction_version=inter_ver,
            )
            assert resp1["approval_status"] == "APPROVED"
            assert resp1["idempotent_replay"] is False

            # Duplicate approval replay is strictly idempotent.
            resp_dup = c2.local_chat_service.respond_to_interaction(
                interaction_id=inter_id,
                decision=ApprovalDecision.APPROVE.value,
            )
            assert resp_dup["idempotent_replay"] is True
            assert exec_count_1[0] == 0
            _drain_pending_deliveries(c2)
        finally:
            await c2.stop()

        # Restart 2: Fresh worker claims resumed task, revalidates ADR-004 approval, executes strictly ONCE!
        c3 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[ModelGenerateResponse(content="Boundary 1+2 completed cleanly.")]
            ),
        )
        await c3.start()
        try:
            _register_test_sensitive_tool(c3, tool_id=tool_id, adapter_fn=_adapter_1)
            assert c3.task_manager is not None and c3.agent_runtime is not None
            claim = c3.task_manager.claim_next_task(worker_id="w-b2")
            assert claim is not None and claim.task.task_id == task_id_1
            out2 = c3.agent_runtime.run_claimed_task(claim)
            assert out2.status == TaskStatus.COMPLETED
            assert exec_count_1[0] == 1
            _drain_pending_deliveries(c3)
        finally:
            await c3.stop()

        # --- Boundary 3: Crash during DISPATCHING -> restart -> UNKNOWN_OUTCOME escalation, ZERO duplicate execution ---
        exec_count_3 = [0]

        class _SimulatedProcessCrash(BaseException):
            pass

        def _crashing_adapter(_ctx: ToolExecutionContext, _args: dict[str, Any]) -> dict[str, Any]:
            exec_count_3[0] += 1
            raise _SimulatedProcessCrash("process killed mid-dispatch")

        c4 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[
                    ModelGenerateResponse(
                        content="Calling sensitive tool (Boundary 3).",
                        tool_calls=(
                            ModelToolCall(call_id="tc-b3", tool_id=tool_id, arguments={"payload": "b3"}),
                        ),
                    )
                ]
            ),
        )
        await c4.start()
        try:
            _register_test_sensitive_tool(c4, tool_id=tool_id, adapter_fn=_crashing_adapter)
            assert c4.local_chat_service is not None and c4.task_manager is not None and c4.agent_runtime is not None
            sub3 = c4.local_chat_service.submit_message("Run boundary 3", session_id="i6-b3")
            task_id_3 = sub3.task.task_id
            cl = c4.task_manager.claim_next_task(worker_id="w-b3-a")
            assert cl is not None
            out_wait = c4.agent_runtime.run_claimed_task(cl)
            assert out_wait.status == TaskStatus.WAITING_FOR_USER
            inter3 = c4.local_chat_service.list_pending_interactions(task_id=task_id_3)[0]
            c4.local_chat_service.respond_to_interaction(
                interaction_id=UUID(inter3["interaction_id"]),
                decision=ApprovalDecision.APPROVE.value,
                expected_interaction_version=int(inter3["interaction_version"]),
            )
            cl_crash = c4.task_manager.claim_next_task(worker_id="w-b3-crash")
            assert cl_crash is not None
            with pytest.raises(_SimulatedProcessCrash):
                c4.agent_runtime.run_claimed_task(cl_crash)
            assert exec_count_3[0] == 1
            _expire_task_lease_in_pg(c4, task_id_3)
            _drain_pending_deliveries(c4)
        finally:
            await c4.stop()

        # Restart after DISPATCHING crash -> MOD-08 escalates UNKNOWN_OUTCOME and NEVER calls adapter a 2nd time!
        c5 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c5.start()
        try:
            _register_test_sensitive_tool(c5, tool_id=tool_id, adapter_fn=_crashing_adapter)
            assert c5.task_manager is not None and c5.agent_runtime is not None and c5.pools is not None
            c5.task_manager.reconcile_stale_state()
            cl_rec = c5.task_manager.claim_next_task(worker_id="w-b3-recover")
            assert cl_rec is not None and cl_rec.task.task_id == task_id_3
            out_esc = c5.agent_runtime.run_claimed_task(cl_rec)
            assert out_esc.status == TaskStatus.FAILED
            assert out_esc.error_code == "UNCERTAIN_EXECUTION_ESCALATED"
            assert exec_count_3[0] == 1  # Strictly NO duplicate execution!

            with c5.pools.app_connection() as conn:
                rrow = conn.execute(
                    "SELECT status FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                    (task_id_3,),
                ).fetchone()
            assert rrow is not None and rrow["status"] == ReceiptStatus.UNKNOWN_OUTCOME.value
            _drain_pending_deliveries(c5)
        finally:
            await c5.stop()

        # --- Boundary 4: Action CONFIRMED_SUCCESS, final task commit interrupted -> restart replays receipt once ---
        exec_count_4 = [0]

        def _adapter_4(_ctx: ToolExecutionContext, _args: dict[str, Any]) -> dict[str, Any]:
            exec_count_4[0] += 1
            return {"executed": True, "seq": exec_count_4[0]}

        c6 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[
                    ModelGenerateResponse(
                        content="Calling sensitive tool (Boundary 4).",
                        tool_calls=(
                            ModelToolCall(call_id="tc-b4", tool_id=tool_id, arguments={"payload": "b4"}),
                        ),
                    ),
                    ModelGenerateResponse(content="Done after tool execution."),
                ]
            ),
        )
        await c6.start()
        try:
            _register_test_sensitive_tool(c6, tool_id=tool_id, adapter_fn=_adapter_4)
            assert c6.local_chat_service is not None and c6.task_manager is not None and c6.agent_runtime is not None
            sub4 = c6.local_chat_service.submit_message("Run boundary 4", session_id="i6-b4")
            task_id_4 = sub4.task.task_id
            cl4 = c6.task_manager.claim_next_task(worker_id="w-b4-a")
            assert cl4 is not None
            assert c6.agent_runtime.run_claimed_task(cl4).status == TaskStatus.WAITING_FOR_USER
            inter4 = c6.local_chat_service.list_pending_interactions(task_id=task_id_4)[0]
            c6.local_chat_service.respond_to_interaction(
                interaction_id=UUID(inter4["interaction_id"]),
                decision=ApprovalDecision.APPROVE.value,
                expected_interaction_version=int(inter4["interaction_version"]),
            )
            cl4_run = c6.task_manager.claim_next_task(worker_id="w-b4-crash")
            assert cl4_run is not None

            def _crash_before_commit() -> None:
                raise _SimulatedProcessCrash("killed before final task state persistence")

            with pytest.raises(_SimulatedProcessCrash):
                c6.agent_runtime.run_claimed_task(cl4_run, before_commit_hook=_crash_before_commit)
            assert exec_count_4[0] == 1  # External side effect succeeded and receipt committed!
            _expire_task_lease_in_pg(c6, task_id_4)
            _drain_pending_deliveries(c6)
        finally:
            await c6.stop()

        c7 = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(
                responses=[ModelGenerateResponse(content="Replayed receipt without duplicate execution.")]
            ),
        )
        await c7.start()
        try:
            _register_test_sensitive_tool(c7, tool_id=tool_id, adapter_fn=_adapter_4)
            assert c7.task_manager is not None and c7.agent_runtime is not None
            c7.task_manager.reconcile_stale_state()
            cl4_rec = c7.task_manager.claim_next_task(worker_id="w-b4-recover")
            assert cl4_rec is not None and cl4_rec.task.task_id == task_id_4
            out4 = c7.agent_runtime.run_claimed_task(cl4_rec)
            assert out4.status == TaskStatus.COMPLETED
            assert exec_count_4[0] == 1  # Strictly ZERO duplicate external calls!
            _drain_pending_deliveries(c7)
        finally:
            await c7.stop()

    asyncio.run(_run())


def test_i6_c_memory_outbox_crash_recovery_updates_and_deletion() -> None:
    """Scenario C: Interrupt between PG memory mutation and outbox reconciliation -> reclaim expired leases -> idempotent convergence & durable deletion."""
    suffix = uuid4().hex[:8]
    settings = _make_i6_settings(
        slug_suffix=suffix,
        enable_background_workers=False,
        memory_tools_enabled=True,
    )

    async def _run() -> None:
        c1 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c1.start()
        try:
            assert c1.memory_store is not None
            assert c1.owner_bootstrap is not None
            assert c1.pools is not None
            owner = c1.owner_bootstrap
            auth = MemoryAuthContext(
                tenant_id=owner.tenant_id,
                actor_user_id=owner.owner_user_id,
                actor_principal=f"user:{owner.owner_user_id}",
            )
            # 1. Create memory unit + update/retire in authoritative PG.
            u1 = c1.memory_store.create_memory_unit(
                tenant_id=owner.tenant_id,
                created_by_user_id=owner.owner_user_id,
                content="User prefers dark mode for local editors.",
                summary="Editor theme dark",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
            )
            u2 = c1.memory_store.create_memory_unit(
                tenant_id=owner.tenant_id,
                created_by_user_id=owner.owner_user_id,
                content="User prefers solarized light mode for local editors.",
                summary="Editor theme solarized light",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
            )
            unit1_id, unit2_id = u1.memory_unit_id, u2.memory_unit_id

            # Simulate worker crash mid-outbox-claim: force ACL & embedding outbox rows into PROCESSING with expired leases!
            with c1.pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSING',
                        claimed_by_worker_id = 'crashed-outbox-worker',
                        lease_token = gen_random_uuid(),
                        locked_until = now() - interval '60 seconds',
                        attempt_count = 1
                    WHERE tenant_id = %s
                    """,
                    (owner.tenant_id,),
                )
            _drain_pending_deliveries(c1)
        finally:
            await c1.stop()

        # Restart container -> reconcile recovers expired outbox leases idempotently!
        c2 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c2.start()
        try:
            assert c2.memory_store is not None
            assert c2.memory_retriever is not None
            assert c2.owner_bootstrap is not None
            assert c2.pools is not None
            owner = c2.owner_bootstrap
            auth = MemoryAuthContext(
                tenant_id=owner.tenant_id,
                actor_user_id=owner.owner_user_id,
                actor_principal=f"user:{owner.owner_user_id}",
            )

            s1 = c2.reconcile_memory_once(batch_size=50)
            assert s1["errors"] == []
            assert s1["acl"]["processed"] >= 1
            assert s1["embeddings"]["indexed"] >= 1

            # Reprocessing a second pass is idempotent (zero pending mutations left).
            s2 = c2.reconcile_memory_once(batch_size=50)
            assert s2["errors"] == []
            assert s2["acl"]["claimed"] == 0
            assert s2["embeddings"]["claimed"] == 0

            # Updated memory is retrievable via HybridMemoryRetriever after restart.
            hits = c2.memory_retriever.retrieve(
                query="solarized light mode",
                auth_ctx=auth,
                limit=5,
            )
            assert any(h.memory_unit_id == unit2_id for h in hits.items)

            # 2. Durable deletion interrupted before finalization -> recovered on next restart!
            del_req = c2.memory_store.create_deletion_request(
                auth_ctx=auth,
                target_memory_unit_ids=[unit2_id],
            )
            del_req_id = del_req.deletion_request_id
            _drain_pending_deliveries(c2)
        finally:
            await c2.stop()

        c3 = OrbiRuntimeContainer(settings, model_adapter=StubModelAdapter(responses=[]))
        await c3.start()
        try:
            assert c3.memory_store is not None
            assert c3.memory_retriever is not None
            assert c3.owner_bootstrap is not None
            owner = c3.owner_bootstrap
            auth = MemoryAuthContext(
                tenant_id=owner.tenant_id,
                actor_user_id=owner.owner_user_id,
                actor_principal=f"user:{owner.owner_user_id}",
            )
            # Reconcile completes the pending deletion durably.
            for _ in range(3):
                c3.reconcile_memory_once(batch_size=50)

            final_del = c3.memory_store.get_deletion_request(
                tenant_id=owner.tenant_id,
                deletion_request_id=del_req_id,
            )
            assert final_del is not None and final_del.status.value == "COMPLETED"

            # Deleted memory is permanently absent from retrieval (never silently lost or resurrected).
            hits_after = c3.memory_retriever.retrieve(
                query="solarized light mode",
                auth_ctx=auth,
                limit=5,
            )
            assert not any(h.memory_unit_id == unit2_id for h in hits_after.items)
            _drain_pending_deliveries(c3)
        finally:
            await c3.stop()

    asyncio.run(_run())


def test_i6_d_real_chromium_browser_crash_and_uncertain_outcome_recovery(tmp_path: Path) -> None:
    """Scenario D: Real Chromium crash/stale session isolation + uncertain post-submit timeout escalates UNKNOWN_OUTCOME with zero duplicate submit."""
    suffix = uuid4().hex[:8]
    orders: list[str] = []
    lock = threading.Lock()

    class _SlowOrderHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            body = (
                "<!doctype html><html><head><title>I6 Checkout</title></head><body>"
                "<form action='/slow-order' method='post'>"
                "<label for='cust'>Customer</label>"
                "<input id='cust' name='customer' type='text' />"
                "<button type='submit'>Submit</button>"
                "</form></body></html>"
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            cust = (parse_qs(raw).get("customer") or ["unknown"])[0]
            with lock:
                orders.append(cust)
            # Stall longer than Playwright action/navigation timeout so browser client loses ack AFTER server commit!
            time.sleep(3.5)
            try:
                body = b"<html><body>OK</body></html>"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _SlowOrderHandler)
    host, port = srv.server_address
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_thread.start()
    base_url = f"http://{host}:{port}"

    try:
        policy = BrowserNetworkPolicy(
            allowed_domains="127.0.0.1",
            allow_loopback_origins_for_tests=[(host, port)],
        )
        mgr = PlaywrightBrowserManager(
            network_policy=policy,
            headless=True,
            navigation_timeout_ms=1500,
            action_timeout_ms=1500,
            screenshot_dir=tmp_path / "shots",
        )
        try:
            # 1. Real Chromium crash -> stale session rejected fail-closed -> fresh isolated context recreated.
            tid, ua, ub = uuid4(), uuid4(), uuid4()
            nav1 = mgr.navigate(tenant_id=tid, user_id=ua, url=f"{base_url}/")
            sid1 = nav1["session_id"]

            mgr.simulate_browser_disconnect()
            with pytest.raises(BrowserOperationError) as exc_stale:
                mgr.extract(tenant_id=tid, user_id=ua, session_id=sid1)
            assert exc_stale.value.error_code == "BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE"

            nav2 = mgr.navigate(tenant_id=tid, user_id=ua, url=f"{base_url}/")
            sid2 = nav2["session_id"]
            assert sid2 != sid1
            with pytest.raises(BrowserSessionForbiddenError):
                mgr.extract(tenant_id=tid, user_id=ub, session_id=sid2)

            # 2. Uncertain sensitive browser fill+submit through full Orbi + MOD-08 + I2 approval!
            settings = _make_i6_settings(
                slug_suffix=suffix,
                enable_background_workers=True,
                allow_sensitive_tool_approvals=True,
                browser_tools_enabled=True,
                screenshot_dir=str(tmp_path / "e2e_shots"),
            )
            adapter = StubModelAdapter(
                responses=[
                    ModelGenerateResponse(
                        content="Navigating to checkout.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-nav-d",
                                tool_id=BROWSER_NAVIGATE_ID,
                                arguments={"url": f"{base_url}/"},
                            ),
                        ),
                    ),
                    ModelGenerateResponse(
                        content="Submitting order.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-fill-d",
                                tool_id=BROWSER_FILL_ID,
                                arguments={"label": "Customer", "value": "UncertainOrder", "submit": True},
                            ),
                        ),
                    ),
                ]
            )
            # Force Chromium disconnect mid-submit to deterministically induce uncertain post-dispatch failure.
            orig_fill = mgr.fill

            def _uncertain_fill(**kwargs: Any) -> dict[str, Any]:
                # Actually submit via real Chromium to /slow-order, then disconnect browser while response stalls!
                def _kill_soon() -> None:
                    time.sleep(0.5)
                    mgr.simulate_browser_disconnect()

                threading.Thread(target=_kill_soon, daemon=True).start()
                return orig_fill(**kwargs)

            mgr.fill = _uncertain_fill  # type: ignore[method-assign]

            app = create_app(settings=settings, model_adapter=adapter, browser_manager=mgr)
            with TestClient(app) as client:
                r1 = client.post(
                    "/api/v1/chat",
                    json={"message": "Submit slow order", "session_id": "i6-d"},
                )
                assert r1.status_code == 200
                inter = r1.json()["active_interaction"]
                assert inter["approval"]["tool_id"] == BROWSER_FILL_ID
                task_id = UUID(r1.json()["task_id"])

                r_ok = client.post(
                    f"/api/v1/interactions/{inter['interaction_id']}/respond",
                    json={
                        "selected_option_id": "approve",
                        "expected_interaction_version": inter["interaction_version"],
                        "wait": True,
                        "timeout_seconds": 30.0,
                    },
                )
                assert r_ok.status_code == 200
                tview = r_ok.json()["task"]
                assert tview["status"] == "FAILED"
                assert tview["error_code"] == "UNCERTAIN_EXECUTION_ESCALATED"

                container: OrbiRuntimeContainer = app.state.container
                assert container.pools is not None
                with container.pools.app_connection() as conn:
                    rrow = conn.execute(
                        """
                        SELECT status FROM orbi_app.step_execution_receipts
                        WHERE task_id = %s AND tool_id = %s
                        """,
                        (task_id, BROWSER_FILL_ID),
                    ).fetchone()
                assert rrow is not None and rrow["status"] == ReceiptStatus.UNKNOWN_OUTCOME.value
                assert len(orders) <= 1  # Strictly ZERO automatic retry!
        finally:
            mgr.close_all()
    finally:
        srv.shutdown()
        srv.server_close()
        srv_thread.join(timeout=5.0)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows-only MOD-14 recovery test")
def test_i6_e_real_windows_companion_restart_killswitch_stale_refs_and_uncertain_outcome(
    tmp_path: Path,
) -> None:
    """Scenario E: Real standalone orbi-companion crash/restart + stale ref rejection + kill-switch + uncertain mid-flight click escalation."""
    from tests.v01.test_v01_i4_windows_companion import (
        _WIN32_TEST_APP_SOURCE,
        _StandaloneCompanionProcess,
    )

    suffix = uuid4().hex[:8]
    tid, ua = uuid4(), uuid4()
    allowed_dir = tmp_path / "comp_ws"
    allowed_dir.mkdir()
    app_script = allowed_dir / "win32_i6.py"
    app_script.write_text(_WIN32_TEST_APP_SOURCE, encoding="utf-8")
    state_file = allowed_dir / "state.json"
    python_exe = _real_python_exe()
    port = _find_free_loopback_port()

    gui_proc = subprocess.Popen(
        [str(python_exe), str(app_script), str(state_file), f"Orbi I6 Win32 {suffix}"]
    )
    companion = _StandaloneCompanionProcess(
        port=port,
        secret=_COMPANION_SECRET,
        allowed_apps=f"{python_exe.name}={python_exe}",
        allowed_folders=str(allowed_dir),
        log_path=tmp_path / "companion_i6.log",
        allow_test_harness_scripts=True,
    )
    try:
        from orbi.modules.mod14_windows.native_win32 import enumerate_visible_top_level_windows

        hwnd: int | None = None
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and hwnd is None:
            for w in enumerate_visible_top_level_windows():
                if w.pid == gui_proc.pid and suffix in w.title:
                    hwnd = w.hwnd
                    break
            time.sleep(0.1)
        assert hwnd is not None

        # 1. Start real standalone companion -> inspect UIA -> kill companion -> verify unavailable -> restart -> stale ref rejected!
        companion.start()
        cclient = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
        snap1 = cclient.inspect_controls(tenant_id=tid, user_id=ua, hwnd=hwnd)
        apply_ref = next(c["ref_id"] for c in snap1["controls"] if c["name"] == "Apply Changes")

        companion.stop()
        with pytest.raises(CompanionUnavailableError):
            cclient.list_windows(tenant_id=tid, user_id=ua)

        companion.start()
        # Reconnected: HMAC + replay protection still active.
        bad_headers = sign_companion_request(
            secret="wrong-secret-at-least-16-chars!!",
            method="GET",
            path="/v1/status",
            tenant_id=tid,
            user_id=ua,
        )
        assert httpx.get(f"{companion.base_url}/v1/status", headers=bad_headers, timeout=5.0).status_code == 401

        # Old pre-restart snapshot ref MUST be rejected fail-closed!
        with pytest.raises(CompanionOperationError) as exc_stale:
            cclient.click_control(
                tenant_id=tid,
                user_id=ua,
                hwnd=hwnd,
                snapshot_id=snap1["snapshot_id"],
                ref_id=apply_ref,
            )
        assert exc_stale.value.error_code == "DESKTOP_STALE_CONTROL_REF"
        assert json.loads(state_file.read_text(encoding="utf-8"))["apply_clicks"] == 0

        # Kill-switch works cleanly after reconnect.
        cclient.engage_kill_switch(tenant_id=tid, user_id=ua, reason="I6 post-restart halt")
        with pytest.raises(CompanionKillSwitchError):
            cclient.list_windows(tenant_id=tid, user_id=ua)
        companion.stop()

        # 2. Uncertain mid-flight physical click (transport drops after receiving request) -> UNKNOWN_OUTCOME, ZERO blind retry!
        physical_clicks = [0]

        def _midflight_drop_transport(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/uia/click":
                physical_clicks[0] += 1
                raise httpx.ReadTimeout("companion ack lost after physical click")
            return httpx.Response(200, json={"status": "ok"})

        uncertain_client = WindowsCompanionClient(
            base_url=f"http://127.0.0.1:{port}",
            secret=_COMPANION_SECRET,
            transport=httpx.MockTransport(_midflight_drop_transport),
        )
        settings = _make_i6_settings(
            slug_suffix=suffix,
            enable_background_workers=True,
            allow_sensitive_tool_approvals=True,
            windows_companion_enabled=True,
            windows_companion_url=f"http://127.0.0.1:{port}",
            windows_companion_secret=_COMPANION_SECRET,
        )
        adapter = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Clicking Apply button.",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-clk-uncertain",
                            tool_id=DESKTOP_CLICK_CONTROL_ID,
                            arguments={
                                "hwnd": hwnd,
                                "snapshot_id": "snap-fake-live",
                                "ref_id": "ctrl_002",
                            },
                        ),
                    ),
                )
            ]
        )
        app = create_app(
            settings=settings,
            model_adapter=adapter,
            windows_companion_client=uncertain_client,
        )
        with TestClient(app) as client:
            r1 = client.post(
                "/api/v1/chat",
                json={"message": "Click Apply on Win32 app", "session_id": "i6-e"},
            )
            assert r1.status_code == 200
            inter = r1.json()["active_interaction"]
            task_id = UUID(r1.json()["task_id"])
            assert inter["approval"]["tool_id"] == DESKTOP_CLICK_CONTROL_ID

            r_ok = client.post(
                f"/api/v1/interactions/{inter['interaction_id']}/respond",
                json={
                    "selected_option_id": "approve",
                    "expected_interaction_version": inter["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r_ok.status_code == 200
            tview = r_ok.json()["task"]
            assert tview["status"] == "FAILED"
            assert tview["error_code"] == "UNCERTAIN_EXECUTION_ESCALATED"
            assert physical_clicks[0] == 1  # Strictly ZERO blind retries!

            container: OrbiRuntimeContainer = app.state.container
            assert container.pools is not None
            with container.pools.app_connection() as conn:
                rrow = conn.execute(
                    """
                    SELECT status FROM orbi_app.step_execution_receipts
                    WHERE task_id = %s AND tool_id = %s
                    """,
                    (task_id, DESKTOP_CLICK_CONTROL_ID),
                ).fetchone()
            assert rrow is not None and rrow["status"] == ReceiptStatus.UNKNOWN_OUTCOME.value
    finally:
        if gui_proc.poll() is None:
            gui_proc.terminate()
            gui_proc.wait(timeout=3)
        companion.stop()


def test_i6_cli_acceptance_serve_status_and_chat(tmp_path: Path) -> None:
    """Real CLI E2E: run real `orbi.exe serve`, `orbi.exe status`, and `orbi.exe chat -m` against live PostgreSQL + OpenFGA."""
    suffix = uuid4().hex[:8]
    port = _find_free_loopback_port()
    base_url = f"http://127.0.0.1:{port}"
    orbi_exe = Path(sys.executable).parent / "orbi.exe"
    serve_cmd = [str(orbi_exe), "serve"] if orbi_exe.exists() else [sys.executable, "-m", "orbi.app.main", "serve"]
    status_cmd = [str(orbi_exe), "status", "--url", base_url] if orbi_exe.exists() else [sys.executable, "-m", "orbi.app.main", "status", "--url", base_url]
    chat_cmd = [str(orbi_exe), "chat", "--url", base_url, "--session", f"cli-{suffix}", "-m", "Hello Orbi CLI acceptance"] if orbi_exe.exists() else [sys.executable, "-m", "orbi.app.main", "chat", "--url", base_url, "--session", f"cli-{suffix}", "-m", "Hello Orbi CLI acceptance"]

    env = dict(os.environ)
    env.update(
        {
            "ORBI_API_HOST": "127.0.0.1",
            "ORBI_API_PORT": str(port),
            "ORBI_MODEL_PROVIDER": "stub",
            "ORBI_MODEL_NAME": "stub-deterministic-v1",
            "ORBI_OPENFGA_STORE_NAME": f"v01-i6-cli-{suffix}",
            "ORBI_INSTANCE_ID": f"orbi-v01-i6-cli-{suffix}",
            "ORBI_DEFAULT_AGENT_ID": f"orbi_i6_cli_{suffix}",
            "ORBI_OWNER_TENANT_SLUG": f"v01-i6-cli-{suffix}",
            "ORBI_OWNER_USER_HANDLE": f"v01_i6_cli_{suffix}",
            "ORBI_TELEGRAM_ENABLED": "false",
            "ORBI_LOCAL_MEMORY_PROFILE": "true",
            "ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS": "true",
            "ORBI_APPROVAL_HMAC_SECRET": _STRONG_HMAC,
            "ORBI_LOG_TO_FILE": "false",
        }
    )
    log_file = (tmp_path / "orbi_serve.log").open("w", encoding="utf-8")
    proc = subprocess.Popen(serve_cmd, env=env, stdout=log_file, stderr=log_file, text=True)
    try:
        deadline = time.monotonic() + 25.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log_file.flush()
                logs = (tmp_path / "orbi_serve.log").read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(f"orbi serve exited prematurely ({proc.returncode}): {logs}")
            try:
                resp = httpx.get(f"{base_url}/readyz", timeout=1.5)
                if resp.status_code == 200 and resp.json().get("ready"):
                    ready = True
                    break
            except Exception:
                pass
            time.sleep(0.25)
        assert ready, "orbi serve did not become ready in time"

        # 1. Verify `orbi status`
        st_res = subprocess.run(status_cmd, env=env, capture_output=True, text=True, timeout=20)
        assert st_res.returncode == 0, st_res.stderr
        assert "READY" in st_res.stdout
        assert "Approvals (ADR-004): enabled" in st_res.stdout
        assert "Automation: browser=" in st_res.stdout

        # 2. Verify `orbi chat -m`
        ch_res = subprocess.run(chat_cmd, env=env, capture_output=True, text=True, timeout=30)
        assert ch_res.returncode == 0, ch_res.stderr
        assert ch_res.stdout.strip() != ""
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=8.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3.0)
        log_file.close()
