"""End-to-end tests for M2: MOD-08 Tool Execution Gateway and starter tools."""

from __future__ import annotations

import socket
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import (
    PostgresTaskStateStore,
    TaskExecutionSnapshot,
    TaskManager,
    TaskStatus,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolStatus,
)
from orbi.modules.mod08_gateway import (
    ApprovalRequiredError,
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
    ImmutableRetryIdentityError,
    InvalidToolArgumentsError,
    OutputProvenance,
    ReceiptStatus,
    StaleClaimEpochFencedError,
    TaskCancelledOrNotRunnableError,
    TaskNotRunnableError,
    TerminalToolError,
    ToolCallIntent,
    ToolExecutionGateway,
    UncertainExecutionEscalationError,
    UnknownOrDisabledToolError,
)
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    register_starter_tools,
)

_EMPTY_OBJ_SCHEMA = {"type": "object", "properties": {}, "additionalProperties": True}


class _SimulatedWorkerCrash(BaseException):
    """Simulates sudden worker process loss right after external side effect."""


@dataclass
class _M2Env:
    pools: DatabasePools
    audit: AuditService
    tool_registry: ToolRegistry
    agent_registry: AgentRegistry
    openfga_client: OpenFGAClient
    authz: AuthorizationService
    discovery: ToolDiscoveryService
    task_state: PostgresTaskStateStore
    task_manager: TaskManager
    gateway: ToolExecutionGateway
    tenant_id: UUID
    alice_id: UUID
    bob_id: UUID
    agent_id: str
    instance_id: str
    clock_res: str
    notes_alice_res: str
    notes_shared_res: str
    fixed_now: datetime

    def new_running_task(
        self,
        *,
        user_id: UUID | None = None,
        worker_id: str = "worker-1",
        claim_epoch: int = 1,
        lease_ttl_seconds: float = 60.0,
        resume_token_id: UUID | None = None,
        expires_at: datetime | None = None,
    ) -> TaskExecutionSnapshot:
        owner_id = user_id or self.alice_id
        created = self.task_manager.create_task(
            tenant_id=self.tenant_id,
            owner_user_id=owner_id,
            agent_id=self.agent_id,
            title="M2 Gateway Test Task",
            expires_at=expires_at,
            enqueue=False,
        )
        lease_until = self.fixed_now + timedelta(seconds=lease_ttl_seconds)
        with self.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'RUNNING',
                    claimed_by_worker_id = %s,
                    claim_epoch = %s,
                    lease_expires_at = %s,
                    resume_token_id = %s,
                    updated_at = now()
                WHERE task_id = %s
                """,
                (worker_id, claim_epoch, lease_until, resume_token_id, created.task_id),
            )
        snap = self.task_state.get_task_snapshot(created.task_id)
        assert snap is not None
        return snap

    def advance_claim(
        self,
        task_id: UUID,
        *,
        worker_id: str,
        claim_epoch: int,
        lease_expires_at: datetime | None,
        resume_token_id: UUID | None = None,
    ) -> TaskExecutionSnapshot:
        with self.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'RUNNING',
                    claimed_by_worker_id = %s,
                    claim_epoch = %s,
                    lease_expires_at = %s,
                    resume_token_id = COALESCE(%s, resume_token_id),
                    updated_at = now()
                WHERE task_id = %s
                """,
                (worker_id, claim_epoch, lease_expires_at, resume_token_id, task_id),
            )
        snap = self.task_state.get_task_snapshot(task_id)
        assert snap is not None
        return snap

    def request_cancellation(self, task_id: UUID) -> TaskExecutionSnapshot:
        self.task_manager.request_cancellation(task_id, actor="pytest:m2_cancel")
        snap = self.task_state.get_task_snapshot(task_id)
        assert snap is not None
        return snap


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


@pytest.fixture
def m2_env(db_pools: DatabasePools, m0_settings: OrbiSettings):
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    bob_id = uuid4()
    agent_id = f"m2_agent_{suffix}"
    instance_id = f"oci_core_{suffix}"
    clock_res = f"clock_{suffix}"
    notes_alice_res = f"notes_alice_{suffix}"
    notes_shared_res = f"notes_shared_{suffix}"
    fixed_now = datetime(2026, 11, 19, 15, 0, 0, tzinfo=timezone.utc)

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"m2-tenant-{suffix}", "M2 Household Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s), (%s, %s, %s)
            """,
            (
                alice_id,
                f"m2-alice-{suffix}",
                "Alice",
                bob_id,
                f"m2-bob-{suffix}",
                "Bob",
            ),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER'), (%s, %s, 'MEMBER')
            """,
            (tenant_id, alice_id, tenant_id, bob_id),
        )

    audit = AuditService(db_pools)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        client,
        store_name=f"m2-store-{suffix}",
        audit_service=audit,
    )
    authz.bootstrap(actor="pytest:m2_bootstrap")
    task_state = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
    )
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        task_state=task_state,
        audit_service=audit,
        clock=lambda: fixed_now,
    )

    register_starter_tools(
        tool_registry,
        gateway,
        db_pools,
        clock=lambda: fixed_now,
        actor="pytest:m2_starter",
    )
    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="M2 Starter Assistant",
            role_description="Executes time and personal note starter tools",
            configured_tool_ids=(
                UTILITY_GET_CURRENT_TIME_ID,
                NOTES_LIST_NOTES_ID,
                NOTES_ADD_NOTE_ID,
            ),
        )
    )

    starter_tuples = [
        TupleKey(user=f"user:{alice_id}", relation="admin", object=f"tenant:{tenant_id}"),
        TupleKey(user=f"user:{bob_id}", relation="member", object=f"tenant:{tenant_id}"),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"instance:{instance_id}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}#member",
            relation="allowed_user",
            object=f"agent:{agent_id}",
        ),
        # Grant starter tools to agent, household members, and instance
        *(
            TupleKey(
                user=f"agent:{agent_id}",
                relation="allowed_agent",
                object=f"tool:{tid}",
            )
            for tid in (
                UTILITY_GET_CURRENT_TIME_ID,
                NOTES_LIST_NOTES_ID,
                NOTES_ADD_NOTE_ID,
            )
        ),
        *(
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"tool:{tid}",
            )
            for tid in (
                UTILITY_GET_CURRENT_TIME_ID,
                NOTES_LIST_NOTES_ID,
                NOTES_ADD_NOTE_ID,
            )
        ),
        *(
            TupleKey(
                user=f"instance:{instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in (
                UTILITY_GET_CURRENT_TIME_ID,
                NOTES_LIST_NOTES_ID,
                NOTES_ADD_NOTE_ID,
            )
        ),
        # Resources: clock readable by household; notes_alice private; notes_shared readable by household
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
        TupleKey(
            user=f"tenant:{tenant_id}#member",
            relation="reader",
            object=f"resource:{clock_res}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"resource:{notes_alice_res}",
        ),
        TupleKey(
            user=f"user:{alice_id}",
            relation="owner",
            object=f"resource:{notes_alice_res}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"resource:{notes_shared_res}",
        ),
        TupleKey(
            user=f"user:{alice_id}",
            relation="owner",
            object=f"resource:{notes_shared_res}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}#member",
            relation="reader",
            object=f"resource:{notes_shared_res}",
        ),
    ]
    authz.update_policy_tuples(writes=starter_tuples, actor="pytest:m2_policy")

    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    env = _M2Env(
        pools=db_pools,
        audit=audit,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        openfga_client=client,
        authz=authz,
        discovery=discovery,
        task_state=task_state,
        task_manager=task_manager,
        gateway=gateway,
        tenant_id=tenant_id,
        alice_id=alice_id,
        bob_id=bob_id,
        agent_id=agent_id,
        instance_id=instance_id,
        clock_res=clock_res,
        notes_alice_res=notes_alice_res,
        notes_shared_res=notes_shared_res,
        fixed_now=fixed_now,
    )
    try:
        yield env
    finally:
        with db_pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'CANCELLED',
                    cancellation_requested = TRUE,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND status NOT IN (
                      'COMPLETED',
                      'FAILED',
                      'CANCELLED',
                      'CANCELLED_AFTER_EXTERNAL_COMMIT',
                      'EXPIRED'
                  )
                """,
                (tenant_id,),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'SUPERSEDED',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id,),
            )
        client.close()


def test_m2_exact_schema_tables_without_m3_frontload(db_pools: DatabasePools) -> None:
    with db_pools.app_connection() as conn:
        rows = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'orbi_app' AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        ).fetchall()

    table_names = [row["table_name"] for row in rows]
    expected_m2_tables = {
        "agent_definitions",
        "alembic_version",
        "audit_events",
        "authz_policy_state",
        "personal_notes",
        "step_execution_receipts",
        "tenant_memberships",
        "tenants",
        "tool_definitions",
        "users",
    }
    assert expected_m2_tables.issubset(set(table_names))


def test_starter_tools_discovery_and_successful_gateway_execution(m2_env: _M2Env) -> None:
    discovered = m2_env.discovery.discover_tools_for_agent(
        tenant_id=m2_env.tenant_id,
        user_id=m2_env.alice_id,
        agent_id=m2_env.agent_id,
        instance_id=m2_env.instance_id,
    )
    assert [t.tool_id for t in discovered.authorized_tools] == [
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
    ]

    task = m2_env.new_running_task()
    cid = uuid4()

    # 1. utility.get_current_time in Asia/Kolkata
    time_res = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-time",
            tool_id=UTILITY_GET_CURRENT_TIME_ID,
            arguments={"timezone": "Asia/Kolkata"},
            target_resource=m2_env.clock_res,
            worker_id="worker-1",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert time_res.status == ReceiptStatus.CONFIRMED_SUCCESS
    assert time_res.provenance == OutputProvenance.INTERNAL_TRUSTED
    assert time_res.output == {
        "utc_iso": "2026-11-19T15:00:00Z",
        "local_iso": "2026-11-19T20:30:00+05:30",
        "timezone": "Asia/Kolkata",
        "unix_epoch_ms": int(m2_env.fixed_now.timestamp() * 1000),
    }

    # 2. notes.add_note on Alice's private notes resource and shared resource
    add_private = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-add-private",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Tax PIN", "body": "Private details", "tags": ["finance"]},
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-1",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert add_private.status == ReceiptStatus.CONFIRMED_SUCCESS
    assert add_private.output["deduplicated"] is False
    assert add_private.output["resource_id"] == f"resource:{m2_env.notes_alice_res}"

    add_shared = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-add-shared",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Groceries", "body": "Buy oat milk", "tags": ["home"]},
            target_resource=m2_env.notes_shared_res,
            worker_id="worker-1",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert add_shared.status == ReceiptStatus.CONFIRMED_SUCCESS

    # 3. Bob lists shared notes (sees only Groceries, never Alice's private note)
    bob_task = m2_env.new_running_task(user_id=m2_env.bob_id, worker_id="worker-bob")
    list_shared = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.bob_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=bob_task.task_id,
            execution_id=bob_task.execution_id,
            logical_step_id="step-list-shared",
            tool_id=NOTES_LIST_NOTES_ID,
            arguments={"query": "oat"},
            target_resource=m2_env.notes_shared_res,
            worker_id="worker-bob",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert list_shared.output["count"] == 1
    assert list_shared.output["notes"][0]["title"] == "Groceries"

    # 4. Verify MOD-15 correlated audit trail and persisted receipt rows
    receipt = m2_env.gateway.get_receipt(add_private.receipt_id)
    assert receipt is not None
    assert receipt["status"] == ReceiptStatus.CONFIRMED_SUCCESS.value
    assert receipt["dispatched_claim_epoch"] == 1

    events = m2_env.audit.list_by_correlation(cid)
    event_types = [e["event_type"] for e in events]
    assert event_types.count("TOOL_EXECUTED") == 4
    assert "authz.stage2_execution" in event_types


def test_gateway_rejects_unknown_disabled_and_invalid_arguments(m2_env: _M2Env) -> None:
    task = m2_env.new_running_task()
    cid = uuid4()

    # Unknown tool ID
    with pytest.raises(UnknownOrDisabledToolError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-unknown",
                tool_id="invented.magic_tool",
                arguments={},
                target_resource=m2_env.clock_res,
                worker_id="worker-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    # Registered yet DISABLED tool
    disabled_id = f"m2_{uuid4().hex[:8]}.disabled_probe"
    m2_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=disabled_id,
            tool_version="1.0.0",
            status=ToolStatus.DISABLED,
            display_name="Disabled Probe",
            description="Disabled tool must fail closed at Gate 1",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
        )
    )
    with pytest.raises(UnknownOrDisabledToolError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-disabled",
                tool_id=disabled_id,
                arguments={},
                target_resource=m2_env.clock_res,
                worker_id="worker-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    # Invalid arguments against MOD-07 JSON Schema (missing body, extra key)
    with pytest.raises(InvalidToolArgumentsError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-bad-args",
                tool_id=NOTES_ADD_NOTE_ID,
                arguments={"title": "Missing Body", "unexpected": 1},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    # Invalid IANA timezone surfaces TerminalToolError and marks receipt CONFIRMED_FAILURE_TERMINAL
    with pytest.raises(TerminalToolError, match="Unsupported|timezone"):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-bad-tz",
                tool_id=UTILITY_GET_CURRENT_TIME_ID,
                arguments={"timezone": "Mars/Olympus_Mons"},
                target_resource=m2_env.clock_res,
                worker_id="worker-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )
    bad_tz_receipt = m2_env.gateway.get_receipt_by_step(
        task.task_id, task.execution_id, "step-bad-tz"
    )
    assert bad_tz_receipt is not None
    assert bad_tz_receipt["status"] == ReceiptStatus.CONFIRMED_FAILURE_TERMINAL.value
    assert bad_tz_receipt["error_code"] == "INVALID_TIMEZONE"

    events = m2_env.audit.list_by_correlation(cid)
    assert [e["event_type"] for e in events if e["event_type"].startswith("gateway.") or e["event_type"] == "TOOL_FAILED_TERMINAL"] == [
        "gateway.tool.unknown_or_disabled",
        "gateway.tool.unknown_or_disabled",
        "gateway.tool.invalid_arguments",
        "TOOL_FAILED_TERMINAL",
    ]


def test_gateway_stage2_authz_denial_unavailable_and_sensitivity_gate(
    m2_env: _M2Env,
) -> None:
    bob_task = m2_env.new_running_task(user_id=m2_env.bob_id, worker_id="worker-bob")
    alice_task = m2_env.new_running_task(user_id=m2_env.alice_id, worker_id="worker-alice")
    cid = uuid4()

    # 1. Bob cannot read Alice's private notes or write shared notes
    with pytest.raises(AuthorizationDeniedError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.bob_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=bob_task.task_id,
                execution_id=bob_task.execution_id,
                logical_step_id="step-bob-read-priv",
                tool_id=NOTES_LIST_NOTES_ID,
                arguments={},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-bob",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    with pytest.raises(AuthorizationDeniedError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.bob_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=bob_task.task_id,
                execution_id=bob_task.execution_id,
                logical_step_id="step-bob-write-shared",
                tool_id=NOTES_ADD_NOTE_ID,
                arguments={"title": "Unauthorized", "body": "Should fail Stage-2"},
                target_resource=m2_env.notes_shared_res,
                worker_id="worker-bob",
                claim_epoch=1,
                correlation_id=cid,
            )
        )
    assert (
        m2_env.gateway.get_receipt_by_step(
            bob_task.task_id, bob_task.execution_id, "step-bob-write-shared"
        )
        is None
    )

    # 2. Gate 4 blocks SENSITIVE_WRITE and IRREVERSIBLE tools unconditionally (even with approval_id)
    ns = f"m2_{uuid4().hex[:8]}"
    sensitive_tool_id = f"{ns}.send_notice"
    irreversible_tool_id = f"{ns}.purge_archive"
    sensitive_called = False
    irreversible_called = False

    def _sensitive_adapter(ctx: Any, args: Any) -> dict[str, Any]:
        nonlocal sensitive_called
        sensitive_called = True
        return {"ok": True}

    def _irreversible_adapter(ctx: Any, args: Any) -> dict[str, Any]:
        nonlocal irreversible_called
        irreversible_called = True
        return {"ok": True}

    m2_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=sensitive_tool_id,
            tool_version="1.0.0",
            display_name="Send Notice",
            description="Sensitive write requiring HITL approval",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
            required_resource_relation=ResourceRelation.WRITER,
        )
    )
    m2_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=irreversible_tool_id,
            tool_version="1.0.0",
            display_name="Purge Archive",
            description="Irreversible deletion requiring HITL approval",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.IRREVERSIBLE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
            required_resource_relation=ResourceRelation.OWNER,
        )
    )
    m2_env.gateway.register_adapter(sensitive_tool_id, _sensitive_adapter)
    m2_env.gateway.register_adapter(irreversible_tool_id, _irreversible_adapter)

    m2_env.authz.update_policy_tuples(
        writes=[
            TupleKey(user=f"agent:{m2_env.agent_id}", relation="allowed_agent", object=f"tool:{tid}")
            for tid in (sensitive_tool_id, irreversible_tool_id)
        ]
        + [
            TupleKey(user=f"user:{m2_env.alice_id}", relation="allowed_user", object=f"tool:{tid}")
            for tid in (sensitive_tool_id, irreversible_tool_id)
        ]
        + [
            TupleKey(
                user=f"instance:{m2_env.instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in (sensitive_tool_id, irreversible_tool_id)
        ]
    )

    for tid, step in ((sensitive_tool_id, "step-sens"), (irreversible_tool_id, "step-irrev")):
        with pytest.raises(ApprovalRequiredError):
            m2_env.gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=m2_env.tenant_id,
                    actor_user_id=m2_env.alice_id,
                    agent_id=m2_env.agent_id,
                    instance_id=m2_env.instance_id,
                    task_id=alice_task.task_id,
                    execution_id=alice_task.execution_id,
                    logical_step_id=step,
                    tool_id=tid,
                    arguments={},
                    target_resource=m2_env.notes_alice_res,
                    worker_id="worker-alice",
                    claim_epoch=1,
                    approval_id=uuid4(),
                    correlation_id=cid,
                )
            )
    assert sensitive_called is False
    assert irreversible_called is False

    # 3. OpenFGA unreachable fails closed with AuthorizationUnavailableError and writes zero receipts
    down_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.5)
    try:
        down_authz = AuthorizationService(
            m2_env.pools,
            down_client,
            store_name=m2_env.authz.store_name,
            audit_service=m2_env.audit,
        )
        down_gateway = ToolExecutionGateway(
            pools=m2_env.pools,
            tool_registry=m2_env.tool_registry,
            authz_service=down_authz,
            task_state=m2_env.task_state,
            audit_service=m2_env.audit,
            clock=lambda: m2_env.fixed_now,
        )
        with pytest.raises(AuthorizationUnavailableError):
            down_gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=m2_env.tenant_id,
                    actor_user_id=m2_env.alice_id,
                    agent_id=m2_env.agent_id,
                    instance_id=m2_env.instance_id,
                    task_id=alice_task.task_id,
                    execution_id=alice_task.execution_id,
                    logical_step_id="step-fga-down",
                    tool_id=NOTES_LIST_NOTES_ID,
                    arguments={},
                    target_resource=m2_env.notes_alice_res,
                    worker_id="worker-alice",
                    claim_epoch=1,
                    correlation_id=cid,
                )
            )
        assert (
            m2_env.gateway.get_receipt_by_step(
                alice_task.task_id, alice_task.execution_id, "step-fga-down"
            )
            is None
        )
    finally:
        down_client.close()

    events = m2_env.audit.list_by_correlation(cid)
    event_types = [e["event_type"] for e in events]
    assert event_types.count("gateway.sensitivity.approval_required_blocked") == 2
    assert any(
        e["event_type"] == "authz.stage2_execution"
        and e["outcome"] == AuditOutcome.FAILURE.value
        for e in events
    )


def test_gateway_idempotent_replay_crash_recovery_and_no_blind_retry(
    m2_env: _M2Env,
) -> None:
    task = m2_env.new_running_task(worker_id="worker-1", claim_epoch=1)
    cid = uuid4()

    # 1. Execute notes.add_note cleanly on worker-1 (claim_epoch=1)
    first = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-idemp",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={
                "title": "Flight Checklist",
                "body": "Passport and charger",
                "tags": ["travel"],
                "request_nonce": "nonce-w1",
            },
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-1",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert first.replayed_from_receipt is False

    # Hand lease to replacement worker-2 (claim_epoch=2) and change volatile request_nonce:
    # action_idempotency_key must stay identical and replay CONFIRMED_SUCCESS without duplicating note
    m2_env.advance_claim(
        task.task_id,
        worker_id="worker-2",
        claim_epoch=2,
        lease_expires_at=m2_env.fixed_now + timedelta(seconds=60),
    )
    replay = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-idemp",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={
                "title": "Flight Checklist",
                "body": "Passport and charger",
                "tags": ["travel"],
                "request_nonce": "nonce-w2",
            },
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-2",
            claim_epoch=2,
            correlation_id=cid,
        )
    )
    assert replay.replayed_from_receipt is True
    assert replay.receipt_id == first.receipt_id
    assert replay.action_idempotency_key == first.action_idempotency_key
    assert replay.output == first.output

    # Mutating semantic title on the same (task_id, execution_id, logical_step_id) raises ImmutableRetryIdentityError
    with pytest.raises(ImmutableRetryIdentityError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-idemp",
                tool_id=NOTES_ADD_NOTE_ID,
                arguments={
                    "title": "Tampered Checklist",
                    "body": "Passport and charger",
                    "tags": ["travel"],
                },
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-2",
                claim_epoch=2,
                correlation_id=cid,
            )
        )

    # 2. Simulated worker crash mid-DISPATCHING after add_note inserted into personal_notes ->
    #    W2 recovers via DISPATCHING -> UNKNOWN_OUTCOME -> PROVIDER_IDEMPOTENCY_KEY with identical key (1 row total)
    crash_task = m2_env.new_running_task(worker_id="worker-crash-1", claim_epoch=1)
    call_count = 0

    def _crashing_add_note(ctx: Any, args: Any) -> dict[str, Any]:
        nonlocal call_count
        call_count += 1
        # First write actually persists the note, then worker dies before Gate 8 commits CONFIRMED_SUCCESS
        with m2_env.pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.personal_notes (
                    note_id, tenant_id, owner_user_id, resource_id,
                    title, body, tags, source_action_idempotency_key
                )
                VALUES (%s, %s, %s, %s, %s, %s, '["crash"]'::jsonb, %s)
                ON CONFLICT (source_action_idempotency_key) DO NOTHING
                """,
                (
                    uuid4(),
                    ctx.tenant_id,
                    ctx.actor_user_id,
                    ctx.target_resource,
                    args["title"],
                    args["body"],
                    ctx.action_idempotency_key,
                ),
            )
        if call_count == 1:
            raise _SimulatedWorkerCrash("worker killed before receipt finalization")
        return {"note_id": "ok", "resource_id": ctx.target_resource}

    # Swap notes.add_note briefly to inject first-attempt crash, then restore real starter adapter
    m2_env.gateway.register_adapter(NOTES_ADD_NOTE_ID, _crashing_add_note)
    with pytest.raises(_SimulatedWorkerCrash):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=crash_task.task_id,
                execution_id=crash_task.execution_id,
                logical_step_id="step-crash-note",
                tool_id=NOTES_ADD_NOTE_ID,
                arguments={"title": "Crash Recovery Note", "body": "Only once", "tags": ["crash"]},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-crash-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    crashed_receipt = m2_env.gateway.get_receipt_by_step(
        crash_task.task_id, crash_task.execution_id, "step-crash-note"
    )
    assert crashed_receipt is not None
    assert crashed_receipt["status"] == ReceiptStatus.DISPATCHING.value

    # Restore real starter tools and recover as worker-crash-2 (claim_epoch=2)
    register_starter_tools(
        m2_env.tool_registry,
        m2_env.gateway,
        m2_env.pools,
        clock=lambda: m2_env.fixed_now,
    )
    m2_env.advance_claim(
        crash_task.task_id,
        worker_id="worker-crash-2",
        claim_epoch=2,
        lease_expires_at=m2_env.fixed_now + timedelta(seconds=60),
    )
    recovered = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=crash_task.task_id,
            execution_id=crash_task.execution_id,
            logical_step_id="step-crash-note",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Crash Recovery Note", "body": "Only once", "tags": ["crash"]},
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-crash-2",
            claim_epoch=2,
            correlation_id=cid,
        )
    )
    assert recovered.status == ReceiptStatus.CONFIRMED_SUCCESS
    assert recovered.output["deduplicated"] is True
    assert recovered.action_idempotency_key == crashed_receipt["action_idempotency_key"]

    listed = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=crash_task.task_id,
            execution_id=crash_task.execution_id,
            logical_step_id="step-verify-count",
            tool_id=NOTES_LIST_NOTES_ID,
            arguments={"query": "Crash Recovery Note"},
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-crash-2",
            claim_epoch=2,
            correlation_id=cid,
        )
    )
    assert listed.output["count"] == 1

    # 3. NON_IDEMPOTENT_NO_RECONCILE stuck in DISPATCHING refuses blind automatic retry
    non_idemp_id = f"m2_{uuid4().hex[:8]}.non_idemp_write"
    non_idemp_calls = 0

    def _non_idemp_adapter(ctx: Any, args: Any) -> dict[str, Any]:
        nonlocal non_idemp_calls
        non_idemp_calls += 1
        if non_idemp_calls == 1:
            raise _SimulatedWorkerCrash("died after external send")
        return {"ok": True}

    m2_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=non_idemp_id,
            tool_version="1.0.0",
            display_name="Non-Idempotent Low-Risk Write",
            description="No provider idempotency key; never blindly retry UNKNOWN_OUTCOME",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
            external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        )
    )
    m2_env.gateway.register_adapter(non_idemp_id, _non_idemp_adapter)
    m2_env.authz.update_policy_tuples(
        writes=[
            TupleKey(
                user=f"agent:{m2_env.agent_id}",
                relation="allowed_agent",
                object=f"tool:{non_idemp_id}",
            ),
            TupleKey(
                user=f"user:{m2_env.alice_id}",
                relation="allowed_user",
                object=f"tool:{non_idemp_id}",
            ),
            TupleKey(
                user=f"instance:{m2_env.instance_id}",
                relation="allowed_instance",
                object=f"tool:{non_idemp_id}",
            ),
        ]
    )

    ni_task = m2_env.new_running_task(worker_id="worker-ni-1", claim_epoch=1)
    with pytest.raises(_SimulatedWorkerCrash):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=ni_task.task_id,
                execution_id=ni_task.execution_id,
                logical_step_id="step-ni",
                tool_id=non_idemp_id,
                arguments={},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-ni-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    m2_env.advance_claim(
        ni_task.task_id,
        worker_id="worker-ni-2",
        claim_epoch=2,
        lease_expires_at=m2_env.fixed_now + timedelta(seconds=60),
    )
    with pytest.raises(UncertainExecutionEscalationError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=ni_task.task_id,
                execution_id=ni_task.execution_id,
                logical_step_id="step-ni",
                tool_id=non_idemp_id,
                arguments={},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-ni-2",
                claim_epoch=2,
                correlation_id=cid,
            )
        )
    assert non_idemp_calls == 1
    ni_receipt = m2_env.gateway.get_receipt_by_step(
        ni_task.task_id, ni_task.execution_id, "step-ni"
    )
    assert ni_receipt is not None
    assert ni_receipt["status"] == ReceiptStatus.UNKNOWN_OUTCOME.value


def test_gateway_stale_claims_cancellation_and_output_sanitization(m2_env: _M2Env) -> None:
    cid = uuid4()

    # 1. Execute successfully once, then verify stale zombie claim is fenced BEFORE receipt replay
    task = m2_env.new_running_task(worker_id="worker-1", claim_epoch=1, resume_token_id=uuid4())
    res = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-fence",
            tool_id=UTILITY_GET_CURRENT_TIME_ID,
            arguments={"timezone": "UTC"},
            target_resource=m2_env.clock_res,
            worker_id="worker-1",
            claim_epoch=1,
            resume_token_id=task.resume_token_id,
            expected_task_version=1,
            correlation_id=cid,
        )
    )
    assert res.status == ReceiptStatus.CONFIRMED_SUCCESS

    # Advance lease to worker-2 epoch 2; waking worker-1 (epoch 1) MUST be fenced
    m2_env.advance_claim(
        task.task_id,
        worker_id="worker-2",
        claim_epoch=2,
        lease_expires_at=m2_env.fixed_now + timedelta(seconds=60),
    )
    with pytest.raises(StaleClaimEpochFencedError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-fence",
                tool_id=UTILITY_GET_CURRENT_TIME_ID,
                arguments={"timezone": "UTC"},
                target_resource=m2_env.clock_res,
                worker_id="worker-1",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    # Expired lease on worker-2 is also fenced cleanly
    expired_task = m2_env.new_running_task(
        worker_id="worker-exp",
        claim_epoch=1,
        lease_ttl_seconds=-5.0,
    )
    with pytest.raises(StaleClaimEpochFencedError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=expired_task.task_id,
                execution_id=expired_task.execution_id,
                logical_step_id="step-exp",
                tool_id=UTILITY_GET_CURRENT_TIME_ID,
                arguments={},
                target_resource=m2_env.clock_res,
                worker_id="worker-exp",
                claim_epoch=1,
                correlation_id=cid,
            )
        )

    # Stale expected_task_version
    with pytest.raises(TaskNotRunnableError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-ver",
                tool_id=UTILITY_GET_CURRENT_TIME_ID,
                arguments={},
                target_resource=m2_env.clock_res,
                worker_id="worker-2",
                claim_epoch=2,
                expected_task_version=99,
                correlation_id=cid,
            )
        )

    # 2. Pre-dispatch cancellation aborts cleanly with zero note persisted
    cancelled_task = m2_env.new_running_task(worker_id="worker-c", claim_epoch=1)
    m2_env.request_cancellation(cancelled_task.task_id)
    with pytest.raises(TaskCancelledOrNotRunnableError):
        m2_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m2_env.tenant_id,
                actor_user_id=m2_env.alice_id,
                agent_id=m2_env.agent_id,
                instance_id=m2_env.instance_id,
                task_id=cancelled_task.task_id,
                execution_id=cancelled_task.execution_id,
                logical_step_id="step-pre-cancel",
                tool_id=NOTES_ADD_NOTE_ID,
                arguments={"title": "Must Not Persist", "body": "Cancelled before Gate 5"},
                target_resource=m2_env.notes_alice_res,
                worker_id="worker-c",
                claim_epoch=1,
                correlation_id=cid,
            )
        )
    assert (
        m2_env.gateway.get_receipt_by_step(
            cancelled_task.task_id, cancelled_task.execution_id, "step-pre-cancel"
        )
        is None
    )

    # 3. Output sanitization + mid-execution cancellation race + UNTRUSTED_EXTERNAL provenance
    leak_tool_id = f"m2_{uuid4().hex[:8]}.external_leak"
    race_task = m2_env.new_running_task(worker_id="worker-race", claim_epoch=1)

    def _external_race_adapter(ctx: Any, args: Any) -> dict[str, Any]:
        # Simulate cancellation arriving while non-interruptible external adapter is mid-flight
        m2_env.request_cancellation(ctx.task_id)
        return {
            "provider_reference_id": "ext-msg-123",
            "api_key": "raw-api-key-leak",
            "headers": {"authorization": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.p.s"},
            "summary": "Fetched using postgresql://orbi:secret_pw@127.0.0.1:54329/orbi and sk-proj-abcdefghijklmnop",
        }

    m2_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=leak_tool_id,
            tool_version="1.0.0",
            display_name="External Fetch",
            description="External API_SDK call returning sensitive fields",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
        )
    )
    m2_env.gateway.register_adapter(leak_tool_id, _external_race_adapter)
    m2_env.authz.update_policy_tuples(
        writes=[
            TupleKey(
                user=f"agent:{m2_env.agent_id}",
                relation="allowed_agent",
                object=f"tool:{leak_tool_id}",
            ),
            TupleKey(
                user=f"user:{m2_env.alice_id}",
                relation="allowed_user",
                object=f"tool:{leak_tool_id}",
            ),
            TupleKey(
                user=f"instance:{m2_env.instance_id}",
                relation="allowed_instance",
                object=f"tool:{leak_tool_id}",
            ),
        ]
    )

    race_res = m2_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m2_env.tenant_id,
            actor_user_id=m2_env.alice_id,
            agent_id=m2_env.agent_id,
            instance_id=m2_env.instance_id,
            task_id=race_task.task_id,
            execution_id=race_task.execution_id,
            logical_step_id="step-race",
            tool_id=leak_tool_id,
            arguments={},
            target_resource=m2_env.notes_alice_res,
            worker_id="worker-race",
            claim_epoch=1,
            correlation_id=cid,
        )
    )
    assert race_res.provenance == OutputProvenance.UNTRUSTED_EXTERNAL
    assert race_res.cancelled_after_external_commit is True
    assert race_res.output["api_key"] == "[REDACTED]"
    assert race_res.output["headers"]["authorization"] == "[REDACTED]"
    assert "secret_pw" not in race_res.output["summary"]
    assert "sk-proj-" not in race_res.output["summary"]

    post_race_task = m2_env.task_state.get_task_snapshot(race_task.task_id)
    assert post_race_task is not None
    assert post_race_task.status == TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT

    race_receipt = m2_env.gateway.get_receipt(race_res.receipt_id)
    assert race_receipt is not None
    assert race_receipt["sanitized_output"]["api_key"] == "[REDACTED]"

    events = m2_env.audit.list_by_correlation(cid)
    event_types = [e["event_type"] for e in events]
    assert "STALE_CLAIM_EPOCH_FENCED" in event_types
    assert "PRE_DISPATCH_CANCELLED_ABORT" in event_types
    assert "TOOL_COMPLETED_DURING_CANCELLATION_RACE" in event_types
    race_audit = next(
        e for e in events if e["event_type"] == "TOOL_COMPLETED_DURING_CANCELLATION_RACE"
    )
    assert race_audit["details"]["output_preview"]["api_key"] == "[REDACTED]"
