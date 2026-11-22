"""End-to-end integration tests for M3: MOD-03 Task Manager, durable worker, outbox, and ADR-004."""

from __future__ import annotations

import socket
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import (
    ApprovalDecision,
    ApprovalSpec,
    ApprovalStatus,
    ClaimedTaskWork,
    DurableTaskWorker,
    InteractionAuthorizationError,
    InteractionStatus,
    InteractionType,
    InvalidTaskStateTransitionError,
    OptimisticLockError,
    OutboxEventType,
    OutboxStatus,
    PostgresTaskStateStore,
    StaleWorkerClaimError,
    TaskManager,
    TaskStatus,
    WaitingReason,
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
)
from orbi.modules.mod08_gateway import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    ReceiptStatus,
    StaleClaimEpochFencedError,
    ToolCallIntent,
    ToolExecutionGateway,
    UncertainExecutionEscalationError,
)
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey
from orbi.modules.mod15_audit import AuditService

_OBJ_SCHEMA = {"type": "object", "properties": {}, "additionalProperties": True}
_HMAC_SECRET = b"m3-test-hmac-secret-key-2026"


class _SimulatedCrash(BaseException):
    """Simulates sudden worker loss mid-dispatch after external side effect."""


@dataclass
class _M3Env:
    pools: DatabasePools
    audit: AuditService
    tool_registry: ToolRegistry
    agent_registry: AgentRegistry
    openfga_client: OpenFGAClient
    authz: AuthorizationService
    task_store: PostgresTaskStateStore
    task_manager: TaskManager
    gateway: ToolExecutionGateway
    tenant_id: UUID
    alice_id: UUID
    bob_id: UUID
    outsider_id: UUID
    agent_id: str
    instance_id: str
    sensitive_tool_id: str
    irreversible_tool_id: str
    non_idemp_sensitive_tool_id: str
    sensitive_res: str
    other_res: str


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


@pytest.fixture
def m3_env(db_pools: DatabasePools, m0_settings: OrbiSettings):
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    bob_id = uuid4()
    outsider_id = uuid4()
    agent_id = f"m3_agent_{suffix}"
    instance_id = f"oci_m3_{suffix}"
    sensitive_tool_id = f"m3_{suffix}.send_email"
    irreversible_tool_id = f"m3_{suffix}.delete_archive"
    non_idemp_sensitive_tool_id = f"m3_{suffix}.wire_transfer"
    sensitive_res = f"mailbox_{suffix}"
    other_res = f"vault_{suffix}"

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"m3-tenant-{suffix}", "M3 Test Household"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s), (%s, %s, %s), (%s, %s, %s)
            """,
            (
                alice_id,
                f"m3-alice-{suffix}",
                "Alice Owner",
                bob_id,
                f"m3-bob-{suffix}",
                "Bob Member",
                outsider_id,
                f"m3-outsider-{suffix}",
                "Outsider",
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
    openfga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        openfga_client,
        store_name=f"m3-store-{suffix}",
        audit_service=audit,
    )
    authz.bootstrap(actor="pytest:m3_bootstrap")

    task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret=_HMAC_SECRET,
        lease_ttl_seconds=15.0,
        default_approval_ttl_seconds=600,
    )
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        task_state=task_store,
        audit_service=audit,
        approval_hmac_secret=_HMAC_SECRET,
        allow_sensitive_tool_execution=True,
        _v02_approval_execution_unlock_token="ORBI_V02_HITL_TEST_HARNESS_ONLY",
    )

    for tid, tier, mode in (
        (
            sensitive_tool_id,
            SensitivityTier.SENSITIVE_WRITE,
            ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        ),
        (
            irreversible_tool_id,
            SensitivityTier.IRREVERSIBLE,
            ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        ),
        (
            non_idemp_sensitive_tool_id,
            SensitivityTier.SENSITIVE_WRITE,
            ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        ),
    ):
        tool_registry.register_tool(
            ToolDefinition(
                tool_id=tid,
                tool_version="1.0.0",
                display_name=tid,
                description=f"M3 test tool {tid}",
                adapter_type=AdapterType.API_SDK,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=tier,
                input_schema=_OBJ_SCHEMA,
                output_schema=_OBJ_SCHEMA,
                volatile_argument_fields=("request_nonce",),
                external_idempotency_mode=mode,
                required_resource_relation=ResourceRelation.WRITER,
            )
        )

    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="M3 Governed Worker Agent",
            role_description="Executes sensitive actions gated by ADR-004 approvals",
            configured_tool_ids=(
                sensitive_tool_id,
                irreversible_tool_id,
                non_idemp_sensitive_tool_id,
            ),
        )
    )

    tuples = [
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
        *(
            TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}")
            for tid in (
                sensitive_tool_id,
                irreversible_tool_id,
                non_idemp_sensitive_tool_id,
            )
        ),
        *(
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"tool:{tid}",
            )
            for tid in (
                sensitive_tool_id,
                irreversible_tool_id,
                non_idemp_sensitive_tool_id,
            )
        ),
        *(
            TupleKey(
                user=f"instance:{instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in (
                sensitive_tool_id,
                irreversible_tool_id,
                non_idemp_sensitive_tool_id,
            )
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{sensitive_res}"),
        TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{sensitive_res}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{other_res}"),
        TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{other_res}"),
    ]
    authz.update_policy_tuples(writes=tuples, actor="pytest:m3_policy")

    env = _M3Env(
        pools=db_pools,
        audit=audit,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        openfga_client=openfga_client,
        authz=authz,
        task_store=task_store,
        task_manager=task_manager,
        gateway=gateway,
        tenant_id=tenant_id,
        alice_id=alice_id,
        bob_id=bob_id,
        outsider_id=outsider_id,
        agent_id=agent_id,
        instance_id=instance_id,
        sensitive_tool_id=sensitive_tool_id,
        irreversible_tool_id=irreversible_tool_id,
        non_idemp_sensitive_tool_id=non_idemp_sensitive_tool_id,
        sensitive_res=sensitive_res,
        other_res=other_res,
    )
    try:
        yield env
    finally:
        # Leave zero stale claimable rows behind for subsequent tests while retaining history.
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
        openfga_client.close()


def test_m3_exact_schema_tables(db_pools: DatabasePools) -> None:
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
    expected_m3_tables = {
        "agent_definitions",
        "alembic_version",
        "approval_requests",
        "audit_events",
        "authz_policy_state",
        "interaction_requests",
        "personal_notes",
        "step_execution_receipts",
        "task_lifecycle_outbox",
        "task_lifecycle_processed_events",
        "tasks",
        "tenant_memberships",
        "tenants",
        "tool_definitions",
        "users",
    }
    assert expected_m3_tables.issubset(set(table_names))


def test_task_crud_state_transitions_and_optimistic_cas(m3_env: _M3Env) -> None:
    created = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Created unqueued task",
        input_payload={"goal": "verify CAS"},
        enqueue=False,
    )
    assert created.status == TaskStatus.CREATED
    assert created.task_version == 1
    assert created.claim_epoch == 0

    queued = m3_env.task_manager.transition_task_status(
        created.task_id,
        expected_version=1,
        to_status=TaskStatus.QUEUED,
    )
    assert queued.status == TaskStatus.QUEUED
    assert queued.task_version == 2

    with pytest.raises(OptimisticLockError):
        m3_env.task_manager.transition_task_status(
            created.task_id,
            expected_version=1,
            to_status=TaskStatus.CANCELLED,
        )

    claimed = m3_env.task_manager.claim_next_task(worker_id="worker-cas-1")
    assert claimed is not None
    assert claimed.task.task_id == created.task_id
    assert claimed.claim_epoch == 1
    assert claimed.task.task_version == 3

    completed = m3_env.task_manager.complete_task_turn(
        task_id=created.task_id,
        worker_id="worker-cas-1",
        claim_epoch=1,
        result_payload={"ok": True},
    )
    assert completed.status == TaskStatus.COMPLETED
    assert completed.result_payload == {"ok": True}
    assert completed.task_version == 4

    with pytest.raises(InvalidTaskStateTransitionError):
        m3_env.task_manager.transition_task_status(
            created.task_id,
            expected_version=4,
            to_status=TaskStatus.QUEUED,
        )


def test_concurrent_skip_locked_worker_claiming(m3_env: _M3Env) -> None:
    # Ensure no stray queued work exists from outside before creating 6 tasks
    created_ids = {
        m3_env.task_manager.create_task(
            tenant_id=m3_env.tenant_id,
            owner_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            title=f"Concurrent task {idx}",
        ).task_id
        for idx in range(6)
    }

    claimed_ids: list[UUID] = []

    def _worker_loop(wid: str) -> list[UUID]:
        local: list[UUID] = []
        while True:
            work = m3_env.task_manager.claim_next_task(worker_id=wid, lease_ttl_seconds=30.0)
            if work is None:
                break
            local.append(work.task.task_id)
            if work.task.task_id in created_ids:
                m3_env.task_manager.complete_task_turn(
                    task_id=work.task.task_id,
                    worker_id=wid,
                    claim_epoch=work.claim_epoch,
                    result_payload={"worker": wid},
                )
        return local

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_worker_loop, f"worker-pool-{i}") for i in range(4)]
        for fut in futures:
            claimed_ids.extend(fut.result())

    assert len([tid for tid in claimed_ids if tid in created_ids]) == 6
    assert set(tid for tid in claimed_ids if tid in created_ids) == created_ids
    for tid in created_ids:
        t = m3_env.task_manager.require_task(tid)
        assert t.status == TaskStatus.COMPLETED


def test_cancellation_and_parent_task_ttl_expiry_cascade(m3_env: _M3Env) -> None:
    # 1. Pre-execution cancel on QUEUED task
    q_task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Cancel while queued",
    )
    cancelled_q = m3_env.task_manager.request_cancellation(q_task.task_id)
    assert cancelled_q.status == TaskStatus.CANCELLED
    assert cancelled_q.cancellation_requested is True
    assert any(
        ev.event_type == OutboxEventType.TASK_CANCELLED
        for ev in m3_env.task_manager.list_outbox_events(q_task.task_id)
    )

    # 2. Cancel while WAITING_FOR_USER cascades to interaction, approval, and outbox
    wait_task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Cancel while waiting",
    )
    claim_w = m3_env.task_manager.claim_next_task(worker_id="worker-wait")
    assert claim_w is not None and claim_w.task.task_id == wait_task.task_id
    prep = m3_env.task_manager.prepare_suspension(
        task_id=wait_task.task_id,
        worker_id="worker-wait",
        claim_epoch=claim_w.claim_epoch,
        logical_interaction_key="approve-email-1",
        interaction_type=InteractionType.APPROVAL,
        prompt_payload={"prompt": "Send email?"},
        approval_spec=ApprovalSpec(
            user_id=f"user:{m3_env.alice_id}",
            tool_id=m3_env.sensitive_tool_id,
            tool_version="1.0.0",
            target_resource=f"resource:{m3_env.sensitive_res}",
            arguments={"to": "bob@example.com"},
        ),
    )
    assert prep.approval is not None
    m3_env.task_manager.commit_suspension_waiting(
        task_id=wait_task.task_id,
        interaction_id=prep.interaction.interaction_id,
        worker_id="worker-wait",
        claim_epoch=claim_w.claim_epoch,
        checkpoint_id="cp-wait-1",
    )
    cancelled_w = m3_env.task_manager.request_cancellation(wait_task.task_id)
    assert cancelled_w.status == TaskStatus.CANCELLED
    inter_after = m3_env.task_manager.get_interaction(prep.interaction.interaction_id)
    app_after = m3_env.task_manager.get_approval(prep.approval.approval_id)
    assert inter_after is not None and inter_after.status == InteractionStatus.CANCELLED
    assert app_after is not None and app_after.status == ApprovalStatus.INVALIDATED
    assert app_after.invalidation_reason == "TASK_CANCELLED"

    # 3. Parent task TTL expiry cascade via reconciler
    exp_task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="TTL expires",
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=60),
    )
    claim_e = m3_env.task_manager.claim_next_task(worker_id="worker-exp")
    assert claim_e is not None and claim_e.task.task_id == exp_task.task_id
    prep_e = m3_env.task_manager.prepare_suspension(
        task_id=exp_task.task_id,
        worker_id="worker-exp",
        claim_epoch=claim_e.claim_epoch,
        logical_interaction_key="approve-ttl-1",
        interaction_type=InteractionType.APPROVAL,
        prompt_payload={"prompt": "Archive?"},
        approval_spec=ApprovalSpec(
            user_id=f"user:{m3_env.alice_id}",
            tool_id=m3_env.irreversible_tool_id,
            tool_version="1.0.0",
            target_resource=f"resource:{m3_env.sensitive_res}",
            arguments={"folder": "2020"},
        ),
    )
    assert prep_e.approval is not None
    m3_env.task_manager.commit_suspension_waiting(
        task_id=exp_task.task_id,
        interaction_id=prep_e.interaction.interaction_id,
        worker_id="worker-exp",
        claim_epoch=claim_e.claim_epoch,
        checkpoint_id="cp-ttl-1",
    )

    # Backdate parent task expires_at past now() to simulate deadline elapsing
    with m3_env.pools.app_connection() as conn:
        conn.execute(
            "UPDATE orbi_app.tasks SET expires_at = now() - interval '5 seconds' WHERE task_id = %s",
            (exp_task.task_id,),
        )

    summary = m3_env.task_manager.reconcile_stale_state()
    assert summary.expired_tasks >= 1
    assert m3_env.task_manager.require_task(exp_task.task_id).status == TaskStatus.EXPIRED
    exp_inter = m3_env.task_manager.get_interaction(prep_e.interaction.interaction_id)
    exp_app = m3_env.task_manager.get_approval(prep_e.approval.approval_id)
    assert exp_inter is not None and exp_inter.status == InteractionStatus.EXPIRED
    assert exp_app is not None and exp_app.status == ApprovalStatus.EXPIRED
    assert exp_app.invalidation_reason == "PARENT_TASK_EXPIRED"


def test_lease_expiry_heartbeat_stale_recovery_and_gateway_fencing(m3_env: _M3Env) -> None:
    m3_env.gateway.register_adapter(
        m3_env.sensitive_tool_id,
        lambda ctx, args: {"sent": True, "provider_reference_id": f"msg-{ctx.task_id.hex[:6]}"},
    )

    task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Lease + heartbeat + fencing",
    )
    worker_a = DurableTaskWorker("worker-a", task_manager=m3_env.task_manager, lease_ttl_seconds=0.35)
    claimed_a: list[ClaimedTaskWork] = []
    worker_a.poll_once(lambda w: claimed_a.append(w))
    assert len(claimed_a) == 1
    work_a = claimed_a[0]
    assert work_a.claim_epoch == 1
    assert work_a.is_recovery is False

    # Heartbeat extends lease without incrementing claim_epoch or task_version
    renewed = worker_a.heartbeat(work_a, lease_ttl_seconds=0.45)
    assert renewed.claim_epoch == 1
    assert renewed.task_version == work_a.task.task_version
    assert renewed.lease_expires_at is not None
    assert renewed.lease_expires_at > work_a.lease_expires_at

    # Wait for worker-a lease to expire
    time.sleep(0.6)

    # Old worker cannot heartbeat once lease has expired
    with pytest.raises(StaleWorkerClaimError):
        worker_a.heartbeat(work_a, lease_ttl_seconds=10.0)

    # Replacement worker reclaims expired RUNNING task -> claim_epoch becomes 2, is_recovery=True
    work_b = m3_env.task_manager.claim_next_task(worker_id="worker-b", lease_ttl_seconds=30.0)
    assert work_b is not None
    assert work_b.task.task_id == task.task_id
    assert work_b.is_recovery is True
    assert work_b.claim_epoch == 2

    # Stale worker-a with epoch=1 is fenced at MOD-08
    read_tool_id = f"m3_{uuid4().hex[:6]}.read_info"
    m3_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=read_tool_id,
            tool_version="1.0.0",
            display_name="Read Info",
            description="Read only test tool",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            input_schema=_OBJ_SCHEMA,
            output_schema=_OBJ_SCHEMA,
            required_resource_relation=ResourceRelation.READER,
        )
    )
    m3_env.gateway.register_adapter(read_tool_id, lambda ctx, args: {"ok": True})
    m3_env.authz.update_policy_tuples(
        writes=[
            TupleKey(user=f"agent:{m3_env.agent_id}", relation="allowed_agent", object=f"tool:{read_tool_id}"),
            TupleKey(user=f"tenant:{m3_env.tenant_id}#member", relation="allowed_user", object=f"tool:{read_tool_id}"),
            TupleKey(user=f"instance:{m3_env.instance_id}", relation="allowed_instance", object=f"tool:{read_tool_id}"),
        ]
    )

    with pytest.raises(StaleClaimEpochFencedError):
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="step-fenced",
                tool_id=read_tool_id,
                arguments={},
                target_resource=m3_env.sensitive_res,
                worker_id="worker-a",
                claim_epoch=1,
            )
        )

    res = m3_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m3_env.tenant_id,
            actor_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            instance_id=m3_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="step-b",
            tool_id=read_tool_id,
            arguments={},
            target_resource=m3_env.sensitive_res,
            worker_id="worker-b",
            claim_epoch=2,
        )
    )
    assert res.status == ReceiptStatus.CONFIRMED_SUCCESS


def test_outbox_delivery_pre_ack_crash_and_deduplication(m3_env: _M3Env) -> None:
    task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Outbox delivery test",
    )
    claim = m3_env.task_manager.claim_next_task(worker_id="worker-outbox")
    assert claim is not None and claim.task.task_id == task.task_id
    m3_env.task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id="worker-outbox",
        claim_epoch=claim.claim_epoch,
        result_payload={"done": True},
    )

    ev_1 = m3_env.task_manager.claim_next_delivery_event(
        consumer_name="notifier-v1",
        worker_id="consumer-1",
        event_types=(OutboxEventType.TASK_COMPLETED,),
        lease_ttl_seconds=0.25,
    )
    assert ev_1 is not None
    assert ev_1.task_id == task.task_id
    assert ev_1.status == OutboxStatus.PROCESSING

    # Simulate consumer-1 crash BEFORE ack_delivery_event -> lease expires
    time.sleep(0.4)

    ev_2 = m3_env.task_manager.claim_next_delivery_event(
        consumer_name="notifier-v1",
        worker_id="consumer-2",
        event_types=(OutboxEventType.TASK_COMPLETED,),
        lease_ttl_seconds=10.0,
    )
    assert ev_2 is not None
    assert ev_2.event_id == ev_1.event_id
    assert ev_2.attempts == 2

    first_ack = m3_env.task_manager.ack_delivery_event(
        consumer_name="notifier-v1",
        event_id=ev_2.event_id,
        worker_id="consumer-2",
    )
    second_ack = m3_env.task_manager.ack_delivery_event(
        consumer_name="notifier-v1",
        event_id=ev_2.event_id,
        worker_id="consumer-2",
    )
    assert first_ack is True
    assert second_ack is False
    assert m3_env.task_manager.has_processed_event(
        consumer_name="notifier-v1",
        event_id=ev_2.event_id,
    )
    assert (
        m3_env.task_manager.claim_next_delivery_event(
            consumer_name="notifier-v1",
            worker_id="consumer-3",
            event_types=(OutboxEventType.TASK_COMPLETED,),
        )
        is None
    )


def test_adr004_approval_lifecycle_and_tamper_drift_replay_defenses(m3_env: _M3Env) -> None:
    executed_calls: list[dict[str, Any]] = []

    def _send_email_adapter(ctx: Any, args: Any) -> dict[str, Any]:
        executed_calls.append({"step": ctx.logical_step_id, "args": dict(args)})
        return {"message_id": f"email-{ctx.task_id.hex[:6]}", "provider_reference_id": f"em-{ctx.logical_step_id}"}

    m3_env.gateway.register_adapter(m3_env.sensitive_tool_id, _send_email_adapter)

    # Helper to prepare + wait a task for approval
    def _suspend_for_approval(logical_key: str, args: dict[str, Any], ttl_seconds: int = 300):
        t = m3_env.task_manager.create_task(
            tenant_id=m3_env.tenant_id,
            owner_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            title=logical_key,
        )
        c = m3_env.task_manager.claim_next_task(worker_id="w-prep")
        assert c is not None
        prep = m3_env.task_manager.prepare_suspension(
            task_id=t.task_id,
            worker_id="w-prep",
            claim_epoch=c.claim_epoch,
            logical_interaction_key=logical_key,
            interaction_type=InteractionType.APPROVAL,
            prompt_payload={"action": m3_env.sensitive_tool_id, "args": args},
            approval_spec=ApprovalSpec(
                user_id=f"user:{m3_env.alice_id}",
                tool_id=m3_env.sensitive_tool_id,
                tool_version="1.0.0",
                target_resource=f"resource:{m3_env.sensitive_res}",
                arguments=args,
                ttl_seconds=ttl_seconds,
            ),
        )
        # Idempotent retry of prepare_suspension returns exact same interaction & approval
        prep_dup = m3_env.task_manager.prepare_suspension(
            task_id=t.task_id,
            worker_id="w-prep",
            claim_epoch=c.claim_epoch,
            logical_interaction_key=logical_key,
            interaction_type=InteractionType.APPROVAL,
            prompt_payload={"action": m3_env.sensitive_tool_id, "args": args},
            approval_spec=ApprovalSpec(
                user_id=f"user:{m3_env.alice_id}",
                tool_id=m3_env.sensitive_tool_id,
                tool_version="1.0.0",
                target_resource=f"resource:{m3_env.sensitive_res}",
                arguments=args,
                ttl_seconds=ttl_seconds,
            ),
        )
        assert prep_dup.deduplicated is True
        assert prep_dup.interaction.interaction_id == prep.interaction.interaction_id
        assert prep_dup.approval is not None and prep.approval is not None
        assert prep_dup.approval.approval_id == prep.approval.approval_id

        m3_env.task_manager.commit_suspension_waiting(
            task_id=t.task_id,
            interaction_id=prep.interaction.interaction_id,
            worker_id="w-prep",
            claim_epoch=c.claim_epoch,
            checkpoint_id=f"cp-{logical_key}",
        )
        return t, prep.interaction, prep.approval

    # Case A: Unauthorized responder & OpenFGA down MUST fail closed without invalidating approval (ADR-004 Step 0)
    args_a = {"to": "alice@example.com", "subject": "Hi", "request_nonce": "n1"}
    task_a, inter_a, app_a = _suspend_for_approval("case-a", args_a)

    with pytest.raises(InteractionAuthorizationError):
        m3_env.task_manager.submit_interaction_response(
            interaction_id=inter_a.interaction_id,
            responder_user_id=m3_env.bob_id,  # MEMBER, not OWNER/approver of alice's request
            decision=ApprovalDecision.APPROVE,
        )
    assert m3_env.task_manager.get_approval(app_a.approval_id).status == ApprovalStatus.PENDING
    assert m3_env.task_manager.get_interaction(inter_a.interaction_id).status == InteractionStatus.PENDING

    # Simulate OpenFGA unavailable on submit -> fail closed, STILL PENDING
    down_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.3)
    try:
        down_authz = AuthorizationService(
            m3_env.pools,
            down_client,
            store_name=m3_env.authz.store_name,
            audit_service=m3_env.audit,
        )
        down_tm = TaskManager(
            m3_env.pools,
            authz_service=down_authz,
            audit_service=m3_env.audit,
            approval_hmac_secret=_HMAC_SECRET,
        )
        with pytest.raises(InteractionAuthorizationError):
            down_tm.submit_interaction_response(
                interaction_id=inter_a.interaction_id,
                responder_user_id=m3_env.alice_id,
                decision=ApprovalDecision.APPROVE,
            )
    finally:
        down_client.close()
    assert m3_env.task_manager.get_approval(app_a.approval_id).status == ApprovalStatus.PENDING

    # Now authorized Alice approves cleanly -> resumes -> MOD-08 executes -> CONSUMED -> replay blocked
    sub_a = m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_a.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    assert sub_a.approval is not None and sub_a.approval.status == ApprovalStatus.APPROVED
    # Idempotent replay of submit returns identical result
    sub_a_replay = m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_a.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    assert sub_a_replay.idempotent_replay is True

    resumed_a = m3_env.task_manager.claim_next_task(worker_id="w-exec-a")
    assert resumed_a is not None
    assert resumed_a.task.task_id == task_a.task_id
    assert resumed_a.is_resume is True
    assert resumed_a.approved_approval_id == app_a.approval_id

    # Missing approval_id still blocked at Gate 4
    with pytest.raises(ApprovalRequiredError):
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_a.task_id,
                execution_id=task_a.execution_id,
                logical_step_id="step-no-app",
                tool_id=m3_env.sensitive_tool_id,
                arguments=args_a,
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-a",
                claim_epoch=resumed_a.claim_epoch,
                approval_id=None,
            )
        )

    # Valid execution with approval_id (using different volatile request_nonce "n2" succeeds cleanly!)
    exec_args_a = {**args_a, "request_nonce": "n2"}
    res_a = m3_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m3_env.tenant_id,
            actor_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            instance_id=m3_env.instance_id,
            task_id=task_a.task_id,
            execution_id=task_a.execution_id,
            logical_step_id="step-send-1",
            tool_id=m3_env.sensitive_tool_id,
            arguments=exec_args_a,
            target_resource=m3_env.sensitive_res,
            worker_id="w-exec-a",
            claim_epoch=resumed_a.claim_epoch,
            resume_token_id=resumed_a.resume_token_id,
            approval_id=app_a.approval_id,
        )
    )
    assert res_a.status == ReceiptStatus.CONFIRMED_SUCCESS
    assert m3_env.task_manager.get_approval(app_a.approval_id).status == ApprovalStatus.CONSUMED

    # Single-use defense: replaying the same approval_id on a NEW logical_step_id MUST fail closed
    with pytest.raises(ApprovalInvalidatedError) as exc_info:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_a.task_id,
                execution_id=task_a.execution_id,
                logical_step_id="step-send-replay-attack",
                tool_id=m3_env.sensitive_tool_id,
                arguments=exec_args_a,
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-a",
                claim_epoch=resumed_a.claim_epoch,
                approval_id=app_a.approval_id,
            )
        )
    assert exc_info.value.reason == "ALREADY_CONSUMED"
    m3_env.task_manager.complete_task_turn(
        task_id=task_a.task_id,
        worker_id="w-exec-a",
        claim_epoch=resumed_a.claim_epoch,
    )

    # Case B: Explicit REJECT sets REJECTED (distinct from INVALIDATED)
    task_b, inter_b, app_b = _suspend_for_approval("case-b", {"to": "reject@example.com"})
    sub_b = m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_b.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.REJECT,
    )
    assert sub_b.approval is not None and sub_b.approval.status == ApprovalStatus.REJECTED
    resumed_b = m3_env.task_manager.claim_next_task(worker_id="w-exec-b")
    assert resumed_b is not None and resumed_b.approved_approval_id is None
    with pytest.raises(ApprovalInvalidatedError):
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_b.task_id,
                execution_id=task_b.execution_id,
                logical_step_id="step-rejected",
                tool_id=m3_env.sensitive_tool_id,
                arguments={"to": "reject@example.com"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-b",
                claim_epoch=resumed_b.claim_epoch,
                approval_id=app_b.approval_id,
            )
        )
    m3_env.task_manager.complete_task_turn(
        task_id=task_b.task_id,
        worker_id="w-exec-b",
        claim_epoch=resumed_b.claim_epoch,
    )

    # Case C: Tampered DB signature_hmac -> INVALIDATED
    task_c, inter_c, app_c = _suspend_for_approval("case-c", {"to": "c@example.com"})
    m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_c.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    resumed_c = m3_env.task_manager.claim_next_task(worker_id="w-exec-c")
    assert resumed_c is not None
    with m3_env.pools.app_connection() as conn:
        conn.execute(
            "UPDATE orbi_app.approval_requests SET signature_hmac = 'deadbeef' WHERE approval_id = %s",
            (app_c.approval_id,),
        )
    with pytest.raises(ApprovalInvalidatedError) as exc_c:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_c.task_id,
                execution_id=task_c.execution_id,
                logical_step_id="step-tamper",
                tool_id=m3_env.sensitive_tool_id,
                arguments={"to": "c@example.com"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-c",
                claim_epoch=resumed_c.claim_epoch,
                approval_id=app_c.approval_id,
            )
        )
    assert exc_c.value.reason == "TAMPERED_BINDING_OR_HMAC"
    assert m3_env.task_manager.get_approval(app_c.approval_id).status == ApprovalStatus.INVALIDATED
    m3_env.task_manager.complete_task_turn(
        task_id=task_c.task_id,
        worker_id="w-exec-c",
        claim_epoch=resumed_c.claim_epoch,
    )

    # Case D: Argument drift -> INVALIDATED
    task_d, inter_d, app_d = _suspend_for_approval("case-d", {"to": "orig@example.com"})
    m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_d.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    resumed_d = m3_env.task_manager.claim_next_task(worker_id="w-exec-d")
    assert resumed_d is not None
    with pytest.raises(ApprovalInvalidatedError) as exc_d:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_d.task_id,
                execution_id=task_d.execution_id,
                logical_step_id="step-arg-drift",
                tool_id=m3_env.sensitive_tool_id,
                arguments={"to": "attacker@example.com"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-d",
                claim_epoch=resumed_d.claim_epoch,
                approval_id=app_d.approval_id,
            )
        )
    assert exc_d.value.reason == "ACTION_BINDING_MISMATCH"
    assert m3_env.task_manager.get_approval(app_d.approval_id).status == ApprovalStatus.INVALIDATED
    m3_env.task_manager.complete_task_turn(
        task_id=task_d.task_id,
        worker_id="w-exec-d",
        claim_epoch=resumed_d.claim_epoch,
    )

    # Case E: Policy version drift -> INVALIDATED
    task_e, inter_e, app_e = _suspend_for_approval("case-e", {"to": "e@example.com"})
    m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_e.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    resumed_e = m3_env.task_manager.claim_next_task(worker_id="w-exec-e")
    assert resumed_e is not None
    m3_env.authz.update_policy_tuples(
        writes=[
            TupleKey(
                user=f"user:{m3_env.bob_id}",
                relation="reader",
                object=f"resource:{m3_env.other_res}",
            )
        ],
        actor="pytest:policy_drift",
    )
    with pytest.raises(ApprovalInvalidatedError) as exc_e:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_e.task_id,
                execution_id=task_e.execution_id,
                logical_step_id="step-policy-drift",
                tool_id=m3_env.sensitive_tool_id,
                arguments={"to": "e@example.com"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-e",
                claim_epoch=resumed_e.claim_epoch,
                approval_id=app_e.approval_id,
            )
        )
    assert exc_e.value.reason == "POLICY_VERSION_DRIFT"
    assert m3_env.task_manager.get_approval(app_e.approval_id).status == ApprovalStatus.INVALIDATED
    m3_env.task_manager.complete_task_turn(
        task_id=task_e.task_id,
        worker_id="w-exec-e",
        claim_epoch=resumed_e.claim_epoch,
    )

    # Case F: Expired approval -> EXPIRED
    task_f, inter_f, app_f = _suspend_for_approval("case-f", {"to": "f@example.com"})
    m3_env.task_manager.submit_interaction_response(
        interaction_id=inter_f.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )
    resumed_f = m3_env.task_manager.claim_next_task(worker_id="w-exec-f")
    assert resumed_f is not None
    with m3_env.pools.app_connection() as conn:
        conn.execute(
            "UPDATE orbi_app.approval_requests SET expires_at = now() - interval '10 seconds' WHERE approval_id = %s",
            (app_f.approval_id,),
        )
    with pytest.raises(ApprovalInvalidatedError) as exc_f:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task_f.task_id,
                execution_id=task_f.execution_id,
                logical_step_id="step-expired-app",
                tool_id=m3_env.sensitive_tool_id,
                arguments={"to": "f@example.com"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-exec-f",
                claim_epoch=resumed_f.claim_epoch,
                approval_id=app_f.approval_id,
            )
        )
    assert exc_f.value.reason == "EXPIRED"
    assert m3_env.task_manager.get_approval(app_f.approval_id).status == ApprovalStatus.EXPIRED
    m3_env.task_manager.complete_task_turn(
        task_id=task_f.task_id,
        worker_id="w-exec-f",
        claim_epoch=resumed_f.claim_epoch,
    )
    assert len(executed_calls) == 1


def test_multi_interrupt_resume_and_unknown_outcome_idempotency(m3_env: _M3Env) -> None:
    idemp_calls: list[str] = []
    non_idemp_calls: list[str] = []

    def _email_ok(ctx: Any, args: Any) -> dict[str, Any]:
        idemp_calls.append(ctx.action_idempotency_key)
        return {"ok": True, "provider_reference_id": "email-multi-1"}

    def _wire_crash(ctx: Any, args: Any) -> dict[str, Any]:
        non_idemp_calls.append(ctx.action_idempotency_key)
        raise _SimulatedCrash("Crash after sending non-idempotent wire transfer")

    m3_env.gateway.register_adapter(m3_env.sensitive_tool_id, _email_ok)
    m3_env.gateway.register_adapter(m3_env.non_idemp_sensitive_tool_id, _wire_crash)

    initial_pv = m3_env.authz.get_policy_state().policy_version
    task = m3_env.task_manager.create_task(
        tenant_id=m3_env.tenant_id,
        owner_user_id=m3_env.alice_id,
        agent_id=m3_env.agent_id,
        title="Multi-interrupt workflow",
    )

    # Interrupt 1: APPROVAL for step 1 (sensitive_tool_id)
    w1 = m3_env.task_manager.claim_next_task(worker_id="w-multi-1", lease_ttl_seconds=30.0)
    assert w1 is not None and w1.claim_epoch == 1
    step1_args = {"to": "vip@example.com", "subject": "Update", "request_nonce": "nonce-1"}
    prep1 = m3_env.task_manager.prepare_suspension(
        task_id=task.task_id,
        worker_id="w-multi-1",
        claim_epoch=w1.claim_epoch,
        logical_interaction_key="interrupt-1",
        interaction_type=InteractionType.APPROVAL,
        prompt_payload={"step": "send_email"},
        approval_spec=ApprovalSpec(
            user_id=f"user:{m3_env.alice_id}",
            tool_id=m3_env.sensitive_tool_id,
            tool_version="1.0.0",
            target_resource=f"resource:{m3_env.sensitive_res}",
            arguments=step1_args,
        ),
    )
    assert prep1.approval is not None
    # Registering entity tuples must NOT bump global policy_version
    assert m3_env.authz.get_policy_state().policy_version == initial_pv
    m3_env.task_manager.commit_suspension_waiting(
        task_id=task.task_id,
        interaction_id=prep1.interaction.interaction_id,
        worker_id="w-multi-1",
        claim_epoch=w1.claim_epoch,
        checkpoint_id="cp-multi-1",
    )

    m3_env.task_manager.submit_interaction_response(
        interaction_id=prep1.interaction.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )

    # Resume #1 -> execute step 1 -> immediately prepare Interrupt 2 (without completing)
    w2 = m3_env.task_manager.claim_next_task(worker_id="w-multi-2", lease_ttl_seconds=30.0)
    assert w2 is not None and w2.is_resume is True and w2.claim_epoch == 2
    res1 = m3_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m3_env.tenant_id,
            actor_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            instance_id=m3_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="multi-step-1",
            tool_id=m3_env.sensitive_tool_id,
            arguments=step1_args,
            target_resource=m3_env.sensitive_res,
            worker_id="w-multi-2",
            claim_epoch=w2.claim_epoch,
            resume_token_id=w2.resume_token_id,
            approval_id=w2.approved_approval_id,
        )
    )
    assert res1.status == ReceiptStatus.CONFIRMED_SUCCESS

    # Replay step 1 on replacement claim with altered volatile request_nonce -> zero duplicate execution
    # First create Interrupt 2 (non-idempotent sensitive tool approval) & check Interrupt 1 outbox closed & policy_version preserved!
    step2_args = {"amount_cents": 5000, "recipient": "acct-99", "request_nonce": "wire-1"}
    prep2 = m3_env.task_manager.prepare_suspension(
        task_id=task.task_id,
        worker_id="w-multi-2",
        claim_epoch=w2.claim_epoch,
        logical_interaction_key="interrupt-2",
        interaction_type=InteractionType.APPROVAL,
        prompt_payload={"step": "wire_transfer"},
        approval_spec=ApprovalSpec(
            user_id=f"user:{m3_env.alice_id}",
            tool_id=m3_env.non_idemp_sensitive_tool_id,
            tool_version="1.0.0",
            target_resource=f"resource:{m3_env.sensitive_res}",
            arguments=step2_args,
        ),
    )
    assert prep2.approval is not None
    assert m3_env.authz.get_policy_state().policy_version == initial_pv
    outbox_before_wait2 = m3_env.task_manager.list_outbox_events(task.task_id)
    resume1_evs = [
        e for e in outbox_before_wait2
        if e.event_type == OutboxEventType.RESUME_TASK
        and e.interaction_id == prep1.interaction.interaction_id
    ]
    assert len(resume1_evs) == 1 and resume1_evs[0].status == OutboxStatus.PROCESSED

    m3_env.task_manager.commit_suspension_waiting(
        task_id=task.task_id,
        interaction_id=prep2.interaction.interaction_id,
        worker_id="w-multi-2",
        claim_epoch=w2.claim_epoch,
        checkpoint_id="cp-multi-2",
    )
    m3_env.task_manager.submit_interaction_response(
        interaction_id=prep2.interaction.interaction_id,
        responder_user_id=m3_env.alice_id,
        decision=ApprovalDecision.APPROVE,
    )

    # Resume #2 -> execute step 1 replay (must preserve exact key & not re-run adapter) AND step 2 crashes after dispatch!
    w3 = m3_env.task_manager.claim_next_task(worker_id="w-multi-3", lease_ttl_seconds=0.35)
    assert w3 is not None and w3.is_resume is True and w3.claim_epoch == 3

    replay1 = m3_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=m3_env.tenant_id,
            actor_user_id=m3_env.alice_id,
            agent_id=m3_env.agent_id,
            instance_id=m3_env.instance_id,
            task_id=task.task_id,
            execution_id=task.execution_id,
            logical_step_id="multi-step-1",
            tool_id=m3_env.sensitive_tool_id,
            arguments={**step1_args, "request_nonce": "nonce-retry"},
            target_resource=m3_env.sensitive_res,
            worker_id="w-multi-3",
            claim_epoch=w3.claim_epoch,
            approval_id=prep1.approval.approval_id,
        )
    )
    assert replay1.replayed_from_receipt is True
    assert replay1.action_idempotency_key == res1.action_idempotency_key
    assert len(idemp_calls) == 1

    with pytest.raises(_SimulatedCrash):
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="multi-step-2",
                tool_id=m3_env.non_idemp_sensitive_tool_id,
                arguments=step2_args,
                target_resource=m3_env.sensitive_res,
                worker_id="w-multi-3",
                claim_epoch=w3.claim_epoch,
                resume_token_id=w3.resume_token_id,
                approval_id=w3.approved_approval_id,
            )
        )

    # Lease expires while task was RUNNING during resumed turn -> worker-4 recovers with epoch=4!
    time.sleep(0.55)
    w4 = m3_env.task_manager.claim_next_task(worker_id="w-multi-4", lease_ttl_seconds=30.0)
    assert w4 is not None
    assert w4.task.task_id == task.task_id
    assert w4.is_recovery is True
    assert w4.is_resume is True
    assert w4.claim_epoch == 4
    assert w4.approved_approval_id == prep2.approval.approval_id

    # Retrying DISPATCHING -> UNKNOWN_OUTCOME non-idempotent step 2 MUST escalate without repeating external call!
    with pytest.raises(UncertainExecutionEscalationError) as exc_uncertain:
        m3_env.gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=m3_env.tenant_id,
                actor_user_id=m3_env.alice_id,
                agent_id=m3_env.agent_id,
                instance_id=m3_env.instance_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                logical_step_id="multi-step-2",
                tool_id=m3_env.non_idemp_sensitive_tool_id,
                arguments={**step2_args, "request_nonce": "wire-retry"},
                target_resource=m3_env.sensitive_res,
                worker_id="w-multi-4",
                claim_epoch=w4.claim_epoch,
                resume_token_id=w4.resume_token_id,
                approval_id=w4.approved_approval_id,
            )
        )
    assert exc_uncertain.value.action_idempotency_key == non_idemp_calls[0]
    assert len(non_idemp_calls) == 1
