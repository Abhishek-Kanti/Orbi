"""M6.2 tests: Memory Resolution Engine, MOD-07/MOD-08 memory tools, clarification workflow, and durable deletion."""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import ChannelBindingRepository, bootstrap_initial_owner
from orbi.modules.mod03_tasks import (
    InteractionAuthorizationError,
    InteractionStatus,
    OutboxEventType,
    PostgresTaskStateStore,
    TaskManager,
    TaskStatus,
)
from orbi.modules.mod06_agent_registry import AgentRegistry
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
    ApprovalRequiredError,
    AuthorizationDeniedError,
    ToolCallIntent,
    ToolExecutionGateway,
)
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    ClarificationCandidateStatus,
    ClarificationDecisionAction,
    ClarificationOperation,
    DeletionState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryClarificationBindingError,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    ResolutionOrigin,
    ResolutionOutcome,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod18_delivery import DeliveryService, DeliveryStatus
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    default_memory_resource_for_user,
    register_memory_tools,
)


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


class _FakeChannelSender:
    """In-memory MOD-18 outbound channel adapter capturing delivered prompts."""

    channel_name = "telegram"

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        del reply_to_message_id
        self.sent.append((chat_id, text))
        return f"tg-msg-{len(self.sent)}"


def _seed_tenant_and_users(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    users: list[tuple[UUID, str, str]],
) -> UUID:
    tenant_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
        )
        for uid, handle, role in users:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{handle}-{uid.hex[:8]}", handle),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, role),
            )
    return tenant_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))
    with db_pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.delivery_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.step_execution_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.task_lifecycle_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.approval_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.interaction_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.tasks WHERE tenant_id = %s", (tenant_id,))


def _build_stack(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    *,
    store_name: str,
    extra_secrets: tuple[str, ...] = (),
) -> dict[str, object]:
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=store_name,
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_2")

    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m6-2-test-hmac-secret",
    )
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        audit_service=audit,
        task_state=PostgresTaskStateStore(db_pools),
        allow_sensitive_tool_execution=False,
    )
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    register_memory_tools(
        tool_registry,
        gateway,
        engine,
        task_manager=task_manager,
        actor="test:m6_2_memory_tools",
    )
    delivery = DeliveryService(
        db_pools,
        task_manager=task_manager,
        audit_service=audit,
        extra_secrets=extra_secrets,
    )
    sender = _FakeChannelSender()
    delivery.register_sender(sender)

    return {
        "audit": audit,
        "fga_client": fga_client,
        "authz": authz,
        "task_manager": task_manager,
        "tool_registry": tool_registry,
        "gateway": gateway,
        "store": store,
        "engine": engine,
        "delivery": delivery,
        "sender": sender,
    }


def _grant_memory_tool_access(
    authz: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    is_admin: bool = True,
) -> str:
    mem_res = default_memory_resource_for_user(user_id)
    tool_ids = (MEMORY_REMEMBER_ID, MEMORY_SEARCH_ID, MEMORY_FORGET_ID)
    writes = [
        TupleKey(
            user=f"user:{user_id}",
            relation="admin" if is_admin else "member",
            object=f"tenant:{tenant_id}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"instance:{instance_id}",
        ),
        TupleKey(
            user=f"user:{user_id}",
            relation="allowed_user",
            object=f"agent:{agent_id}",
        ),
        *(
            TupleKey(
                user=f"agent:{agent_id}",
                relation="allowed_agent",
                object=f"tool:{tid}",
            )
            for tid in tool_ids
        ),
        *(
            TupleKey(
                user=f"user:{user_id}",
                relation="allowed_user",
                object=f"tool:{tid}",
            )
            for tid in tool_ids
        ),
        *(
            TupleKey(
                user=f"instance:{instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in tool_ids
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{mem_res}"),
        TupleKey(user=f"user:{user_id}", relation="owner", object=f"resource:{mem_res}"),
    ]
    authz.register_entity_tuples(writes=writes, actor="test:m6_2_grant")
    return mem_res


def _create_and_claim_task(
    task_manager: TaskManager,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    worker_id: str = "worker-m6-2",
    chat_id: str = "tg-chat-42",
):
    task = task_manager.create_task(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        agent_id=agent_id,
        title="M6.2 Memory Task",
        input_payload={"reply_channel": "telegram", "reply_chat_id": chat_id},
        enqueue=True,
    )
    claimed = task_manager.claim_next_task(worker_id=worker_id)
    assert claimed is not None
    assert claimed.task.task_id == task.task_id
    return claimed


def test_m6_2_all_six_resolution_outcomes_bitemporal_and_scope_isolation(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify CREATE, REINFORCE, REFINE, SUPERSEDE_SUCCESSION, SUPERSEDE_CORRECTION, NEEDS_CLARIFICATION, trust dominance & same-scope partition."""
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62res",
        users=[(uid_a, "alice", "OWNER"), (uid_b, "bob", "MEMBER")],
    )
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m62-res-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]

    try:
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_b}", relation="member", object=f"tenant:{tenant_id}"),
            ],
            actor="test:m6_2",
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )
        t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
        t1 = datetime(2025, 6, 1, tzinfo=timezone.utc)
        t_mid = datetime(2025, 3, 15, tzinfo=timezone.utc)

        # 1. CREATE
        r_create = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru",
                subject_entity_ids=("entity:alice:residence",),
                valid_from=t0,
                trust_tier=TrustTier.USER_EXPLICIT,
            ),
            idempotency_key="res-create-1",
        )
        assert r_create.outcome == ResolutionOutcome.CREATE
        assert r_create.memory_unit is not None
        assert r_create.memory_unit.sync_state == SyncState.SYNCED
        u1 = r_create.memory_unit

        # Idempotent replay returns same memory unit without duplicate creation
        r_create_replay = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru",
                subject_entity_ids=("entity:alice:residence",),
                valid_from=t0,
            ),
            idempotency_key="res-create-1",
        )
        assert r_create_replay.idempotent_replay is True
        assert r_create_replay.memory_unit is not None
        assert r_create_replay.memory_unit.memory_unit_id == u1.memory_unit_id

        # 2. REINFORCE (MEM-RES-01): exact corroboration increments confirmation_count in place
        r_reinforce = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru",
                subject_entity_ids=("entity:alice:residence",),
                source_provenance="chat:turn_2",
            ),
            idempotency_key="res-reinforce-1",
        )
        assert r_reinforce.outcome == ResolutionOutcome.REINFORCE
        assert r_reinforce.memory_unit is not None
        assert r_reinforce.memory_unit.memory_unit_id == u1.memory_unit_id
        assert r_reinforce.memory_unit.confirmation_count == 2
        assert "chat:turn_2" in r_reinforce.memory_unit.corroborating_provenance

        # Idempotent retry of REINFORCE does NOT double-increment confirmation_count
        r_reinforce_dup = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru",
                subject_entity_ids=("entity:alice:residence",),
                source_provenance="chat:turn_2",
            ),
            idempotency_key="res-reinforce-1",
        )
        assert r_reinforce_dup.idempotent_replay is True
        assert r_reinforce_dup.memory_unit is not None
        assert r_reinforce_dup.memory_unit.confirmation_count == 2

        # 3. REFINE (MEM-RES-02): non-contradictory detail enrichment retires u1, preserves valid_from
        r_refine = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru Indiranagar",
                subject_entity_ids=("entity:alice:residence",),
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=u1.memory_unit_id,
            ),
        )
        assert r_refine.outcome == ResolutionOutcome.REFINE
        assert r_refine.memory_unit is not None
        assert r_refine.superseded_memory_unit_id == u1.memory_unit_id
        u2 = r_refine.memory_unit
        assert u2.resolution_origin == ResolutionOrigin.REFINE
        assert u2.valid_from == u1.valid_from
        u1_after = store.get_memory_unit(u1.memory_unit_id)
        assert u1_after is not None
        assert u1_after.recorded_to is not None
        assert u1_after.superseded_by == u2.memory_unit_id

        # 4. SUPERSEDE_SUCCESSION (MEM-RES-03): closes u2.valid_to = t1; historical era queryable!
        r_succ = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice moved to Mumbai",
                subject_entity_ids=("entity:alice:residence",),
                valid_from=t1,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=u2.memory_unit_id,
            ),
        )
        assert r_succ.outcome == ResolutionOutcome.SUPERSEDE_SUCCESSION
        assert r_succ.memory_unit is not None
        u3 = r_succ.memory_unit
        assert u3.resolution_origin == ResolutionOrigin.SUPERSEDE_SUCCESSION
        u2_after = store.get_memory_unit(u2.memory_unit_id)
        assert u2_after is not None
        assert u2_after.valid_to == t1
        assert u2_after.recorded_to is not None
        assert u2_after.superseded_by == u3.memory_unit_id

        # CURRENT search shows Mumbai only; HISTORICAL as_of=t_mid shows Bengaluru Indiranagar!
        cur_res = store.search_authorized_memories(
            auth_ctx=ctx_a,
            subject_entity_ids=("entity:alice:residence",),
            temporal_mode=TemporalQueryMode.CURRENT,
        )
        assert [u.memory_unit_id for u in cur_res.items] == [u3.memory_unit_id]

        hist_res = store.search_authorized_memories(
            auth_ctx=ctx_a,
            subject_entity_ids=("entity:alice:residence",),
            temporal_mode=TemporalQueryMode.HISTORICAL,
            as_of=t_mid,
        )
        assert u2.memory_unit_id in {u.memory_unit_id for u in hist_res.items}

        # 5. SUPERSEDE_CORRECTION (MEM-RES-06): erroneous belief excluded from CURRENT and HISTORICAL
        r_wrong = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice birthday is April 1",
                subject_entity_ids=("entity:alice:birthday",),
                valid_from=t0,
            ),
        )
        assert r_wrong.memory_unit is not None
        u_wrong = r_wrong.memory_unit

        r_corr = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice birthday is April 12",
                subject_entity_ids=("entity:alice:birthday",),
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_memory_unit_id=u_wrong.memory_unit_id,
            ),
        )
        assert r_corr.outcome == ResolutionOutcome.SUPERSEDE_CORRECTION
        assert r_corr.memory_unit is not None
        u_corr = r_corr.memory_unit
        assert u_corr.resolution_origin == ResolutionOrigin.SUPERSEDE_CORRECTION

        bday_hist = store.search_authorized_memories(
            auth_ctx=ctx_a,
            subject_entity_ids=("entity:alice:birthday",),
            temporal_mode=TemporalQueryMode.HISTORICAL,
        )
        assert [u.memory_unit_id for u in bday_hist.items] == [u_corr.memory_unit_id]

        # 6. NEEDS_CLARIFICATION + Trust-tier dominance (MEM-RES-05 & MEM-RES-07):
        #    UNTRUSTED_EXTERNAL trying to supersede USER_EXPLICIT MUST quarantine with zero retrieval visibility.
        r_untrusted = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Alice moved to London (scraped from third-party email)",
                subject_entity_ids=("entity:alice:residence",),
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=u3.memory_unit_id,
                graph_entities=(
                    GraphEntityAssertionInput(
                        entity_id="city:london_quarantined",
                        entity_type="city",
                        canonical_key="london_quarantined",
                        label="London",
                    ),
                ),
            ),
        )
        assert r_untrusted.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert r_untrusted.memory_unit is None
        assert r_untrusted.candidate is not None
        assert r_untrusted.candidate.status == ClarificationCandidateStatus.PENDING_CLARIFICATION
        assert "TRUST_TIER_DOMINANCE" in r_untrusted.reason

        # Quarantined candidate MUST have zero visibility in search and graph traversal!
        london_search = store.search_authorized_memories(auth_ctx=ctx_a, query="London")
        assert london_search.items == ()
        london_graph = store.traverse_authorized_graph(
            auth_ctx=ctx_a,
            seed_entity_ids=("city:london_quarantined",),
            max_hops=1,
        )
        assert london_graph.entities == ()

        # 7. Same-scope partition (MEM-RES-04): shared_tenant fact on same subject does NOT merge/supersede private_user!
        r_shared = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Household address is in Mumbai",
                subject_entity_ids=("entity:alice:residence",),
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=True,
            ),
        )
        assert r_shared.outcome == ResolutionOutcome.CREATE
        assert r_shared.memory_unit is not None
        assert r_shared.memory_unit.visibility_scope == VisibilityScope.SHARED_TENANT
        # Original private unit u3 remains completely active and unsuperseded!
        u3_check = store.get_memory_unit(u3.memory_unit_id)
        assert u3_check is not None
        assert u3_check.recorded_to is None
        assert u3_check.superseded_by is None
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_2_memory_tools_through_mod07_mod08_and_v01_sensitive_gate_preserved(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify memory.remember/search/forget execute exclusively via MOD-08, enforce authz, and preserve v0.1 sensitive tool blocking."""
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62tools",
        users=[(uid_a, "owner", "OWNER"), (uid_b, "member", "MEMBER")],
    )
    agent_id = f"agent-m62-{uuid4().hex[:6]}"
    instance_id = f"inst-m62-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m62-tools-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    tool_registry: ToolRegistry = stack["tool_registry"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]

    try:
        res_a = _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=True,
        )
        res_b = _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_b,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=False,
        )

        # Verify MOD-07 registration metadata
        remember_def = tool_registry.get_tool_definition(MEMORY_REMEMBER_ID)
        search_def = tool_registry.get_tool_definition(MEMORY_SEARCH_ID)
        forget_def = tool_registry.get_tool_definition(MEMORY_FORGET_ID)
        assert remember_def is not None and remember_def.sensitivity_tier == SensitivityTier.LOW_RISK_WRITE
        assert search_def is not None and search_def.sensitivity_tier == SensitivityTier.READ_ONLY
        assert forget_def is not None and forget_def.sensitivity_tier == SensitivityTier.LOW_RISK_WRITE

        # Verify default live Telegram owner bootstrap does NOT yet enable memory.* tools in M6.2
        boot_agent_reg = AgentRegistry(db_pools, audit_service=stack["audit"])  # type: ignore[arg-type]
        boot_bindings = ChannelBindingRepository(db_pools)
        boot_res = bootstrap_initial_owner(
            pools=db_pools,
            settings=m0_settings,
            authz_service=authz,
            tool_registry=tool_registry,
            gateway=gateway,
            agent_registry=boot_agent_reg,
            binding_repo=boot_bindings,
            audit_service=stack["audit"],  # type: ignore[arg-type]
        )
        default_agent = boot_agent_reg.get_agent_definition(boot_res.agent_id)
        assert default_agent is not None
        assert MEMORY_REMEMBER_ID not in default_agent.configured_tool_ids
        assert MEMORY_SEARCH_ID not in default_agent.configured_tool_ids
        assert MEMORY_FORGET_ID not in default_agent.configured_tool_ids

        # Verify MOD-08's global block on SENSITIVE_WRITE external tools is NOT weakened
        ext_tool_id = f"external.wire_transfer.t{uuid4().hex[:6]}"
        tool_registry.register_tool(
            ToolDefinition(
                tool_id=ext_tool_id,
                tool_version="1.0.0",
                display_name="Sensitive External Action",
                description="Must remain blocked in v0.1",
                adapter_type=AdapterType.NATIVE_PYTHON,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
                required_resource_relation=ResourceRelation.WRITER,
                external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
                input_schema={"type": "object", "properties": {}, "additionalProperties": False},
                output_schema={"type": "object", "properties": {}, "additionalProperties": False},
            ),
            actor="test:m6_2",
        )
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{ext_tool_id}"),
                TupleKey(user=f"user:{uid_a}", relation="allowed_user", object=f"tool:{ext_tool_id}"),
                TupleKey(user=f"instance:{instance_id}", relation="allowed_instance", object=f"tool:{ext_tool_id}"),
            ],
            actor="test:m6_2",
        )
        claimed_a = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id
        )
        with pytest.raises(ApprovalRequiredError):
            gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_id,
                    actor_user_id=uid_a,
                    agent_id=agent_id,
                    instance_id=instance_id,
                    task_id=claimed_a.task.task_id,
                    execution_id=claimed_a.task.execution_id,
                    logical_step_id="step-blocked-sensitive",
                    worker_id=claimed_a.worker_id,
                    claim_epoch=claimed_a.claim_epoch,
                    tool_id=ext_tool_id,
                    target_resource=res_a,
                    arguments={},
                )
            )

        # User A calls memory.remember via MOD-08
        rem_res = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_a.task.task_id,
                execution_id=claimed_a.task.execution_id,
                logical_step_id="step-remember-1",
                worker_id=claimed_a.worker_id,
                claim_epoch=claimed_a.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "content": "Alice's private passport locker code is 4829",
                    "subject_entity_ids": ["entity:alice:vault"],
                    "is_sensitive": True,
                },
            )
        )
        assert rem_res.output["outcome"] == "CREATE"
        mem_id = rem_res.output["memory_unit_id"]
        assert mem_id is not None

        # Replay exact same MOD-08 logical_step_id returns cached receipt without duplication
        rem_replay = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_a.task.task_id,
                execution_id=claimed_a.task.execution_id,
                logical_step_id="step-remember-1",
                worker_id=claimed_a.worker_id,
                claim_epoch=claimed_a.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "content": "Alice's private passport locker code is 4829",
                    "subject_entity_ids": ["entity:alice:vault"],
                    "is_sensitive": True,
                },
            )
        )
        assert rem_replay.replayed_from_receipt is True
        assert rem_replay.output["memory_unit_id"] == mem_id

        # User A searches via MOD-08 and sees her private memory
        search_a = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_a.task.task_id,
                execution_id=claimed_a.task.execution_id,
                logical_step_id="step-search-a",
                worker_id=claimed_a.worker_id,
                claim_epoch=claimed_a.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_a,
                arguments={"query": "passport locker"},
            )
        )
        assert search_a.output["count"] == 1
        assert search_a.output["memories"][0]["memory_unit_id"] == mem_id

        # User B (same household) CANNOT search or forget User A's private memory
        claimed_b = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_b, agent_id=agent_id
        )
        # User B trying to target User A's resource handle is denied at MOD-08 Gate 3!
        with pytest.raises(AuthorizationDeniedError):
            gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_id,
                    actor_user_id=uid_b,
                    agent_id=agent_id,
                    instance_id=instance_id,
                    task_id=claimed_b.task.task_id,
                    execution_id=claimed_b.task.execution_id,
                    logical_step_id="step-b-cross-resource",
                    worker_id=claimed_b.worker_id,
                    claim_epoch=claimed_b.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_a,
                    arguments={"query": "passport"},
                )
            )

        # User B targeting their own resource sees ZERO private memories of User A
        search_b = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_b,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_b.task.task_id,
                execution_id=claimed_b.task.execution_id,
                logical_step_id="step-b-search-own",
                worker_id=claimed_b.worker_id,
                claim_epoch=claimed_b.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_b,
                arguments={"query": "passport"},
            )
        )
        assert search_b.output["count"] == 0

        # User B attempting memory.forget on User A's private memory_unit_id gets NOT_FOUND (no existence leak)
        forget_b = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_b,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_b.task.task_id,
                execution_id=claimed_b.task.execution_id,
                logical_step_id="step-b-forget-a",
                worker_id=claimed_b.worker_id,
                claim_epoch=claimed_b.claim_epoch,
                tool_id=MEMORY_FORGET_ID,
                target_resource=res_b,
                arguments={"memory_unit_id": mem_id},
            )
        )
        assert forget_b.output["status"] == "NOT_FOUND"
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_2_clarification_delivery_crash_recovery_binding_and_expiry(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify quarantine -> MOD-03 -> MOD-18 sanitized prompt delivery -> crash replay -> idempotent commit & expiry."""
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62clar",
        users=[(uid_a, "alice", "OWNER"), (uid_b, "bob", "MEMBER")],
    )
    agent_id = f"agent-m62c-{uuid4().hex[:6]}"
    instance_id = f"inst-m62c-{uuid4().hex[:6]}"
    secret_token = "sk-orbi-super-secret-value-9999"
    stack = _build_stack(
        db_pools,
        m0_settings,
        store_name=f"orbi-m62-clar-{uuid4().hex[:8]}",
        extra_secrets=(secret_token,),
    )
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    delivery: DeliveryService = stack["delivery"]  # type: ignore[assignment]
    sender: _FakeChannelSender = stack["sender"]  # type: ignore[assignment]

    try:
        res_a = _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=True,
        )
        authz.register_entity_tuples(
            writes=[TupleKey(user=f"user:{uid_b}", relation="member", object=f"tenant:{tenant_id}")],
            actor="test:m6_2",
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )
        ctx_b = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_b,
            actor_principal=format_ref("user", uid_b),
        )

        # 1. Seed active belief
        base_unit = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice prefers oat milk",
            subject_entity_ids=("entity:alice:milk",),
        )

        # 2. Submit conflicting candidate via MOD-08 memory.remember -> quarantined + MOD-03 interaction prepared
        claimed = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id, chat_id="tg-clar-1"
        )
        res = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-conflict-milk",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "content": f"Alice switched to almond milk (note {secret_token})",
                    "subject_entity_ids": ["entity:alice:milk"],
                },
            )
        )
        assert res.output["outcome"] == "NEEDS_CLARIFICATION"
        cand_id = UUID(res.output["candidate_id"])
        inter_id = UUID(res.output["interaction_id"])

        # Quarantined almond milk has ZERO retrieval visibility
        assert store.search_authorized_memories(auth_ctx=ctx_a, query="almond").items == ()

        # 3. Worker commits suspension waiting -> emits SUSPENDED_WAITING_FOR_USER -> MOD-18 delivers sanitized prompt
        task_manager.commit_suspension_waiting(
            task_id=claimed.task.task_id,
            interaction_id=inter_id,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
            checkpoint_id="cp-clar-1",
        )
        receipt = delivery.deliver_next_pending(worker_id="mod18-test")
        assert receipt is not None
        assert receipt.status == DeliveryStatus.SENT
        assert len(sender.sent) == 1
        assert sender.sent[0][0] == "tg-clar-1"
        assert "almond milk" in sender.sent[0][1]
        assert secret_token not in sender.sent[0][1]  # Sanitized!
        # No duplicate send on second poll
        assert delivery.deliver_next_pending(worker_id="mod18-test") is None
        assert len(sender.sent) == 1

        # 4. Unauthorized user B cannot respond to MOD-03 interaction OR submit MOD-10 clarification decision
        with pytest.raises(InteractionAuthorizationError):
            task_manager.submit_interaction_response(
                interaction_id=inter_id,
                responder_user_id=uid_b,
                response_payload={"action": ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION.value},
            )
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=ctx_b,
                candidate_id=cand_id,
                action=ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION,
            )
        # Wrong task binding fails closed
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=ctx_a,
                candidate_id=cand_id,
                action=ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION,
                expected_task_id=uuid4(),
            )

        # 5. Authorized user A responds in MOD-03 -> emits RESUME_TASK + MEMORY_CLARIFICATION_DECIDED
        sub = task_manager.submit_interaction_response(
            interaction_id=inter_id,
            responder_user_id=uid_a,
            response_payload={
                "action": ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION.value,
                "refined_content": "Alice switched to almond milk",
            },
        )
        assert sub.resume_event_id is not None
        assert sub.memory_clarification_event_id is not None

        # Simulate crash between MOD-03 commit and MOD-10 consumer -> reconciler consumes outbox and applies!
        rec1 = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec1["applied"] == 1
        assert rec1["failed"] == 0

        cand_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand_id)
        assert cand_after is not None
        assert cand_after.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand_after.resolved_memory_unit_id is not None

        # Replay of submit_clarification_decision is strictly idempotent (zero duplicate MemoryUnits!)
        replay_dec = engine.submit_clarification_decision(
            auth_ctx=ctx_a,
            candidate_id=cand_id,
            action=ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION,
            expected_task_id=claimed.task.task_id,
            expected_interaction_id=inter_id,
        )
        assert replay_dec.idempotent_replay is True
        assert replay_dec.memory_unit is not None
        assert replay_dec.memory_unit.memory_unit_id == cand_after.resolved_memory_unit_id

        # Current belief is now almond milk; oat milk is superseded
        cur = store.search_authorized_memories(auth_ctx=ctx_a, subject_entity_ids=("entity:alice:milk",))
        assert [u.memory_unit_id for u in cur.items] == [cand_after.resolved_memory_unit_id]
        old_u = store.get_memory_unit(base_unit.memory_unit_id)
        assert old_u is not None and old_u.superseded_by == cand_after.resolved_memory_unit_id

        # Resume and complete the first clarification task so RESUME_TASK outbox is drained
        resumed_clar = task_manager.claim_next_task(worker_id="worker-clar-resume")
        assert resumed_clar is not None and resumed_clar.task.task_id == claimed.task.task_id
        task_manager.complete_task_turn(
            task_id=resumed_clar.task.task_id,
            worker_id=resumed_clar.worker_id,
            claim_epoch=resumed_clar.claim_epoch,
            result_payload={"final_answer": "Memory updated."},
        )

        # 6. Interaction expiry -> reconciler transitions quarantined candidate to EXPIRED with zero commit!
        claimed_exp = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id
        )
        q_res = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Shared household dinner plan",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=False,
                source_task_id=claimed_exp.task.task_id,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert q_res.candidate is not None
        exp_cand_id = q_res.candidate.candidate_id

        past_expiry = datetime.now(timezone.utc) - timedelta(seconds=5)
        _, exp_inter_id = engine.open_clarification_interaction(
            task_manager=task_manager,
            tenant_id=tenant_id,
            candidate_id=exp_cand_id,
            task_id=claimed_exp.task.task_id,
            worker_id=claimed_exp.worker_id,
            claim_epoch=claimed_exp.claim_epoch,
            expires_at=past_expiry,
            checkpoint_id="cp-exp",
        )
        task_manager.reconcile_stale_state()
        inter_exp = task_manager.get_interaction(exp_inter_id)
        assert inter_exp is not None and inter_exp.status == InteractionStatus.EXPIRED

        rec_exp = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec_exp["expired"] == 1
        exp_cand = engine.get_candidate(tenant_id=tenant_id, candidate_id=exp_cand_id)
        assert exp_cand is not None
        assert exp_cand.status == ClarificationCandidateStatus.EXPIRED
        assert exp_cand.resolved_memory_unit_id is None
        assert store.search_authorized_memories(auth_ctx=ctx_a, query="dinner plan").items == ()
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_2_memory_forget_requires_confirmation_disambiguation_reject_and_expiry(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify memory.forget NEVER deletes immediately: requires confirmation/disambiguation; reject/expiry deletes nothing."""
    uid_a = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62fgt",
        users=[(uid_a, "alice", "OWNER")],
    )
    agent_id = f"agent-m62f-{uuid4().hex[:6]}"
    instance_id = f"inst-m62f-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m62-fgt-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]

    try:
        res_a = _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=True,
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )

        # Create two matching memories about "gym"
        u_gym1 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice goes to Cult gym in the morning",
            subject_entity_ids=("entity:alice:fitness",),
        )
        u_gym2 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice gym membership renews in December",
            subject_entity_ids=("entity:alice:fitness",),
        )

        # 1. Ambiguous query -> DISAMBIGUATION_REQUIRED (neither unit is deleted!)
        claimed_1 = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id
        )
        fgt_ambig = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_1.task.task_id,
                execution_id=claimed_1.task.execution_id,
                logical_step_id="step-forget-ambig",
                worker_id=claimed_1.worker_id,
                claim_epoch=claimed_1.claim_epoch,
                tool_id=MEMORY_FORGET_ID,
                target_resource=res_a,
                arguments={"query": "gym"},
            )
        )
        assert fgt_ambig.output["status"] == "DISAMBIGUATION_REQUIRED"
        assert set(fgt_ambig.output["target_memory_unit_ids"]) == {
            str(u_gym1.memory_unit_id),
            str(u_gym2.memory_unit_id),
        }
        cand_disambig = UUID(fgt_ambig.output["candidate_id"])
        inter_disambig = UUID(fgt_ambig.output["interaction_id"])

        # BOTH memories remain ACTIVE and retrievable BEFORE confirmation!
        assert len(store.search_authorized_memories(auth_ctx=ctx_a, query="gym").items) == 2

        # Rejecting an unbound target_memory_unit_id fails closed
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=ctx_a,
                candidate_id=cand_disambig,
                action=ClarificationDecisionAction.CONFIRM_DELETION,
                target_memory_unit_ids=[uuid4()],
            )

        # Disambiguate & confirm ONLY u_gym1 via MOD-03 -> reconciler deletes ONLY u_gym1
        task_manager.commit_suspension_waiting(
            task_id=claimed_1.task.task_id,
            interaction_id=inter_disambig,
            worker_id=claimed_1.worker_id,
            claim_epoch=claimed_1.claim_epoch,
            checkpoint_id="cp-fgt-1",
        )
        task_manager.submit_interaction_response(
            interaction_id=inter_disambig,
            responder_user_id=uid_a,
            response_payload={
                "action": ClarificationDecisionAction.CONFIRM_DELETION.value,
                "target_memory_unit_ids": [str(u_gym1.memory_unit_id)],
            },
        )
        rec = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec["applied"] == 1

        u_gym1_after = store.get_memory_unit(u_gym1.memory_unit_id)
        u_gym2_after = store.get_memory_unit(u_gym2.memory_unit_id)
        assert u_gym1_after is not None and u_gym1_after.deletion_state == DeletionState.COMPLETED
        assert u_gym1_after.content is None
        assert u_gym2_after is not None and u_gym2_after.deletion_state == DeletionState.ACTIVE
        assert [u.memory_unit_id for u in store.search_authorized_memories(auth_ctx=ctx_a, query="gym").items] == [
            u_gym2.memory_unit_id
        ]

        # Resume and complete task 1 so its RESUME_TASK outbox event is consumed cleanly
        resumed_1 = task_manager.claim_next_task(worker_id="worker-m6-2-resume")
        assert resumed_1 is not None and resumed_1.task.task_id == claimed_1.task.task_id
        task_manager.complete_task_turn(
            task_id=resumed_1.task.task_id,
            worker_id=resumed_1.worker_id,
            claim_epoch=resumed_1.claim_epoch,
            result_payload={"final_answer": "Deleted selected memory."},
        )

        # 2. Exact single target -> CONFIRMATION_REQUIRED -> user REJECTS -> u_gym2 NOT deleted!
        claimed_2 = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id
        )
        fgt_single = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed_2.task.task_id,
                execution_id=claimed_2.task.execution_id,
                logical_step_id="step-forget-single",
                worker_id=claimed_2.worker_id,
                claim_epoch=claimed_2.claim_epoch,
                tool_id=MEMORY_FORGET_ID,
                target_resource=res_a,
                arguments={"memory_unit_id": str(u_gym2.memory_unit_id)},
            )
        )
        assert fgt_single.output["status"] == "CONFIRMATION_REQUIRED"
        inter_single = UUID(fgt_single.output["interaction_id"])
        cand_single = UUID(fgt_single.output["candidate_id"])

        # Still active before confirmation
        assert store.get_memory_unit(u_gym2.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]

        task_manager.commit_suspension_waiting(
            task_id=claimed_2.task.task_id,
            interaction_id=inter_single,
            worker_id=claimed_2.worker_id,
            claim_epoch=claimed_2.claim_epoch,
            checkpoint_id="cp-fgt-2",
        )
        task_manager.submit_interaction_response(
            interaction_id=inter_single,
            responder_user_id=uid_a,
            response_payload={"action": ClarificationDecisionAction.REJECT_DISCARD.value},
        )
        engine.reconcile_pending_clarification_decisions(task_manager=task_manager)

        cand_rej = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand_single)
        assert cand_rej is not None and cand_rej.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        assert cand_rej.resolved_deletion_request_id is None
        # u_gym2 MUST still be ACTIVE and retrievable!
        assert store.get_memory_unit(u_gym2.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
        assert len(store.search_authorized_memories(auth_ctx=ctx_a, query="gym").items) == 1

        # Drain RESUME_TASK from task 2 before opening task 3
        resumed_2 = task_manager.claim_next_task(worker_id="worker-m6-2-resume-2")
        assert resumed_2 is not None and resumed_2.task.task_id == claimed_2.task.task_id
        task_manager.complete_task_turn(
            task_id=resumed_2.task.task_id,
            worker_id=resumed_2.worker_id,
            claim_epoch=resumed_2.claim_epoch,
            result_payload={"final_answer": "Cancelled deletion."},
        )

        # 3. Exact single target -> CONFIRMATION_REQUIRED -> interaction EXPIRES -> u_gym2 STILL NOT deleted!
        claimed_3 = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id
        )
        init_exp = engine.initiate_forget_confirmation(
            auth_ctx=ctx_a,
            memory_unit_id=u_gym2.memory_unit_id,
            source_task_id=claimed_3.task.task_id,
        )
        assert init_exp.status == "CONFIRMATION_REQUIRED" and init_exp.candidate is not None
        _, inter_exp = engine.open_clarification_interaction(
            task_manager=task_manager,
            tenant_id=tenant_id,
            candidate_id=init_exp.candidate.candidate_id,
            task_id=claimed_3.task.task_id,
            worker_id=claimed_3.worker_id,
            claim_epoch=claimed_3.claim_epoch,
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
            checkpoint_id="cp-fgt-exp",
        )
        task_manager.reconcile_stale_state()
        assert task_manager.get_interaction(inter_exp).status == InteractionStatus.EXPIRED  # type: ignore[union-attr]
        rec_fgt_exp = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec_fgt_exp["expired"] >= 1
        cand_fgt_exp = engine.get_candidate(
            tenant_id=tenant_id, candidate_id=init_exp.candidate.candidate_id
        )
        assert cand_fgt_exp is not None
        assert cand_fgt_exp.status == ClarificationCandidateStatus.EXPIRED
        assert cand_fgt_exp.resolved_deletion_request_id is None
        assert store.get_memory_unit(u_gym2.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
        assert len(store.search_authorized_memories(auth_ctx=ctx_a, query="gym").items) == 1
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_2_durable_deletion_crash_recovery_shared_graph_survival_and_zero_plaintext(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify REQUESTED crash recovery, FAILED_REQUIRES_RECONCILIATION -> COMPLETED recovery, shared graph survival & zero plaintext."""
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62del",
        users=[(uid_a, "alice", "OWNER"), (uid_b, "bob", "MEMBER")],
    )
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m62-del-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    audit: AuditService = stack["audit"]  # type: ignore[assignment]

    try:
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{uid_a}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(user=f"user:{uid_b}", relation="member", object=f"tenant:{tenant_id}"),
            ],
            actor="test:m6_2",
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )
        ctx_b = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_b,
            actor_principal=format_ref("user", uid_b),
        )

        # Shared graph edge ("person:alice" -> "lives_in" -> "house:main") backed by BOTH:
        #   - a shared household memory (surviving source)
        #   - Alice's private memory with sensitive secret phrase (to be deleted!)
        secret_phrase = "CONFIDENTIAL_MEDICAL_DIAGNOSIS_XYZ789"
        u_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice lives in Main Household",
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            graph_entities=(
                GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice"),
                GraphEntityAssertionInput("house:main", "household", "main", label="Main House"),
            ),
            graph_edges=(GraphEdgeInput("person:alice", "lives_in", "house:main"),),
        )
        u_private = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content=f"Private note: {secret_phrase}",
            is_sensitive=True,
            graph_entities=(
                GraphEntityAssertionInput("person:alice", "person", "alice", label="Alice Private"),
                GraphEntityAssertionInput("house:main", "household", "main", label="Main House"),
                GraphEntityAssertionInput("clinic:secret", "clinic", "secret", label="Secret Clinic"),
            ),
            graph_edges=(
                GraphEdgeInput("person:alice", "lives_in", "house:main"),
                GraphEdgeInput("person:alice", "visits", "clinic:secret"),
            ),
        )

        # 1. Crash right after Phase 1 (REQUESTED): immediately blocked from retrieval!
        req_phase1 = store.create_deletion_request(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[u_private.memory_unit_id],
            idempotency_key="del-crash-1",
        )
        assert req_phase1.status == DeletionState.REQUESTED
        assert store.search_authorized_memories(auth_ctx=ctx_a, query=secret_phrase).items == ()

        # 2. Simulate OpenFGA outage during reconciliation -> exhausts retries -> FAILED_REQUIRES_RECONCILIATION
        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            db_pools,
            broken_client,
            store_name=authz._store_name,  # reuse same persisted store metadata
            audit_service=audit,
        )
        broken_store = MemoryFoundationStore(
            db_pools,
            authz_service=broken_authz,
            audit_service=audit,
        )
        # First pass advances REQUESTED -> PENDING_PROPAGATION and fails attempt 1/2
        s1 = broken_store.reconcile_pending_deletions(
            worker_id="del-w1", max_attempts=2, ignore_backoff=True, tenant_id=tenant_id
        )
        assert s1.advanced_from_requested == 1
        assert s1.retried == 1
        assert s1.failed_reconciliation == 0
        # Second pass exhausts attempt 2/2 -> FAILED_REQUIRES_RECONCILIATION
        s2 = broken_store.reconcile_pending_deletions(
            worker_id="del-w2", max_attempts=2, ignore_backoff=True, tenant_id=tenant_id
        )
        assert s2.failed_reconciliation == 1

        req_failed = store.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=req_phase1.deletion_request_id,
        )
        assert req_failed is not None
        assert req_failed.status == DeletionState.FAILED_REQUIRES_RECONCILIATION
        unit_failed = store.get_memory_unit(u_private.memory_unit_id)
        assert unit_failed is not None
        assert unit_failed.deletion_state == DeletionState.FAILED_REQUIRES_RECONCILIATION
        assert unit_failed.content is None  # Already scrubbed & blocked!
        assert store.search_authorized_memories(auth_ctx=ctx_a, query=secret_phrase).items == ()

        # 3. OpenFGA recovers -> manifest-driven reconciliation converges to COMPLETED + Step-7 verification!
        s3 = store.reconcile_pending_deletions(
            worker_id="del-recover",
            max_attempts=3,
            ignore_backoff=True,
            include_failed_reconciliation=True,
            tenant_id=tenant_id,
        )
        assert s3.completed == 1

        req_done = store.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=req_phase1.deletion_request_id,
        )
        assert req_done is not None
        assert req_done.status == DeletionState.COMPLETED
        assert req_done.pg_lexical_done is True
        assert req_done.vector_done is True
        assert req_done.graph_recomputed_done is True
        assert req_done.openfga_done is True

        # 4. Shared graph fact ("person:alice" -> "lives_in" -> "house:main") SURVIVES; private clinic pruned!
        graph_b = store.traverse_authorized_graph(
            auth_ctx=ctx_b,
            seed_entity_ids=("person:alice",),
            max_hops=1,
        )
        assert {e.predicate for e in graph_b.edges} == {"lives_in"}
        assert u_shared.memory_unit_id in graph_b.edges[0].source_memory_unit_ids
        assert u_private.memory_unit_id not in graph_b.edges[0].source_memory_unit_ids
        assert "clinic:secret" not in {ent.entity_id for ent in graph_b.entities}

        # 5. Zero plaintext in deletion_dependency_manifest, outbox payloads, last_error, and MOD-15 audit!
        assert secret_phrase not in str(req_done.deletion_dependency_manifest)
        assert secret_phrase not in str(req_done.last_error or "")
        with db_pools.memory_connection() as conn:
            outbox_rows = conn.execute(
                "SELECT payload, last_error FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchall()
            for orow in outbox_rows:
                assert secret_phrase not in str(orow["payload"])
                assert secret_phrase not in str(orow["last_error"] or "")
        with db_pools.app_connection() as conn:
            audit_rows = conn.execute(
                "SELECT event_type, details FROM orbi_app.audit_events WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchall()
            event_types = {r["event_type"] for r in audit_rows}
            assert "memory.deletion.requested" in event_types
            assert "memory.deletion.failed_reconciliation" in event_types
            assert "memory.forgotten" in event_types
            for arow in audit_rows:
                assert secret_phrase not in str(arow["details"])
    finally:
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_2_deletion_confirmation_rechecks_deleter_authz_on_revocation_and_outage(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify deletion confirmation fail-closed re-checks MOD-09 deleter authz when revoked or unavailable between initiation and confirmation."""
    uid_owner = uuid4()
    uid_admin = uuid4()
    uid_member = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m62delauth",
        users=[
            (uid_owner, "alice", "OWNER"),
            (uid_admin, "bob", "MEMBER"),
            (uid_member, "carol", "MEMBER"),
        ],
    )
    agent_id = f"agent-m62da-{uuid4().hex[:6]}"
    instance_id = f"inst-m62da-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m62-delauth-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    audit: AuditService = stack["audit"]  # type: ignore[assignment]

    try:
        _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_owner,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=True,
        )
        res_bob = _grant_memory_tool_access(
            authz,
            tenant_id=tenant_id,
            user_id=uid_admin,
            agent_id=agent_id,
            instance_id=instance_id,
            is_admin=True,
        )
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{uid_member}", relation="member", object=f"tenant:{tenant_id}")
            ],
            actor="test:m6_2_delauth",
        )
        ctx_owner = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_owner,
            actor_principal=format_ref("user", uid_owner),
        )
        ctx_bob = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_admin,
            actor_principal=format_ref("user", uid_admin),
        )
        ctx_carol = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_member,
            actor_principal=format_ref("user", uid_member),
        )

        # Alice creates a SHARED_TENANT household memory (Bob, as admin, has deleter via admin from shared_tenant).
        shared_secret = "HOUSEHOLD_ALARM_CODE_7741"
        u_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_owner,
            content=f"Shared household alarm panel note {shared_secret}",
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
        )

        # 1. At T1, Bob (still admin) initiates memory.forget via MOD-08 -> CONFIRMATION_REQUIRED.
        claimed = _create_and_claim_task(
            task_manager, tenant_id=tenant_id, user_id=uid_admin, agent_id=agent_id
        )
        fgt_res = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_admin,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-bob-forget-shared",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_FORGET_ID,
                target_resource=res_bob,
                arguments={"memory_unit_id": str(u_shared.memory_unit_id)},
            )
        )
        assert fgt_res.output["status"] == "CONFIRMATION_REQUIRED"
        cand_id = UUID(fgt_res.output["candidate_id"])
        inter_id = UUID(fgt_res.output["interaction_id"])

        task_manager.commit_suspension_waiting(
            task_id=claimed.task.task_id,
            interaction_id=inter_id,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
            checkpoint_id="cp-bob-delauth-1",
        )

        # Cross-user confirmation hijack attempt by Carol is rejected at both MOD-03 and MOD-10!
        with pytest.raises(InteractionAuthorizationError):
            task_manager.submit_interaction_response(
                interaction_id=inter_id,
                responder_user_id=uid_member,
                response_payload={"action": ClarificationDecisionAction.CONFIRM_DELETION.value},
            )
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=ctx_carol,
                candidate_id=cand_id,
                action=ClarificationDecisionAction.CONFIRM_DELETION,
            )

        # 2. Between T1 and T2, Bob is demoted from admin to regular member (revoking deleter permission!).
        authz.delete_entity_tuples(
            deletes=[
                TupleKey(user=f"user:{uid_admin}", relation="admin", object=f"tenant:{tenant_id}")
            ],
            actor="test:demote_bob",
        )
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{uid_admin}", relation="member", object=f"tenant:{tenant_id}")
            ],
            actor="test:demote_bob",
        )

        # 3. At T2, Bob responds CONFIRM_DELETION in MOD-03 -> reconciler re-checks OpenFGA deleter -> DENIED!
        task_manager.submit_interaction_response(
            interaction_id=inter_id,
            responder_user_id=uid_admin,
            response_payload={"action": ClarificationDecisionAction.CONFIRM_DELETION.value},
        )
        rec = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec["applied"] == 0
        assert rec["denied"] == 1
        assert rec["failed"] == 0

        # Memory MUST remain ACTIVE and retrievable; zero deletion requests created!
        u_after = store.get_memory_unit(u_shared.memory_unit_id)
        assert u_after is not None and u_after.deletion_state == DeletionState.ACTIVE
        assert u_after.content is not None and shared_secret in u_after.content
        assert [
            u.memory_unit_id
            for u in store.search_authorized_memories(auth_ctx=ctx_owner, query="alarm panel").items
        ] == [u_shared.memory_unit_id]

        with db_pools.memory_connection() as conn:
            del_cnt = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()
            assert del_cnt is not None and int(del_cnt["cnt"]) == 0

        # Candidate transitioned permanently to REJECTED_DISCARDED (DELETER_AUTHZ_DENIED).
        cand_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand_id)
        assert cand_after is not None
        assert cand_after.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        assert cand_after.resolution_reason == "DELETER_AUTHZ_DENIED"
        assert cand_after.resolved_deletion_request_id is None

        # Even if Bob is LATER re-promoted to admin, stale confirmation MUST NEVER execute deletion!
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{uid_admin}", relation="admin", object=f"tenant:{tenant_id}")
            ],
            actor="test:repromote_bob",
        )
        rec_later = engine.reconcile_pending_clarification_decisions(task_manager=task_manager)
        assert rec_later["applied"] == 0
        replay = engine.submit_clarification_decision(
            auth_ctx=ctx_bob,
            candidate_id=cand_id,
            action=ClarificationDecisionAction.CONFIRM_DELETION,
        )
        assert replay.idempotent_replay is True
        assert replay.deletion_request is None
        assert store.get_memory_unit(u_shared.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]

        # Redacted MOD-15 memory.clarification.deletion_denied audit recorded (zero plaintext).
        with db_pools.app_connection() as conn:
            denied_audits = conn.execute(
                """
                SELECT outcome, details
                FROM orbi_app.audit_events
                WHERE tenant_id = %s AND event_type = 'memory.clarification.deletion_denied'
                """,
                (tenant_id,),
            ).fetchall()
        assert len(denied_audits) >= 1
        assert denied_audits[0]["outcome"] == "DENIED"
        assert shared_secret not in str(denied_audits[0]["details"])

        # 4. OpenFGA outage during confirmation -> fail-closed (MemoryAuthorizationUnavailableError),
        #    memory stays ACTIVE, zero deletion requests, candidate stays PENDING_CLARIFICATION.
        init_outage = engine.initiate_forget_confirmation(
            auth_ctx=ctx_bob,
            memory_unit_id=u_shared.memory_unit_id,
        )
        assert init_outage.status == "CONFIRMATION_REQUIRED" and init_outage.candidate is not None
        outage_cand_id = init_outage.candidate.candidate_id

        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            db_pools,
            broken_client,
            store_name=authz._store_name,
            audit_service=audit,
        )
        broken_store = MemoryFoundationStore(
            db_pools,
            authz_service=broken_authz,
            audit_service=audit,
        )
        broken_engine = MemoryResolutionEngine(
            db_pools,
            store=broken_store,
            authz_service=broken_authz,
            audit_service=audit,
        )
        try:
            with pytest.raises(MemoryAuthorizationUnavailableError):
                broken_engine.submit_clarification_decision(
                    auth_ctx=ctx_bob,
                    candidate_id=outage_cand_id,
                    action=ClarificationDecisionAction.CONFIRM_DELETION,
                )
        finally:
            broken_client.close()

        assert store.get_memory_unit(u_shared.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
        cand_outage = engine.get_candidate(tenant_id=tenant_id, candidate_id=outage_cand_id)
        assert cand_outage is not None
        assert cand_outage.status == ClarificationCandidateStatus.PENDING_CLARIFICATION

        # 5. Direct submit_clarification_decision after demotion raises MemoryAuthorizationError cleanly.
        authz.delete_entity_tuples(
            deletes=[
                TupleKey(user=f"user:{uid_admin}", relation="admin", object=f"tenant:{tenant_id}")
            ],
            actor="test:demote_bob_2",
        )
        with pytest.raises(MemoryAuthorizationError):
            engine.submit_clarification_decision(
                auth_ctx=ctx_bob,
                candidate_id=outage_cand_id,
                action=ClarificationDecisionAction.CONFIRM_DELETION,
            )
        assert store.get_memory_unit(u_shared.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
        cand_outage_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=outage_cand_id)
        assert cand_outage_after is not None
        assert cand_outage_after.status == ClarificationCandidateStatus.REJECTED_DISCARDED
    finally:
        _cleanup_tenant(db_pools, tenant_id)
