"""M6.4 Stage 2 tests: MOD-04 Agent Runtime integration for bounded `memory.search`."""

from __future__ import annotations

import json
import socket
from collections.abc import Sequence
from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager, TaskStatus
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    MemoryContextAssembler,
    MemoryContextBudget,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    PromptLoader,
    TaskBudget,
    TokenUsage,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentKind, AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import ToolExecutionGateway
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    EmbeddingSpaceIdentity,
    EmbeddingUnavailableError,
    HybridMemoryRetriever,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryCandidateInput,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod15_audit import AuditService
from orbi.tools.memory import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    default_memory_resource_for_user,
    register_memory_tools,
)
from orbi.tools.starter import UTILITY_GET_CURRENT_TIME_ID, register_starter_tools


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _seed_household(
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
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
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


class _RecordingScriptedModel:
    """Deterministic ModelAdapterPort capturing every request and executing a scripted sequence."""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.requests: list[ModelGenerateRequest] = []

    @property
    def provider_name(self) -> str:
        return "stub"

    @property
    def model_name(self) -> str:
        return "stub-m64-s2"

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        return self._handler(request, len(self.requests))


class _FailingQueryAdapter:
    def __init__(self) -> None:
        self._base = StubEmbeddingAdapter()

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._base.identity

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return self._base.embed_documents(texts)

    def embed_query(self, text: str) -> list[float]:
        del text
        raise EmbeddingUnavailableError("simulated embedding outage")


def _grant_agent_tools(
    authz: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    tool_ids: Sequence[str],
    is_admin: bool = True,
) -> str:
    mem_res = default_memory_resource_for_user(user_id)
    writes = [
        TupleKey(
            user=f"user:{user_id}",
            relation="admin" if is_admin else "member",
            object=f"tenant:{tenant_id}",
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{instance_id}"),
        TupleKey(user=f"user:{user_id}", relation="allowed_user", object=f"agent:{agent_id}"),
        *(
            TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}")
            for tid in tool_ids
        ),
        *(
            TupleKey(user=f"user:{user_id}", relation="allowed_user", object=f"tool:{tid}")
            for tid in tool_ids
        ),
        *(
            TupleKey(user=f"instance:{instance_id}", relation="allowed_instance", object=f"tool:{tid}")
            for tid in tool_ids
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{mem_res}"),
        TupleKey(user=f"user:{user_id}", relation="owner", object=f"resource:{mem_res}"),
    ]
    authz.register_entity_tuples(writes=writes, actor="test:m6_4_s2")
    return mem_res


def test_m6_4_stage2_prompt_byte_for_byte_compat_and_selective_memory_search(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify byte-for-byte prompt compatibility when memory.search is unavailable, selective search (not forced), and checkpointing."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m64s2sel", users=[(uid_a, "alice", "OWNER")])
    instance_id = f"inst-m64s2-{uuid4().hex[:6]}"
    agent_no_mem = f"agent-nomem-{uuid4().hex[:6]}"
    agent_with_mem = f"agent-mem-{uuid4().hex[:6]}"

    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m64s2-sel-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_4_s2")

    task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m6-4-s2-hmac",
    )
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        audit_service=audit,
        task_state=task_store,
        allow_sensitive_tool_execution=False,
    )
    register_starter_tools(tool_registry, gateway, db_pools, actor="test:m6_4_s2")
    stub_embed = StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub_embed,
    )
    engine = MemoryResolutionEngine(db_pools, store=store, authz_service=authz, audit_service=audit)
    register_memory_tools(tool_registry, gateway, engine, actor="test:m6_4_s2")

    try:
        agent_def_no_mem = agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_no_mem,
                display_name="No Memory Agent",
                role_description="Handles starter tools only",
                agent_kind=AgentKind.MANAGER,
                configured_tool_ids=(UTILITY_GET_CURRENT_TIME_ID,),
            )
        )
        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_with_mem,
                display_name="Memory Enabled Agent",
                role_description="Uses memory.search when relevant",
                agent_kind=AgentKind.MANAGER,
                configured_tool_ids=(UTILITY_GET_CURRENT_TIME_ID, MEMORY_SEARCH_ID),
            )
        )
        _grant_agent_tools(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_no_mem,
            instance_id=instance_id,
            tool_ids=(UTILITY_GET_CURRENT_TIME_ID,),
        )
        mem_res = _grant_agent_tools(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_with_mem,
            instance_id=instance_id,
            tool_ids=(UTILITY_GET_CURRENT_TIME_ID, MEMORY_SEARCH_ID),
        )

        # Seed a memory for Alice.
        u_oci = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            summary="Primary OCI VM",
            content="Alice's production OCI VM is ocid1.instance.oc1.hyd.xyz987 in Hyderabad.",
            source_provenance="telegram:msg-55",
        )
        store.reconcile_pending_embeddings(tenant_id=tenant_id, batch_size=10)

        # 1. Agent WITHOUT memory.search -> byte-for-byte identical system prompt (no [2. Memory Guidance]).
        expected_base_prompt, expected_core = PromptLoader().compose_system_prompt(agent=agent_def_no_mem)

        def _direct_answer_handler(req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
            return ModelGenerateResponse(
                content="4",
                usage=TokenUsage(prompt_tokens=20, completion_tokens=5, total_tokens=25),
            )

        model_nomem = _RecordingScriptedModel(_direct_answer_handler)
        runtime_nomem = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=discovery,
            gateway=gateway,
            model_adapter=model_nomem,
            audit_service=audit,
            instance_id=instance_id,
        )
        t_nomem = task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=uid_a,
            agent_id=agent_no_mem,
            title="Simple math",
            input_payload={"goal": "What is 2 + 2?"},
            enqueue=True,
        )
        out_nomem = runtime_nomem.poll_and_run_once(worker_id="w-s2-nomem")
        assert out_nomem is not None and out_nomem.status == TaskStatus.COMPLETED
        assert len(model_nomem.requests) == 1
        assert model_nomem.requests[0].messages[0].content == expected_base_prompt
        assert model_nomem.requests[0].metadata["prompt_content_hash"] == expected_core.content_hash
        assert MEMORY_SEARCH_ID not in {t.tool_id for t in model_nomem.requests[0].authorized_tools}

        # 2. Agent WITH memory.search on trivial question -> sees guidance & tool, chooses NOT to search (0 tool calls!).
        model_selective = _RecordingScriptedModel(_direct_answer_handler)
        runtime_mem = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=discovery,
            gateway=gateway,
            model_adapter=model_selective,
            audit_service=audit,
            instance_id=instance_id,
        )
        t_trivial = task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=uid_a,
            agent_id=agent_with_mem,
            title="Trivial math",
            input_payload={
                "goal": "What is 2 + 2?",
                "tool_target_resources": {MEMORY_SEARCH_ID: mem_res},
            },
            enqueue=True,
        )
        out_trivial = runtime_mem.poll_and_run_once(worker_id="w-s2-triv")
        assert out_trivial is not None and out_trivial.status == TaskStatus.COMPLETED
        assert out_trivial.final_answer == "4"
        assert len(model_selective.requests) == 1
        assert "[2. Memory Guidance]" in model_selective.requests[0].messages[0].content
        assert MEMORY_SEARCH_ID in {t.tool_id for t in model_selective.requests[0].authorized_tools}
        with db_pools.app_connection() as conn:
            rcpt_count = conn.execute(
                "SELECT COUNT(*) AS c FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                (t_trivial.task_id,),
            ).fetchone()["c"]
        assert rcpt_count == 0  # No forced memory search on trivial message!

        # 3. Agent WITH memory.search on memory-relevant question -> invokes memory.search via MOD-08,
        # receives bounded formatted observation, answers groundedly, checkpoints cleanly.
        def _search_then_answer(req: ModelGenerateRequest, call_num: int) -> ModelGenerateResponse:
            if call_num == 1:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-mem-1",
                            tool_id=MEMORY_SEARCH_ID,
                            arguments={"query": "ocid1.instance.oc1.hyd.xyz987"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=30, completion_tokens=15, total_tokens=45),
                )
            tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
            assert len(tool_msgs) == 1
            obs = json.loads(tool_msgs[0].content)
            assert obs["status"] == "OK"
            assert obs["returned_count"] == 1
            mem = obs["memories"][0]
            assert mem["memory_unit_id"] == str(u_oci.memory_unit_id)
            assert mem["source_provenance"] == "telegram:msg-55"
            assert mem["visibility_scope"] == "private_user"
            assert mem["trust_tier"] == "user_explicit"
            assert mem["valid_from"] is not None
            return ModelGenerateResponse(
                content="Your production OCI VM is ocid1.instance.oc1.hyd.xyz987 in Hyderabad.",
                usage=TokenUsage(prompt_tokens=60, completion_tokens=20, total_tokens=80),
            )

        model_search = _RecordingScriptedModel(_search_then_answer)
        runtime_search = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=discovery,
            gateway=gateway,
            model_adapter=model_search,
            audit_service=audit,
            instance_id=instance_id,
        )
        t_mem_q = task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=uid_a,
            agent_id=agent_with_mem,
            title="OCI lookup",
            input_payload={
                "goal": "What is my production OCI instance ID?",
                "tool_target_resources": {MEMORY_SEARCH_ID: mem_res},
            },
            enqueue=True,
        )
        out_mem = runtime_search.poll_and_run_once(worker_id="w-s2-mem")
        assert out_mem is not None and out_mem.status == TaskStatus.COMPLETED
        assert "ocid1.instance.oc1.hyd.xyz987" in (out_mem.final_answer or "")
        assert out_mem.checkpoint_id is not None
        assert len(model_search.requests) == 2
        # Verify MOD-08 receipt was persisted (never bypassed gateway).
        with db_pools.app_connection() as conn:
            rcpt = conn.execute(
                """
                SELECT tool_id, tool_version, status
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s
                """,
                (t_mem_q.task_id,),
            ).fetchone()
        assert rcpt is not None
        assert rcpt["tool_id"] == MEMORY_SEARCH_ID
        assert rcpt["tool_version"] == "1.1.0"
        assert rcpt["status"] == "CONFIRMED_SUCCESS"
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_4_stage2_bounded_observations_empty_degraded_authz_and_deferred_writes(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify bounded observations, EMPTY/DEGRADED/AUTHZ_UNAVAILABLE/AUTHZ_DENIED states, Gate-3 halt, and deferred remember/forget."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m64s2err", users=[(uid_a, "alice", "OWNER")])
    instance_id = f"inst-m64s2e-{uuid4().hex[:6]}"
    agent_id = f"agent-m64s2e-{uuid4().hex[:6]}"

    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m64s2-err-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_4_s2")

    task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m6-4-s2-hmac",
    )
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        audit_service=audit,
        task_state=task_store,
        allow_sensitive_tool_execution=False,
    )
    stub_embed = StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub_embed,
    )
    engine = MemoryResolutionEngine(db_pools, store=store, authz_service=authz, audit_service=audit)
    # Intentionally pass task_manager=task_manager to prove our deferred runtime guard prevents any MOD-03 mutation!
    register_memory_tools(tool_registry, gateway, engine, task_manager=task_manager, actor="test:m6_4_s2")

    try:
        # Configure ALL 3 memory tools on the agent + grant OpenFGA access to verify remember/forget are STILL deferred!
        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_id,
                display_name="Full Mem Test Agent",
                role_description="Tests memory lifecycle guards",
                agent_kind=AgentKind.MANAGER,
                configured_tool_ids=(MEMORY_SEARCH_ID, MEMORY_REMEMBER_ID, MEMORY_FORGET_ID),
            )
        )
        mem_res = _grant_agent_tools(
            authz,
            tenant_id=tenant_id,
            user_id=uid_a,
            agent_id=agent_id,
            instance_id=instance_id,
            tool_ids=(MEMORY_SEARCH_ID, MEMORY_REMEMBER_ID, MEMORY_FORGET_ID),
        )

        # Seed 5 verbose memories to exercise strict bounding inside MOD-04.
        verbose = "Engineering note about PostgreSQL hybrid memory retrieval tuning. " * 20
        for i in range(5):
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=uid_a,
                summary=f"Tuning note {i}",
                content=f"Entry {i}: {verbose}",
            )
        store.reconcile_pending_embeddings(tenant_id=tenant_id, batch_size=20)

        def _run_tool_call(
            *,
            gw: ToolExecutionGateway,
            tool_id: str,
            arguments: dict,
            budget: MemoryContextBudget | None = None,
            task_budget: TaskBudget | None = None,
            authz_override: AuthorizationService | None = None,
        ) -> tuple[object, list[ModelGenerateRequest]]:
            seen_obs: list[str] = []

            def _handler(req: ModelGenerateRequest, n: int) -> ModelGenerateResponse:
                if n == 1:
                    return ModelGenerateResponse(
                        content="",
                        tool_calls=(
                            ModelToolCall(
                                call_id=f"tc-{uuid4().hex[:6]}",
                                tool_id=tool_id,
                                arguments=arguments,
                            ),
                        ),
                        usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
                    )
                for m in req.messages:
                    if m.role == ModelRole.TOOL:
                        seen_obs.append(m.content)
                return ModelGenerateResponse(
                    content="Done",
                    usage=TokenUsage(prompt_tokens=30, completion_tokens=5, total_tokens=35),
                )

            model = _RecordingScriptedModel(_handler)
            disc = ToolDiscoveryService(agent_registry, tool_registry, authz_override or authz)
            rt = AgentRuntime(
                pools=db_pools,
                settings=m0_settings,
                task_manager=task_manager,
                task_state=task_store,
                agent_registry=agent_registry,
                tool_registry=tool_registry,
                discovery_service=disc,
                gateway=gw,
                model_adapter=model,
                memory_context_assembler=MemoryContextAssembler(budget or MemoryContextBudget()),
                audit_service=audit,
                instance_id=instance_id,
            )
            task_manager.create_task(
                tenant_id=tenant_id,
                owner_user_id=uid_a,
                agent_id=agent_id,
                title=f"Run {tool_id}",
                input_payload={
                    "goal": f"Run {tool_id}",
                    "tool_target_resources": {
                        MEMORY_SEARCH_ID: mem_res,
                        MEMORY_REMEMBER_ID: mem_res,
                        MEMORY_FORGET_ID: mem_res,
                    },
                },
                enqueue=True,
            )
            outcome = rt.poll_and_run_once(worker_id="w-s2-err", budget_override=task_budget)
            return outcome, model.requests

        # 1. Tight budget caps result count, per-item chars, and total chars <= 900 in LangGraph messages.
        tight_budget = MemoryContextBudget(
            max_results=2,
            max_total_chars=900,
            max_approx_tokens=225,
            max_item_chars=200,
        )
        out_bound, reqs_bound = _run_tool_call(
            gw=gateway,
            tool_id=MEMORY_SEARCH_ID,
            arguments={"query": "PostgreSQL hybrid memory retrieval tuning"},
            budget=tight_budget,
        )
        assert out_bound.status == TaskStatus.COMPLETED
        # Deferred tools MUST NOT appear in Stage-1 authorized_tools supplied to model!
        discovered_ids = {t.tool_id for t in reqs_bound[0].authorized_tools}
        assert discovered_ids == {MEMORY_SEARCH_ID}
        tool_msg_bound = next(m for m in reqs_bound[1].messages if m.role == ModelRole.TOOL)
        assert len(tool_msg_bound.content) <= 900
        obs_bound = json.loads(tool_msg_bound.content)
        assert obs_bound["status"] == "OK"
        assert 1 <= obs_bound["returned_count"] <= 2
        assert obs_bound["truncated"] is True
        assert obs_bound["omitted_count"] >= 3

        # 2. EMPTY search (no matching authorized memories across any branch) returns status="EMPTY".
        out_empty, reqs_empty = _run_tool_call(
            gw=gateway,
            tool_id=MEMORY_SEARCH_ID,
            arguments={
                "query": "unmatchedtokenxyz999888",
                "subject_entity_ids": ["entity:nonexistent_xyz"],
            },
        )
        assert out_empty.status == TaskStatus.COMPLETED
        obs_empty = json.loads(next(m for m in reqs_empty[1].messages if m.role == ModelRole.TOOL).content)
        assert obs_empty["status"] == "EMPTY"
        assert obs_empty["returned_count"] == 0
        assert obs_empty["degraded"] is False

        # 3. DEGRADED vector branch returns status="DEGRADED" + surviving FTS memories.
        deg_gw = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,
            audit_service=audit,
            task_state=task_store,
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            deg_gw,
            engine,
            retriever=HybridMemoryRetriever.from_store(
                db_pools, store=store, embedding_adapter=_FailingQueryAdapter()
            ),
            actor="test:m6_4_s2_deg",
        )
        out_deg, reqs_deg = _run_tool_call(
            gw=deg_gw,
            tool_id=MEMORY_SEARCH_ID,
            arguments={"query": "PostgreSQL hybrid memory retrieval tuning"},
        )
        assert out_deg.status == TaskStatus.COMPLETED
        obs_deg = json.loads(next(m for m in reqs_deg[1].messages if m.role == ModelRole.TOOL).content)
        assert obs_deg["status"] == "DEGRADED"
        assert obs_deg["degraded"] is True
        assert obs_deg["degraded_branches"] == ["vector"]
        assert obs_deg["returned_count"] >= 1

        # 4. MOD-10 OpenFGA outage -> retries then explicit AUTHZ_UNAVAILABLE (NEVER EMPTY!).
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
            embedding_adapter=stub_embed,
        )
        fc_gw = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,  # Gate 3 passes; MOD-10 authz fails closed!
            audit_service=audit,
            task_state=task_store,
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            fc_gw,
            engine,
            retriever=HybridMemoryRetriever.from_store(
                db_pools, store=broken_store, embedding_adapter=stub_embed
            ),
            actor="test:m6_4_s2_fc",
        )
        out_fc, reqs_fc = _run_tool_call(
            gw=fc_gw,
            tool_id=MEMORY_SEARCH_ID,
            arguments={"query": "PostgreSQL"},
            task_budget=TaskBudget(max_steps=4, max_tokens=4000, max_execution_seconds=30.0, max_safe_tool_retries=1),
        )
        assert out_fc.status == TaskStatus.COMPLETED
        obs_fc = json.loads(next(m for m in reqs_fc[1].messages if m.role == ModelRole.TOOL).content)
        assert obs_fc["status"] == "AUTHZ_UNAVAILABLE"
        assert obs_fc["error_code"] == "MEMORY_AUTHZ_UNAVAILABLE"
        assert obs_fc["memories_checked"] is False
        assert obs_fc["retry_exhausted"] is True

        # 5. Explicit MOD-10 denial -> structured AUTHZ_DENIED preserving error_code.
        class _DenyingBranch:
            def retrieve_authorized(self, **kwargs):
                del kwargs
                raise MemoryAuthorizationError("reader denied")

        deny_gw = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,
            audit_service=audit,
            task_state=task_store,
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            deny_gw,
            engine,
            retriever=HybridMemoryRetriever(fts_branch=_DenyingBranch()),
            actor="test:m6_4_s2_deny",
        )
        out_deny, reqs_deny = _run_tool_call(
            gw=deny_gw,
            tool_id=MEMORY_SEARCH_ID,
            arguments={"query": "PostgreSQL"},
        )
        assert out_deny.status == TaskStatus.COMPLETED
        obs_deny = json.loads(next(m for m in reqs_deny[1].messages if m.role == ModelRole.TOOL).content)
        assert obs_deny["status"] == "AUTHZ_DENIED"
        assert obs_deny["error_code"] == "MEMORY_AUTHZ_DENIED"
        assert obs_deny["memories_checked"] is False

        # 6. MOD-08 Gate 3 OpenFGA outage halts execution fail-closed (AUTHORIZATION_UNAVAILABLE).
        down_gw = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=broken_authz,
            audit_service=audit,
            task_state=task_store,
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(tool_registry, down_gw, engine, actor="test:m6_4_s2_down")
        # Keep discovery healthy so we explicitly test MOD-08 Gate 3 outage inside _execute_tool_node!
        out_gate3, _ = _run_tool_call(
            gw=down_gw,
            tool_id=MEMORY_SEARCH_ID,
            arguments={"query": "PostgreSQL"},
        )
        assert out_gate3.status == TaskStatus.FAILED
        assert out_gate3.error_code == "AUTHORIZATION_UNAVAILABLE"

        # 7. Hallucinated call to deferred memory.forget / memory.remember is blocked before MOD-08
        # and NEVER mutates MOD-03 task state behind LangGraph's back!
        for deferred_tool, deferred_args in (
            (MEMORY_FORGET_ID, {"query": "PostgreSQL"}),
            (MEMORY_REMEMBER_ID, {"content": "Should not write via deferred runtime tool"}),
        ):
            out_def, reqs_def = _run_tool_call(
                gw=gateway,
                tool_id=deferred_tool,
                arguments=deferred_args,
            )
            assert out_def.status == TaskStatus.COMPLETED
            obs_def = json.loads(next(m for m in reqs_def[1].messages if m.role == ModelRole.TOOL).content)
            assert obs_def["error_code"] == "MEMORY_WRITE_TOOL_DEFERRED"
            with db_pools.app_connection() as conn:
                intr_cnt = conn.execute(
                    "SELECT COUNT(*) AS c FROM orbi_app.interaction_requests WHERE task_id = %s",
                    (out_def.task_id,),
                ).fetchone()["c"]
            assert intr_cnt == 0  # Zero behind-the-back MOD-03 suspension mutations!

        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_4_stage2_household_privacy_tombstone_and_quarantine_in_agent_runtime(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify Bob's AgentRuntime turn sees ONLY shared active memories (zero private, tombstoned, or quarantined leakage)."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="m64s2priv",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    instance_id = f"inst-m64s2p-{uuid4().hex[:6]}"
    agent_id = f"agent-m64s2p-{uuid4().hex[:6]}"

    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m64s2-priv-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_4_s2")

    task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m6-4-s2-hmac",
    )
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        audit_service=audit,
        task_state=task_store,
        allow_sensitive_tool_execution=False,
    )
    stub_embed = StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=stub_embed,
    )
    engine = MemoryResolutionEngine(db_pools, store=store, authz_service=authz, audit_service=audit)
    register_memory_tools(tool_registry, gateway, engine, actor="test:m6_4_s2")

    try:
        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_id,
                display_name="Household Assistant",
                role_description="Respects household privacy boundaries",
                agent_kind=AgentKind.MANAGER,
                configured_tool_ids=(MEMORY_SEARCH_ID,),
            )
        )
        res_alice = _grant_agent_tools(
            authz,
            tenant_id=tenant_id,
            user_id=uid_alice,
            agent_id=agent_id,
            instance_id=instance_id,
            tool_ids=(MEMORY_SEARCH_ID,),
            is_admin=True,
        )
        res_bob = _grant_agent_tools(
            authz,
            tenant_id=tenant_id,
            user_id=uid_bob,
            agent_id=agent_id,
            instance_id=instance_id,
            tool_ids=(MEMORY_SEARCH_ID,),
            is_admin=False,
        )

        ctx_alice = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_alice,
            actor_principal=format_ref("user", uid_alice),
        )
        m_priv = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Alice private code",
            content="Alice private vault key zeta-8822.",
        )
        m_shared = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Shared garage code",
            content="Shared household garage door code zeta-8822-shared.",
        )
        m_tombstoned = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Old alarm code",
            content="Deprecated alarm code zeta-8822-deleted.",
        )
        store.mark_memory_pending_deletion(
            auth_ctx=ctx_alice,
            memory_unit_id=m_tombstoned.memory_unit_id,
        )
        q_res = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Quarantined rumor",
                content="Unverified rumor about code zeta-8822-quarantined.",
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.35,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        store.reconcile_pending_embeddings(tenant_id=tenant_id, batch_size=20)

        def _bob_search(req: ModelGenerateRequest, n: int) -> ModelGenerateResponse:
            if n == 1:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-bob-1",
                            tool_id=MEMORY_SEARCH_ID,
                            arguments={"query": "zeta-8822"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
                )
            return ModelGenerateResponse(
                content="Garage code checked.",
                usage=TokenUsage(prompt_tokens=30, completion_tokens=10, total_tokens=40),
            )

        # 1. Bob searches on his own resource -> ONLY m_shared enters model context.
        model_bob = _RecordingScriptedModel(_bob_search)
        rt_bob = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=discovery,
            gateway=gateway,
            model_adapter=model_bob,
            audit_service=audit,
            instance_id=instance_id,
        )
        task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=uid_bob,
            agent_id=agent_id,
            title="Bob garage lookup",
            input_payload={
                "goal": "What is our garage code?",
                "tool_target_resources": {MEMORY_SEARCH_ID: res_bob},
            },
            enqueue=True,
        )
        out_bob = rt_bob.poll_and_run_once(worker_id="w-s2-bob")
        assert out_bob is not None and out_bob.status == TaskStatus.COMPLETED
        bob_obs = json.loads(
            next(m for m in model_bob.requests[1].messages if m.role == ModelRole.TOOL).content
        )
        assert bob_obs["status"] == "OK"
        assert [m["memory_unit_id"] for m in bob_obs["memories"]] == [str(m_shared.memory_unit_id)]
        assert str(m_priv.memory_unit_id) not in model_bob.requests[1].messages[-1].content
        assert "deleted" not in model_bob.requests[1].messages[-1].content
        assert "quarantined" not in model_bob.requests[1].messages[-1].content

        # 2. Bob targeting Alice's resource handle -> MOD-08 Gate 3 denies -> structured AUTHZ_DENIED (never EMPTY!).
        model_hijack = _RecordingScriptedModel(_bob_search)
        rt_hijack = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=discovery,
            gateway=gateway,
            model_adapter=model_hijack,
            audit_service=audit,
            instance_id=instance_id,
        )
        task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=uid_bob,
            agent_id=agent_id,
            title="Bob cross-resource attempt",
            input_payload={
                "goal": "Check Alice's vault code",
                "tool_target_resources": {MEMORY_SEARCH_ID: res_alice},
            },
            enqueue=True,
        )
        out_hijack = rt_hijack.poll_and_run_once(worker_id="w-s2-hijack")
        assert out_hijack is not None and out_hijack.status == TaskStatus.COMPLETED
        hijack_obs = json.loads(
            next(m for m in model_hijack.requests[1].messages if m.role == ModelRole.TOOL).content
        )
        assert hijack_obs["status"] == "AUTHZ_DENIED"
        assert hijack_obs["memories_checked"] is False
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)
