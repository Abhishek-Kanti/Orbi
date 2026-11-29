"""M6.3 Stage 6 tests: hybrid `memory.search` tool integration via MOD-07 & MOD-08."""

from __future__ import annotations

import socket
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import ChannelBindingRepository, bootstrap_initial_owner
from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager
from orbi.modules.mod06_agent_registry import AgentRegistry
from orbi.modules.mod07_tool_registry import ResourceRelation, SensitivityTier, ToolRegistry
from orbi.modules.mod08_gateway import (
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
    ReceiptStatus,
    SafeRetryableToolError,
    TerminalToolError,
    ToolCallIntent,
    ToolExecutionGateway,
)
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchResult,
    EmbeddingSpaceIdentity,
    EmbeddingUnavailableError,
    GraphEdgeInput,
    GraphEntityAssertionInput,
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
    authz.register_entity_tuples(writes=writes, actor="test:m6_3_s6")
    return mem_res


def _build_stack(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    *,
    store_name: str,
    embedding_adapter=None,
    retriever: HybridMemoryRetriever | None = None,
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
    authz.bootstrap(actor="test:m6_3_s6")

    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m6-3-s6-test-hmac",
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
    adapter = embedding_adapter if embedding_adapter is not None else StubEmbeddingAdapter()
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=adapter,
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
        retriever=retriever,
        task_manager=task_manager,
        actor="test:m6_3_s6",
    )
    return {
        "audit": audit,
        "fga_client": fga_client,
        "authz": authz,
        "task_manager": task_manager,
        "tool_registry": tool_registry,
        "gateway": gateway,
        "store": store,
        "engine": engine,
        "embedding_adapter": adapter,
    }


def _claim_task(
    task_manager: TaskManager,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    worker_id: str = "worker-m6-3-s6",
):
    task = task_manager.create_task(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        agent_id=agent_id,
        title="M6.3 Stage 6 Task",
        input_payload={"reply_channel": "telegram", "reply_chat_id": "tg-chat-s6"},
        enqueue=True,
    )
    claimed = task_manager.claim_next_task(worker_id=worker_id)
    assert claimed is not None
    assert claimed.task.task_id == task.task_id
    return claimed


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
        raise EmbeddingUnavailableError("simulated embedding provider outage")


def test_m6_3_stage6_mod07_contract_compat_and_live_agent_isolation(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify MOD-07 v1.1.0 registration, v1.0.0 contract compatibility, filter-only search, and live Telegram agent isolation."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s6c", users=[(uid_a, "alice", "OWNER")])
    agent_id = f"agent-s6c-{uuid4().hex[:6]}"
    instance_id = f"inst-s6c-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m63s6-c-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    tool_registry: ToolRegistry = stack["tool_registry"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    fga_client: OpenFGAClient = stack["fga_client"]  # type: ignore[assignment]

    try:
        res_a = _grant_memory_tool_access(
            authz, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id, instance_id=instance_id
        )

        # 1. MOD-07 contract metadata (backwards-compatible additive v1.1.0).
        search_def = tool_registry.get_tool_definition(MEMORY_SEARCH_ID)
        assert search_def is not None
        assert search_def.tool_version == "1.1.0"
        assert search_def.sensitivity_tier == SensitivityTier.READ_ONLY
        assert search_def.required_resource_relation == ResourceRelation.READER
        for legacy_in in (
            "query",
            "subject_entity_ids",
            "visibility_scope",
            "temporal_mode",
            "as_of",
            "valid_from",
            "valid_to",
            "limit",
        ):
            assert legacy_in in search_def.input_schema["properties"]
        assert "as_of_recorded_ts" in search_def.input_schema["properties"]
        for legacy_out in ("temporal_mode", "count", "failed_closed", "reason", "memories"):
            assert legacy_out in search_def.output_schema["required"]

        # 2. Default live Telegram owner bootstrap MUST NOT activate memory.* tools yet (reserved for M6.4).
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

        # 3. Filter-only search (no free-text query, only subject_entity_ids) works via MOD-08.
        claimed = _claim_task(task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id)
        rem = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-rem-filter-only",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "summary": "Passport renewal note",
                    "content": "Passport expires in November 2029.",
                    "subject_entity_ids": ["doc:passport"],
                },
            )
        )
        mem_id = rem.output["memory_unit_id"]

        filt_search = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-search-filter-only",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_a,
                arguments={"subject_entity_ids": ["doc:passport"]},
            )
        )
        assert filt_search.tool_version == "1.1.0"
        assert filt_search.output["count"] == 1
        assert filt_search.output["memories"][0]["memory_unit_id"] == mem_id
        assert filt_search.output["temporal_mode"] == "CURRENT"

        # 4. Invalid RANGE (missing valid_from/valid_to) fails cleanly with TerminalToolError.
        with pytest.raises(TerminalToolError) as exc_info:
            gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_id,
                    actor_user_id=uid_a,
                    agent_id=agent_id,
                    instance_id=instance_id,
                    task_id=claimed.task.task_id,
                    execution_id=claimed.task.execution_id,
                    logical_step_id="step-search-bad-range",
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_a,
                    arguments={"temporal_mode": "RANGE"},
                )
            )
        assert exc_info.value.error_code == "INVALID_TEMPORAL_RANGE"
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage6_four_branch_hybrid_search_via_mod08_and_audit(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify all 4 retrieval branches, selective activation, provenance, replay, and MOD-15 audit via MOD-08."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s6h", users=[(uid_a, "alice", "OWNER")])
    agent_id = f"agent-s6h-{uuid4().hex[:6]}"
    instance_id = f"inst-s6h-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m63s6-h-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    fga_client: OpenFGAClient = stack["fga_client"]  # type: ignore[assignment]

    try:
        res_a = _grant_memory_tool_access(
            authz, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id, instance_id=instance_id
        )
        claimed = _claim_task(task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id)

        # Write 2-hop graph + temporal memories and an exact-identifier memory through MOD-08 memory.remember.
        r1 = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-rem-priya",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "summary": "Priya contractor recommendation",
                    "content": "In May 2023 Priya recommended Ramesh for kitchen plumbing work.",
                    "valid_from": "2023-05-01T00:00:00+00:00",
                    "source_provenance": "telegram:msg-101",
                    "graph_entities": [
                        {"entity_id": "person:priya", "entity_type": "person", "canonical_key": "priya", "label": "Priya"},
                        {"entity_id": "person:ramesh", "entity_type": "person", "canonical_key": "ramesh", "label": "Ramesh"},
                    ],
                    "graph_edges": [
                        {"from_entity_id": "person:priya", "predicate": "recommended", "to_entity_id": "person:ramesh"},
                    ],
                },
            )
        )
        r2 = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-rem-ramesh",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "summary": "Kitchen sink repair",
                    "content": "Ramesh fixed the leaking kitchen plumbing sink in May 2023.",
                    "valid_from": "2023-05-05T00:00:00+00:00",
                    "source_provenance": "telegram:msg-102",
                    "graph_entities": [
                        {"entity_id": "person:ramesh", "entity_type": "person", "canonical_key": "ramesh", "label": "Ramesh"},
                        {"entity_id": "item:kitchen_sink", "entity_type": "item", "canonical_key": "kitchen_sink", "label": "Kitchen Sink"},
                    ],
                    "graph_edges": [
                        {"from_entity_id": "person:ramesh", "predicate": "fixed", "to_entity_id": "item:kitchen_sink"},
                    ],
                },
            )
        )
        r3 = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-rem-ocid",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_REMEMBER_ID,
                tool_version="1.0.0",
                target_resource=res_a,
                arguments={
                    "summary": "Primary OCI VM",
                    "content": "Production compute node ocid1.instance.oc1.hyd.xyz987 runs Orbi.",
                    "source_provenance": "user:direct",
                },
            )
        )
        m_priya_id = r1.output["memory_unit_id"]
        m_ramesh_id = r2.output["memory_unit_id"]
        m_ocid_id = r3.output["memory_unit_id"]
        store.reconcile_pending_embeddings(tenant_id=tenant_id, batch_size=20)

        # 1. All 4 branches activated via natural-language relational + historical query.
        s_4branch = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-search-4branch",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_a,
                arguments={
                    "query": "Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
                    "limit": 10,
                },
            )
        )
        assert s_4branch.status == ReceiptStatus.CONFIRMED_SUCCESS
        assert s_4branch.tool_version == "1.1.0"
        out = s_4branch.output
        assert out["failed_closed"] is False
        assert out["degraded"] is False
        assert out["temporal_mode"] == "HISTORICAL"
        assert out["activated_branches"] == ["fts", "vector", "graph", "temporal"]
        assert out["reranker"] == "noop"
        ids_found = [m["memory_unit_id"] for m in out["memories"]]
        assert m_priya_id in ids_found
        assert m_ramesh_id in ids_found
        ramesh_item = next(m for m in out["memories"] if m["memory_unit_id"] == m_ramesh_id)
        assert ramesh_item["score"] > 0.0
        assert ramesh_item["rank"] >= 1
        assert "graph" in ramesh_item["contributing_branches"]
        assert ramesh_item["source_provenance"] == "telegram:msg-102"
        assert out["graph_context"] is not None
        assert any(len(p["predicates"]) == 2 for p in out["graph_context"]["paths"])

        # Replay of identical logical_step_id hits MOD-08 receipt cache cleanly.
        s_replay = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-search-4branch",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_a,
                arguments={
                    "query": "Which contractor fixed the kitchen plumbing we discussed with Priya in 2023?",
                    "limit": 10,
                },
            )
        )
        assert s_replay.replayed_from_receipt is True
        assert s_replay.output == out

        # 2. Exact identifier query skips Temporal and Graph branches selectively.
        s_ocid = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_id,
                actor_user_id=uid_a,
                agent_id=agent_id,
                instance_id=instance_id,
                task_id=claimed.task.task_id,
                execution_id=claimed.task.execution_id,
                logical_step_id="step-search-ocid",
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_a,
                arguments={"query": "ocid1.instance.oc1.hyd.xyz987"},
            )
        )
        assert s_ocid.output["activated_branches"] == ["fts", "vector"]
        assert s_ocid.output["memories"][0]["memory_unit_id"] == m_ocid_id
        assert s_ocid.output["graph_context"] is None

        # 3. Verify MOD-15 audit events recorded for tool execution & replay (zero raw secret leakage).
        with db_pools.app_connection() as conn:
            audit_rows = conn.execute(
                """
                SELECT event_type, outcome
                FROM orbi_app.audit_events
                WHERE tenant_id = %s
                  AND event_type IN ('TOOL_EXECUTED', 'TOOL_REPLAYED_FROM_RECEIPT')
                """,
                (tenant_id,),
            ).fetchall()
        event_types = {r["event_type"] for r in audit_rows}
        assert "TOOL_EXECUTED" in event_types
        assert "TOOL_REPLAYED_FROM_RECEIPT" in event_types
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage6_explicit_current_historical_range_and_as_of_recorded_ts(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify CURRENT, HISTORICAL, RANGE, and as_of_recorded_ts via explicit `memory.search` tool parameters."""
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="m63s6t", users=[(uid_a, "alice", "OWNER")])
    agent_id = f"agent-s6t-{uuid4().hex[:6]}"
    instance_id = f"inst-s6t-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m63s6-t-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    fga_client: OpenFGAClient = stack["fga_client"]  # type: ignore[assignment]

    ctx_a = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=uid_a,
        actor_principal=format_ref("user", uid_a),
    )

    try:
        res_a = _grant_memory_tool_access(
            authz, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id, instance_id=instance_id
        )
        claimed = _claim_task(task_manager, tenant_id=tenant_id, user_id=uid_a, agent_id=agent_id)

        # Build employment timeline: AlphaCorp (2022) -> REFINE -> SUPERSEDE_SUCCESSION BetaSystems (2024-12-01).
        t_alpha = datetime(2022, 1, 1, tzinfo=timezone.utc)
        t_beta = datetime(2024, 12, 1, tzinfo=timezone.utc)
        r_a1 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                summary="Employer AlphaCorp",
                content="Alice worked at AlphaCorp as software engineer",
                subject_entity_ids=("person:alice",),
                valid_from=t_alpha,
            ),
        )
        assert r_a1.memory_unit is not None
        r_a2 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                summary="Employer AlphaCorp refined",
                content="Alice worked at AlphaCorp as staff platform engineer",
                subject_entity_ids=("person:alice",),
                valid_from=t_alpha,
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=r_a1.memory_unit.memory_unit_id,
            ),
        )
        assert r_a2.memory_unit is not None
        r_b = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                summary="Employer BetaSystems",
                content="Alice works at BetaSystems as principal engineer",
                subject_entity_ids=("person:alice",),
                valid_from=t_beta,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=r_a2.memory_unit.memory_unit_id,
            ),
        )
        assert r_b.memory_unit is not None
        id_a2 = str(r_a2.memory_unit.memory_unit_id)
        id_b = str(r_b.memory_unit.memory_unit_id)

        # Build corrected 2023 city fact for as_of_recorded_ts verification.
        r_err = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                summary="2023 city",
                content="Alice lived in Mumbai during 2023",
                subject_entity_ids=("city:alice_2023",),
                valid_from=datetime(2023, 1, 1, tzinfo=timezone.utc),
            ),
        )
        assert r_err.memory_unit is not None
        as_of_before_corr = r_err.memory_unit.recorded_from + timedelta(milliseconds=5)
        r_corr = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                summary="2023 city corrected",
                content="Alice actually lived in Hyderabad during 2023",
                subject_entity_ids=("city:alice_2023",),
                valid_from=datetime(2023, 1, 1, tzinfo=timezone.utc),
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_memory_unit_id=r_err.memory_unit.memory_unit_id,
            ),
        )
        assert r_corr.memory_unit is not None
        id_err = str(r_err.memory_unit.memory_unit_id)
        id_corr = str(r_corr.memory_unit.memory_unit_id)
        store.reconcile_pending_embeddings(tenant_id=tenant_id, batch_size=20)

        def _call(step_id: str, args: dict):
            return gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_id,
                    actor_user_id=uid_a,
                    agent_id=agent_id,
                    instance_id=instance_id,
                    task_id=claimed.task.task_id,
                    execution_id=claimed.task.execution_id,
                    logical_step_id=step_id,
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_a,
                    arguments=args,
                )
            )

        # CURRENT -> only BetaSystems
        s_curr = _call(
            "step-t-curr",
            {"query": "engineer", "subject_entity_ids": ["person:alice"], "temporal_mode": "CURRENT"},
        )
        assert [m["memory_unit_id"] for m in s_curr.output["memories"]] == [id_b]

        # HISTORICAL 2023 -> only refined AlphaCorp (not retired draft, not BetaSystems)
        s_hist = _call(
            "step-t-hist",
            {
                "query": "engineer",
                "subject_entity_ids": ["person:alice"],
                "temporal_mode": "HISTORICAL",
                "as_of": "2023-06-15T00:00:00+00:00",
            },
        )
        assert s_hist.output["temporal_mode"] == "HISTORICAL"
        assert [m["memory_unit_id"] for m in s_hist.output["memories"]] == [id_a2]

        # RANGE [Nov 2024, Feb 2025) -> BOTH AlphaCorp and BetaSystems
        s_rng = _call(
            "step-t-range",
            {
                "query": "engineer",
                "subject_entity_ids": ["person:alice"],
                "temporal_mode": "RANGE",
                "valid_from": "2024-11-01T00:00:00+00:00",
                "valid_to": "2025-02-01T00:00:00+00:00",
            },
        )
        assert s_rng.output["temporal_mode"] == "RANGE"
        assert {m["memory_unit_id"] for m in s_rng.output["memories"]} == {id_a2, id_b}

        # System-time snapshot: current belief -> Hyderabad; as_of_recorded_ts before correction -> Mumbai
        s_corr_now = _call(
            "step-t-corr-now",
            {
                "query": "lived 2023",
                "subject_entity_ids": ["city:alice_2023"],
                "temporal_mode": "HISTORICAL",
                "as_of": "2023-06-01T00:00:00+00:00",
            },
        )
        assert [m["memory_unit_id"] for m in s_corr_now.output["memories"]] == [id_corr]

        s_corr_asof = _call(
            "step-t-corr-asof",
            {
                "query": "lived 2023",
                "subject_entity_ids": ["city:alice_2023"],
                "temporal_mode": "HISTORICAL",
                "as_of": "2023-06-01T00:00:00+00:00",
                "as_of_recorded_ts": as_of_before_corr.isoformat(),
            },
        )
        assert [m["memory_unit_id"] for m in s_corr_asof.output["memories"]] == [id_err]
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage6_isolation_tombstones_quarantine_degradation_and_fail_closed_authz(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify tenant/actor isolation, tombstone & quarantine exclusion, vector degradation, and fail-closed authz errors."""
    uid_alice = uuid4()
    uid_bob = uuid4()
    uid_outsider = uuid4()
    tenant_a = _seed_household(
        db_pools,
        slug_prefix="m63s6p1",
        users=[(uid_alice, "alice", "OWNER"), (uid_bob, "bob", "MEMBER")],
    )
    tenant_b = _seed_household(
        db_pools,
        slug_prefix="m63s6p2",
        users=[(uid_outsider, "outsider", "OWNER")],
    )
    agent_id = f"agent-s6p-{uuid4().hex[:6]}"
    instance_a = f"inst-s6pa-{uuid4().hex[:6]}"
    instance_b = f"inst-s6pb-{uuid4().hex[:6]}"
    stack = _build_stack(db_pools, m0_settings, store_name=f"orbi-m63s6-p-{uuid4().hex[:8]}")
    authz: AuthorizationService = stack["authz"]  # type: ignore[assignment]
    gateway: ToolExecutionGateway = stack["gateway"]  # type: ignore[assignment]
    task_manager: TaskManager = stack["task_manager"]  # type: ignore[assignment]
    store: MemoryFoundationStore = stack["store"]  # type: ignore[assignment]
    engine: MemoryResolutionEngine = stack["engine"]  # type: ignore[assignment]
    tool_registry: ToolRegistry = stack["tool_registry"]  # type: ignore[assignment]
    audit: AuditService = stack["audit"]  # type: ignore[assignment]
    fga_client: OpenFGAClient = stack["fga_client"]  # type: ignore[assignment]

    try:
        res_alice = _grant_memory_tool_access(
            authz, tenant_id=tenant_a, user_id=uid_alice, agent_id=agent_id, instance_id=instance_a, is_admin=True
        )
        res_bob = _grant_memory_tool_access(
            authz, tenant_id=tenant_a, user_id=uid_bob, agent_id=agent_id, instance_id=instance_a, is_admin=False
        )
        res_outsider = _grant_memory_tool_access(
            authz, tenant_id=tenant_b, user_id=uid_outsider, agent_id=agent_id, instance_id=instance_b, is_admin=True
        )

        ctx_alice = MemoryAuthContext(
            tenant_id=tenant_a,
            actor_user_id=uid_alice,
            actor_principal=format_ref("user", uid_alice),
        )
        m_private = store.create_memory_unit(
            tenant_id=tenant_a,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Alice private medical note",
            content="Alice private allergy medication schedule delta-441.",
        )
        m_shared = store.create_memory_unit(
            tenant_id=tenant_a,
            created_by_user_id=uid_alice,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Household WiFi password",
            content="Household guest WiFi password is delta-441-guest.",
        )
        # Quarantined candidate MUST NEVER surface.
        q_res = engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Quarantined WiFi rumor",
                content="Unverified rumor about WiFi password delta-441-rumor.",
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.35,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        store.reconcile_pending_embeddings(tenant_id=tenant_a, batch_size=20)

        claimed_alice = _claim_task(task_manager, tenant_id=tenant_a, user_id=uid_alice, agent_id=agent_id, worker_id="w-a")
        claimed_bob = _claim_task(task_manager, tenant_id=tenant_a, user_id=uid_bob, agent_id=agent_id, worker_id="w-b")
        claimed_out = _claim_task(task_manager, tenant_id=tenant_b, user_id=uid_outsider, agent_id=agent_id, worker_id="w-o")

        # 1. Household isolation: Bob sees ONLY shared memory, NEVER Alice's private memory or quarantined rumor.
        bob_search = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_a,
                actor_user_id=uid_bob,
                agent_id=agent_id,
                instance_id=instance_a,
                task_id=claimed_bob.task.task_id,
                execution_id=claimed_bob.task.execution_id,
                logical_step_id="step-bob-iso",
                worker_id=claimed_bob.worker_id,
                claim_epoch=claimed_bob.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_bob,
                arguments={"query": "delta-441"},
            )
        )
        assert [m["memory_unit_id"] for m in bob_search.output["memories"]] == [str(m_shared.memory_unit_id)]

        # Bob attempting to access Alice's memory resource handle is blocked at MOD-08 Gate 3.
        with pytest.raises(AuthorizationDeniedError):
            gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_a,
                    actor_user_id=uid_bob,
                    agent_id=agent_id,
                    instance_id=instance_a,
                    task_id=claimed_bob.task.task_id,
                    execution_id=claimed_bob.task.execution_id,
                    logical_step_id="step-bob-hijack",
                    worker_id=claimed_bob.worker_id,
                    claim_epoch=claimed_bob.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_alice,
                    arguments={"query": "delta-441"},
                )
            )

        # Cross-tenant isolation: outsider in tenant_b sees ZERO memories from tenant_a.
        out_search = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_b,
                actor_user_id=uid_outsider,
                agent_id=agent_id,
                instance_id=instance_b,
                task_id=claimed_out.task.task_id,
                execution_id=claimed_out.task.execution_id,
                logical_step_id="step-outsider-iso",
                worker_id=claimed_out.worker_id,
                claim_epoch=claimed_out.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_outsider,
                arguments={"query": "delta-441"},
            )
        )
        assert out_search.output["count"] == 0

        # 2. Tombstoned memory is excluded immediately before cleanup completes.
        store.mark_memory_pending_deletion(auth_ctx=ctx_alice, memory_unit_id=m_private.memory_unit_id)
        alice_post_del = gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_a,
                actor_user_id=uid_alice,
                agent_id=agent_id,
                instance_id=instance_a,
                task_id=claimed_alice.task.task_id,
                execution_id=claimed_alice.task.execution_id,
                logical_step_id="step-alice-post-tombstone",
                worker_id=claimed_alice.worker_id,
                claim_epoch=claimed_alice.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_alice,
                arguments={"query": "delta-441"},
            )
        )
        assert [m["memory_unit_id"] for m in alice_post_del.output["memories"]] == [str(m_shared.memory_unit_id)]

        # 3. Embedding provider degradation preserves FTS search through memory.search (NOT failed closed).
        deg_gateway = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,
            audit_service=audit,
            task_state=PostgresTaskStateStore(db_pools),
            allow_sensitive_tool_execution=False,
        )
        deg_retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=_FailingQueryAdapter(),
        )
        register_memory_tools(
            tool_registry,
            deg_gateway,
            engine,
            retriever=deg_retriever,
            task_manager=task_manager,
            actor="test:m6_3_s6_deg",
        )
        deg_res = deg_gateway.execute_tool_intent(
            ToolCallIntent(
                tenant_id=tenant_a,
                actor_user_id=uid_bob,
                agent_id=agent_id,
                instance_id=instance_a,
                task_id=claimed_bob.task.task_id,
                execution_id=claimed_bob.task.execution_id,
                logical_step_id="step-bob-vec-degraded",
                worker_id=claimed_bob.worker_id,
                claim_epoch=claimed_bob.claim_epoch,
                tool_id=MEMORY_SEARCH_ID,
                target_resource=res_bob,
                arguments={"query": "delta-441-guest"},
            )
        )
        assert deg_res.output["failed_closed"] is False
        assert deg_res.output["degraded"] is True
        assert deg_res.output["degraded_branches"] == ["vector"]
        assert [m["memory_unit_id"] for m in deg_res.output["memories"]] == [str(m_shared.memory_unit_id)]

        # 4a. MOD-10 fail-closed authorization (OpenFGA outage during retrieval) MUST raise SafeRetryableToolError,
        # NEVER returning a misleading empty search result (count=0, memories=[]).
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
            embedding_adapter=StubEmbeddingAdapter(),
        )
        broken_retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=broken_store,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        fc_gateway = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,  # Gate 3 passes; MOD-10 branch authz fails closed!
            audit_service=audit,
            task_state=PostgresTaskStateStore(db_pools),
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            fc_gateway,
            engine,
            retriever=broken_retriever,
            task_manager=task_manager,
            actor="test:m6_3_s6_fc",
        )
        with pytest.raises(SafeRetryableToolError) as fc_exc:
            fc_gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_a,
                    actor_user_id=uid_bob,
                    agent_id=agent_id,
                    instance_id=instance_a,
                    task_id=claimed_bob.task.task_id,
                    execution_id=claimed_bob.task.execution_id,
                    logical_step_id="step-bob-mod10-outage",
                    worker_id=claimed_bob.worker_id,
                    claim_epoch=claimed_bob.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_bob,
                    arguments={"query": "delta-441-guest"},
                )
            )
        assert fc_exc.value.error_code == "MEMORY_AUTHZ_UNAVAILABLE"

        # 4b. Explicit MOD-10 MemoryAuthorizationError raises TerminalToolError (NEVER empty search).
        class _DenyingBranch:
            def retrieve_authorized(self, **kwargs):
                del kwargs
                raise MemoryAuthorizationError("explicit deny")

        deny_retriever = HybridMemoryRetriever(fts_branch=_DenyingBranch())
        deny_gateway = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,
            audit_service=audit,
            task_state=PostgresTaskStateStore(db_pools),
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            deny_gateway,
            engine,
            retriever=deny_retriever,
            task_manager=task_manager,
            actor="test:m6_3_s6_deny",
        )
        with pytest.raises(TerminalToolError) as deny_exc:
            deny_gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_a,
                    actor_user_id=uid_bob,
                    agent_id=agent_id,
                    instance_id=instance_a,
                    task_id=claimed_bob.task.task_id,
                    execution_id=claimed_bob.task.execution_id,
                    logical_step_id="step-bob-mod10-deny",
                    worker_id=claimed_bob.worker_id,
                    claim_epoch=claimed_bob.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_bob,
                    arguments={"query": "delta-441-guest"},
                )
            )
        assert deny_exc.value.error_code == "MEMORY_AUTHZ_DENIED"

        # 4c. Full OpenFGA outage at MOD-08 Gate 3 raises AuthorizationUnavailableError before adapter runs.
        down_gateway = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=broken_authz,
            audit_service=audit,
            task_state=PostgresTaskStateStore(db_pools),
            allow_sensitive_tool_execution=False,
        )
        register_memory_tools(
            tool_registry,
            down_gateway,
            engine,
            task_manager=task_manager,
            actor="test:m6_3_s6_down",
        )
        with pytest.raises(AuthorizationUnavailableError):
            down_gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tenant_a,
                    actor_user_id=uid_bob,
                    agent_id=agent_id,
                    instance_id=instance_a,
                    task_id=claimed_bob.task.task_id,
                    execution_id=claimed_bob.task.execution_id,
                    logical_step_id="step-bob-gate3-outage",
                    worker_id=claimed_bob.worker_id,
                    claim_epoch=claimed_bob.claim_epoch,
                    tool_id=MEMORY_SEARCH_ID,
                    target_resource=res_bob,
                    arguments={"query": "delta-441-guest"},
                )
            )
        broken_client.close()
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_a)
        _cleanup_tenant(db_pools, tenant_b)
