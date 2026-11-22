"""M6.4 Stage 4: End-to-end multi-turn Telegram, bidirectional privacy, graph isolation, and disabled-mode verification."""

from __future__ import annotations

import asyncio
import json
import socket
from datetime import datetime, timezone
from uuid import UUID, uuid4

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import (
    BindingStatus,
    IngressOutcome,
    provision_user_memory_search_access,
)
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    PromptLoader,
    TokenUsage,
)
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    TrustTier,
    VisibilityScope,
)
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    default_memory_resource_for_user,
)


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


class _FakeTelegramSender:
    channel_name = "telegram"

    def __init__(self) -> None:
        self.sent_messages: list[dict] = []

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        mid = f"tg-s4-{len(self.sent_messages) + 1}"
        self.sent_messages.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_to_message_id": reply_to_message_id,
                "message_id": mid,
            }
        )
        return mid


class _ScriptedModel:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.requests: list[ModelGenerateRequest] = []

    @property
    def provider_name(self) -> str:
        return "stub"

    @property
    def model_name(self) -> str:
        return "stub-m64-s4"

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        return self._handler(request, len(self.requests))


def _isolated_settings(
    base: OrbiSettings,
    *,
    suffix: str,
    tg_owner_id: int,
    memory_tools_enabled: bool,
    enable_background_workers: bool = False,
    memory_context_max_results: int = 5,
    memory_context_max_chars: int = 3000,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        database_url=base.database_url,
        openfga_api_url=base.openfga_api_url,
        openfga_store_name=f"m64s4-{suffix}",
        openfga_timeout_seconds=base.openfga_timeout_seconds,
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"oci-m64s4-{suffix}",
        default_agent_id=f"orbi_m64s4_{suffix}",
        owner_tenant_slug=f"m64s4-tenant-{suffix}",
        owner_user_handle=f"m64s4-owner-{suffix}",
        owner_display_name="M64S4 Owner",
        telegram_enabled=False,
        telegram_owner_user_id=tg_owner_id,
        memory_tools_enabled=memory_tools_enabled,
        memory_context_max_results=memory_context_max_results,
        memory_context_max_chars=memory_context_max_chars,
        memory_context_max_approx_tokens=max(64, memory_context_max_chars // 4),
        enable_background_workers=enable_background_workers,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.2,
        delivery_max_attempts=3,
        allow_sensitive_tool_approvals=False,
    )


def _private_tg_update(*, update_id: int, tg_user_id: int, text: str, message_id: int = 10) -> dict:
    return {
        "update_id": update_id,
        "message": {
            "message_id": message_id,
            "date": 1763596800,
            "chat": {"id": tg_user_id, "type": "private"},
            "from": {
                "id": tg_user_id,
                "is_bot": False,
                "first_name": "User",
                "username": f"u_{tg_user_id}",
            },
            "text": text,
        },
    }


def _cleanup_tenant(pools: DatabasePools, tenant_id: UUID) -> None:
    with pools.memory_connection() as conn:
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
    with pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.channel_ingress_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.delivery_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.step_execution_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.task_lifecycle_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.approval_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.interaction_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.tasks WHERE tenant_id = %s", (tenant_id,))


def test_m6_4_stage4_multiturn_telegram_temporal_selective_and_no_auto_writes(
    m0_settings: OrbiSettings,
) -> None:
    """Verify 4-turn Telegram flow: trivial skips search, CURRENT/HISTORICAL/graph retrieve bounded context, zero auto-writes."""
    suf = uuid4().hex[:8]
    tg_owner = 9600000 + int(suf[:4], 16)
    settings = _isolated_settings(
        m0_settings,
        suffix=suf,
        tg_owner_id=tg_owner,
        memory_tools_enabled=True,
        memory_context_max_results=3,
        memory_context_max_chars=1400,
    )
    sender = _FakeTelegramSender()

    def _model_handler(req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
        # Write tools MUST never appear in authorized_tools during active runtime turns.
        auth_ids = {t.tool_id for t in req.authorized_tools}
        assert MEMORY_SEARCH_ID in auth_ids
        assert MEMORY_REMEMBER_ID not in auth_ids
        assert MEMORY_FORGET_ID not in auth_ids

        user_text = next(m.content for m in req.messages if m.role == ModelRole.USER)
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]

        # Turn 1: Trivial arithmetic -> direct answer, NO memory.search!
        if "7 times 6" in user_text:
            return ModelGenerateResponse(
                content="42",
                usage=TokenUsage(prompt_tokens=20, completion_tokens=5, total_tokens=25),
            )

        if not tool_msgs:
            if "work now" in user_text:
                args = {
                    "query": "employer engineer",
                    "subject_entity_ids": ["person:alice"],
                    "temporal_mode": "CURRENT",
                }
            elif "working in 2023" in user_text:
                args = {
                    "query": "employer engineer",
                    "subject_entity_ids": ["person:alice"],
                    "temporal_mode": "HISTORICAL",
                    "as_of": "2023-06-15T00:00:00+00:00",
                }
            else:
                args = {"query": user_text}
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id=f"tc-s4-{uuid4().hex[:6]}",
                        tool_id=MEMORY_SEARCH_ID,
                        arguments=args,
                    ),
                ),
                usage=TokenUsage(prompt_tokens=25, completion_tokens=12, total_tokens=37),
            )

        # Verify bounded observation before entering LangGraph history.
        assert len(tool_msgs[-1].content) <= 1400
        obs = json.loads(tool_msgs[-1].content)
        assert obs["status"] == "OK"
        mems = obs["memories"]
        summary_text = " | ".join(m.get("content") or "" for m in mems)
        return ModelGenerateResponse(
            content=f"Memory answer: {summary_text}",
            usage=TokenUsage(prompt_tokens=50, completion_tokens=20, total_tokens=70),
        )

    model = _ScriptedModel(_model_handler)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=model,
        channel_sender=sender,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    asyncio.run(container.start())
    try:
        assert container.owner_bootstrap is not None
        assert container.memory_store is not None
        assert container.memory_resolution_engine is not None
        assert container.telegram_ingress is not None
        assert container.pools is not None

        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        ctx_owner = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=owner_id,
            actor_principal=format_ref("user", owner_id),
        )

        # Seed bitemporal employment timeline + 2-hop graph facts (existing prior memory).
        t_alpha = datetime(2022, 1, 1, tzinfo=timezone.utc)
        t_beta = datetime(2024, 12, 1, tzinfo=timezone.utc)
        r_a1 = container.memory_resolution_engine.resolve_candidate(
            auth_ctx=ctx_owner,
            candidate=MemoryCandidateInput(
                summary="Employer draft",
                content="Alice worked at AlphaCorp as engineer.",
                subject_entity_ids=("person:alice",),
                valid_from=t_alpha,
            ),
        )
        assert r_a1.memory_unit is not None
        r_a2 = container.memory_resolution_engine.resolve_candidate(
            auth_ctx=ctx_owner,
            candidate=MemoryCandidateInput(
                summary="Employer AlphaCorp",
                content="Alice worked at AlphaCorp as senior staff platform engineer.",
                subject_entity_ids=("person:alice",),
                valid_from=t_alpha,
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=r_a1.memory_unit.memory_unit_id,
            ),
        )
        assert r_a2.memory_unit is not None
        container.memory_resolution_engine.resolve_candidate(
            auth_ctx=ctx_owner,
            candidate=MemoryCandidateInput(
                summary="Current employer BetaSystems",
                content="Alice currently works at BetaSystems as principal engineer.",
                subject_entity_ids=("person:alice",),
                valid_from=t_beta,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=r_a2.memory_unit.memory_unit_id,
            ),
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=owner_id,
            summary="Priya plumber referral",
            content="Priya recommended Ramesh as a trusted kitchen plumbing contractor.",
            graph_entities=(
                GraphEntityAssertionInput("person:priya", "person", "priya", "Priya"),
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", "Ramesh"),
            ),
            graph_edges=(GraphEdgeInput("person:priya", "recommended", "person:ramesh"),),
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=owner_id,
            summary="Kitchen sink repair",
            content="Ramesh fixed the leaking kitchen sink last autumn.",
            graph_entities=(
                GraphEntityAssertionInput("person:ramesh", "person", "ramesh", "Ramesh"),
                GraphEntityAssertionInput("item:kitchen_sink", "item", "kitchen_sink", "Kitchen Sink"),
            ),
            graph_edges=(GraphEdgeInput("person:ramesh", "fixed", "item:kitchen_sink"),),
        )
        container.reconcile_memory_once()

        with container.pools.memory_connection() as conn:
            initial_mem_count = conn.execute(
                "SELECT COUNT(*) AS c FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"]
        assert initial_mem_count == 5

        base_uid = int(suf[:6], 16) * 10
        # Turn 1: Trivial question -> zero memory.search calls!
        ing1 = container.telegram_ingress.handle_update(
            _private_tg_update(update_id=base_uid + 1, tg_user_id=tg_owner, text="What is 7 times 6?")
        )
        assert ing1.outcome == IngressOutcome.ACCEPTED and ing1.task_id is not None
        container.process_once()
        assert sender.sent_messages[-1]["text"] == "42"
        with container.pools.app_connection() as conn:
            t1_rcpts = conn.execute(
                "SELECT COUNT(*) AS c FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                (ing1.task_id,),
            ).fetchone()["c"]
        assert t1_rcpts == 0

        # Turn 2: CURRENT employment query -> BetaSystems ONLY.
        ing2 = container.telegram_ingress.handle_update(
            _private_tg_update(update_id=base_uid + 2, tg_user_id=tg_owner, text="Where do I work now?")
        )
        assert ing2.outcome == IngressOutcome.ACCEPTED
        container.process_once()
        assert "BetaSystems" in sender.sent_messages[-1]["text"]
        assert "AlphaCorp" not in sender.sent_messages[-1]["text"]

        # Turn 3: HISTORICAL 2023 employment query -> refined AlphaCorp ONLY.
        ing3 = container.telegram_ingress.handle_update(
            _private_tg_update(update_id=base_uid + 3, tg_user_id=tg_owner, text="Where was I working in 2023?")
        )
        assert ing3.outcome == IngressOutcome.ACCEPTED
        container.process_once()
        assert "AlphaCorp" in sender.sent_messages[-1]["text"]
        assert "senior staff" in sender.sent_messages[-1]["text"]
        assert "BetaSystems" not in sender.sent_messages[-1]["text"]

        # Turn 4: 2-hop relational graph query -> Ramesh via Priya -> Ramesh -> Kitchen Sink.
        ing4 = container.telegram_ingress.handle_update(
            _private_tg_update(
                update_id=base_uid + 4,
                tg_user_id=tg_owner,
                text="Which contractor fixed the kitchen sink we discussed with Priya?",
            )
        )
        assert ing4.outcome == IngressOutcome.ACCEPTED
        container.process_once()
        assert "Ramesh" in sender.sent_messages[-1]["text"]

        # Zero automatic post-turn memory writes (M6.5 strictly excluded).
        with container.pools.memory_connection() as conn:
            final_mem_count = conn.execute(
                "SELECT COUNT(*) AS c FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()["c"]
        assert final_mem_count == initial_mem_count

        _cleanup_tenant(container.pools, tenant_id)
    finally:
        asyncio.run(container.stop())


def test_m6_4_stage4_bidirectional_privacy_graph_cross_tenant_and_openfga_outage(
    m0_settings: OrbiSettings,
) -> None:
    """Verify Alice<->Bob bidirectional privacy, convergent graph isolation, cross-tenant isolation, and OpenFGA outage fail-closed."""
    suf = uuid4().hex[:8]
    tg_alice = 9700000 + int(suf[:4], 16)
    tg_bob = 9800000 + int(suf[:4], 16)
    tg_charlie = 9900000 + int(suf[:4], 16)
    settings = _isolated_settings(
        m0_settings,
        suffix=suf,
        tg_owner_id=tg_alice,
        memory_tools_enabled=True,
    )
    sender = _FakeTelegramSender()
    force_target_override: dict[str, str | None] = {"target": None}

    def _model_handler(req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
        user_text = next(m.content for m in req.messages if m.role == ModelRole.USER)
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
        if not tool_msgs:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id=f"tc-priv-{uuid4().hex[:6]}",
                        tool_id=MEMORY_SEARCH_ID,
                        arguments={"query": user_text},
                        target_resource=force_target_override["target"],
                    ),
                ),
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            )
        return ModelGenerateResponse(
            content=tool_msgs[-1].content,
            usage=TokenUsage(prompt_tokens=40, completion_tokens=20, total_tokens=60),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModel(_model_handler),
        channel_sender=sender,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    asyncio.run(container.start())
    tenant_2_id: UUID | None = None
    try:
        assert container.owner_bootstrap is not None
        assert container.pools is not None
        assert container.authz_service is not None
        assert container.binding_repo is not None
        assert container.memory_store is not None
        assert container.memory_resolution_engine is not None
        assert container.telegram_ingress is not None

        tenant_1 = container.owner_bootstrap.tenant_id
        alice_id = container.owner_bootstrap.owner_user_id
        alice_mem_res = container.owner_bootstrap.memory_resource_id
        assert alice_mem_res == default_memory_resource_for_user(alice_id)

        # Add Bob to tenant_1 (MEMBER) and Charlie to an isolated tenant_2 (OWNER).
        bob_id = uuid4()
        tenant_2_id = uuid4()
        charlie_id = uuid4()
        with container.pools.app_connection() as conn:
            conn.execute(
                "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Bob', 'ACTIVE')",
                (bob_id, f"bob-s4-{suf}"),
            )
            conn.execute(
                "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
                (tenant_1, bob_id),
            )
            conn.execute(
                "INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) VALUES (%s, %s, 'Charlie Home', 'PERSONAL')",
                (tenant_2_id, f"m64s4-t2-{suf}"),
            )
            conn.execute(
                "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Charlie', 'ACTIVE')",
                (charlie_id, f"charlie-s4-{suf}"),
            )
            conn.execute(
                "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'OWNER')",
                (tenant_2_id, charlie_id),
            )

        container.authz_service.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{bob_id}", relation="member", object=f"tenant:{tenant_1}"),
                TupleKey(user=f"user:{bob_id}", relation="allowed_user", object=f"agent:{settings.default_agent_id}"),
                TupleKey(user=f"user:{charlie_id}", relation="admin", object=f"tenant:{tenant_2_id}"),
                TupleKey(user=f"tenant:{tenant_2_id}", relation="tenant", object=f"instance:{settings.instance_id}"),
                TupleKey(user=f"user:{charlie_id}", relation="allowed_user", object=f"agent:{settings.default_agent_id}"),
            ],
            actor="test:m6_4_s4",
        )
        provision_user_memory_search_access(
            container.authz_service,
            tenant_id=tenant_1,
            user_id=bob_id,
            agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            actor="test:m6_4_s4",
        )
        provision_user_memory_search_access(
            container.authz_service,
            tenant_id=tenant_2_id,
            user_id=charlie_id,
            agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            actor="test:m6_4_s4",
        )
        container.binding_repo.upsert_binding(
            tenant_id=tenant_1,
            user_id=bob_id,
            channel="telegram",
            external_user_id=str(tg_bob),
            external_chat_id=str(tg_bob),
            status=BindingStatus.ACTIVE,
        )
        container.binding_repo.upsert_binding(
            tenant_id=tenant_2_id,
            user_id=charlie_id,
            channel="telegram",
            external_user_id=str(tg_charlie),
            external_chat_id=str(tg_charlie),
            status=BindingStatus.ACTIVE,
        )

        # Seed Alice private, Bob private, shared, convergent graph + 2-hop private link, tombstoned, scrubbed, quarantined.
        ctx_alice = MemoryAuthContext(tenant_1, alice_id, format_ref("user", alice_id))
        container.memory_store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Alice journal",
            content="Alice private token-alpha-111.",
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=bob_id,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Bob diary",
            content="Bob private token-beta-222.",
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Project Apollo overview",
            content="Project Apollo shared renovation schedule token-shared-333.",
            graph_entities=(
                GraphEntityAssertionInput("project:apollo", "project", "project_apollo", "Project Apollo"),
                GraphEntityAssertionInput("entity:vendor_review", "process", "vendor_review", "Vendor Review"),
            ),
            graph_edges=(GraphEdgeInput("project:apollo", "reviewed_by", "entity:vendor_review"),),
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Project Apollo private advisor",
            content="Project Apollo secret Nighthawk advised by Dr. Vance.",
            graph_entities=(
                GraphEntityAssertionInput(
                    "project:apollo",
                    "project",
                    "project_apollo",
                    "Project Apollo Nighthawk",
                    attributes={"codename": "Nighthawk"},
                ),
                GraphEntityAssertionInput("person:dr_vance", "person", "dr_vance", "Dr. Vance"),
            ),
            graph_edges=(GraphEdgeInput("entity:vendor_review", "advised_by", "person:dr_vance"),),
        )
        m_del = container.memory_store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Deleted Apollo note",
            content="Deleted Apollo token-deleted-444.",
        )
        container.memory_store.mark_memory_pending_deletion(
            auth_ctx=ctx_alice,
            memory_unit_id=m_del.memory_unit_id,
        )
        q_res = container.memory_resolution_engine.resolve_candidate(
            auth_ctx=ctx_alice,
            candidate=MemoryCandidateInput(
                summary="Quarantined Apollo note",
                content="Quarantined Apollo token-quarantine-555.",
                trust_tier=TrustTier.UNTRUSTED_EXTERNAL,
                confidence=0.35,
            ),
        )
        assert q_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        container.reconcile_memory_once()

        uid_base = int(suf[:6], 16) * 100

        # 1. Alice CANNOT retrieve Bob's private memory (even as household OWNER!).
        container.telegram_ingress.handle_update(
            _private_tg_update(update_id=uid_base + 1, tg_user_id=tg_alice, text="token-beta-222")
        )
        container.process_once()
        assert "token-beta-222" not in sender.sent_messages[-1]["text"]

        # 2. Bob searching "Who is advising Project Apollo?" sees ONLY shared facts & 1-hop;
        # ZERO Alice private, Nighthawk, Dr. Vance, deleted, or quarantined content!
        container.telegram_ingress.handle_update(
            _private_tg_update(update_id=uid_base + 2, tg_user_id=tg_bob, text="Who is advising Project Apollo?")
        )
        container.process_once()
        bob_apollo_text = sender.sent_messages[-1]["text"]
        assert "token-shared-333" in bob_apollo_text
        assert "token-alpha-111" not in bob_apollo_text
        assert "Nighthawk" not in bob_apollo_text
        assert "Dr. Vance" not in bob_apollo_text
        assert "token-deleted-444" not in bob_apollo_text
        assert "token-quarantine-555" not in bob_apollo_text

        # 3. Cross-tenant isolation: Charlie (tenant_2) sees ZERO memories from tenant_1.
        container.telegram_ingress.handle_update(
            _private_tg_update(update_id=uid_base + 3, tg_user_id=tg_charlie, text="Project Apollo token-shared-333")
        )
        container.process_once()
        charlie_obs = json.loads(sender.sent_messages[-1]["text"])
        assert charlie_obs["status"] == "EMPTY"
        assert charlie_obs["returned_count"] == 0

        # 4. Cross-user resource hijacking (Bob targeting Alice's memory resource) denied by MOD-08 Gate 3.
        force_target_override["target"] = alice_mem_res
        try:
            container.telegram_ingress.handle_update(
                _private_tg_update(update_id=uid_base + 4, tg_user_id=tg_bob, text="Project Apollo")
            )
            container.process_once()
            hijack_obs = json.loads(sender.sent_messages[-1]["text"])
            assert hijack_obs["status"] == "AUTHZ_DENIED"
            assert hijack_obs["memories_checked"] is False
        finally:
            force_target_override["target"] = None

        # 5. OpenFGA outage fails closed on Telegram ingress (never creates task or leaks memories).
        broken_client = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.2)
        broken_authz = AuthorizationService(
            container.pools,
            broken_client,
            store_name=settings.openfga_store_name,
            audit_service=container.audit_service,
        )
        orig_authz = container.telegram_ingress._authz_service  # noqa: SLF001
        container.telegram_ingress._authz_service = broken_authz  # noqa: SLF001
        try:
            outage_ing = container.telegram_ingress.handle_update(
                _private_tg_update(update_id=uid_base + 5, tg_user_id=tg_alice, text="Project Apollo")
            )
            assert outage_ing.outcome == IngressOutcome.AUTHZ_UNAVAILABLE
            assert outage_ing.task_id is None
        finally:
            container.telegram_ingress._authz_service = orig_authz  # noqa: SLF001
            broken_client.close()

        _cleanup_tenant(container.pools, tenant_1)
        _cleanup_tenant(container.pools, tenant_2_id)
    finally:
        asyncio.run(container.stop())


def test_m6_4_stage4_disabled_mode_prompt_byte_for_byte_and_clean_shutdown(
    m0_settings: OrbiSettings,
) -> None:
    """Verify default disabled mode preserves exact byte-for-byte prompt, runs no memory reconciler, and shuts down cleanly."""
    suf = uuid4().hex[:8]
    tg_owner = 9950000 + int(suf[:4], 16)
    settings = _isolated_settings(
        m0_settings,
        suffix=suf,
        tg_owner_id=tg_owner,
        memory_tools_enabled=False,
        enable_background_workers=True,
    )
    sender = _FakeTelegramSender()

    def _simple(_req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
        return ModelGenerateResponse(
            content="Hello!",
            usage=TokenUsage(prompt_tokens=15, completion_tokens=5, total_tokens=20),
        )

    model = _ScriptedModel(_simple)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=model,
        channel_sender=sender,
    )

    async def _run() -> None:
        await container.start()
        try:
            assert container.memory_store is None
            assert container.memory_retriever is None
            assert container.owner_bootstrap is not None
            assert container.agent_registry is not None
            assert container.telegram_ingress is not None
            assert container.pools is not None

            agent_def = container.agent_registry.get_agent_definition(settings.default_agent_id)
            assert agent_def is not None
            expected_prompt, _ = PromptLoader().compose_system_prompt(agent=agent_def)

            ing = container.telegram_ingress.handle_update(
                _private_tg_update(update_id=int(suf[:6], 16) + 77, tg_user_id=tg_owner, text="Hi there")
            )
            assert ing.outcome == IngressOutcome.ACCEPTED

            # Wait briefly for background worker & delivery loop to finish.
            for _ in range(40):
                if sender.sent_messages:
                    break
                await asyncio.sleep(0.05)

            assert len(sender.sent_messages) == 1
            assert len(model.requests) == 1
            # Byte-for-byte identical prompt when memory tools are disabled.
            assert model.requests[0].messages[0].content == expected_prompt
            assert "[2. Memory Guidance]" not in model.requests[0].messages[0].content
            assert MEMORY_SEARCH_ID not in {t.tool_id for t in model.requests[0].authorized_tools}
            assert container.reconcile_memory_once() == {"enabled": False}

            bg_tasks_snapshot = list(container._bg_tasks)  # noqa: SLF001
            assert len(bg_tasks_snapshot) == 3  # worker, delivery, reconciler (no extra memory worker)

            _cleanup_tenant(container.pools, container.owner_bootstrap.tenant_id)
        finally:
            await container.stop()
        assert container.is_started is False
        assert container._bg_tasks == []  # noqa: SLF001
        assert all(t.done() for t in bg_tasks_snapshot)

    asyncio.run(_run())
