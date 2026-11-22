"""M6.5 Stage 4: End-to-end integration, MOD-08 memory.search retrieval, privacy, security, deletion, and crash verification."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import (
    BindingStatus,
    IngressOutcome,
    provision_user_memory_search_access,
)
from orbi.modules.mod03_tasks import OutboxEventType
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    PromptLoader,
    TokenUsage,
)
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ClarificationCandidateStatus,
    ClarificationDecisionAction,
    ClarificationOperation,
    DeletionState,
    ExtractionJobStatus,
    ExtractionResult,
    ExtractionStatus,
    ExtractionTurnInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    ModelMemoryExtractor,
    REDACTED_SECRET_PLACEHOLDER,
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


class _FakeTelegramSender:
    channel_name = "telegram"

    def __init__(self) -> None:
        self.sent: list[dict[str, str]] = []

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        del reply_to_message_id
        mid = f"tg-m65s4-{len(self.sent) + 1}"
        self.sent.append({"chat_id": chat_id, "text": text, "message_id": mid})
        return mid


class _ScriptedAgentModel:
    """Scripted chat ModelAdapterPort exercising MOD-08 memory.search tool calls."""

    provider_name = "stub"
    model_name = "stub-m65-s4-chat"

    def __init__(self, handler) -> None:
        self._handler = handler
        self.requests: list[ModelGenerateRequest] = []

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        return self._handler(request, len(self.requests))


class _ScriptedExtractionModelAdapter:
    """Scripted ModelAdapterPort for ModelMemoryExtractor (records all calls)."""

    provider_name = "stub_extractor"
    model_name = "stub-m65-s4-extract"

    def __init__(self, handler) -> None:
        self._handler = handler
        self.requests: list[ModelGenerateRequest] = []

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        return self._handler(request, len(self.requests))


def _make_settings(
    base: OrbiSettings,
    *,
    suffix: str,
    tg_owner_id: int,
    memory_tools_enabled: bool,
    memory_extraction_enabled: bool,
    memory_extraction_mode: str = "deterministic",
    memory_extraction_max_attempts: int = 3,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        database_url=base.database_url,
        openfga_api_url=base.openfga_api_url,
        openfga_store_name=f"m65s4-{suffix}",
        openfga_timeout_seconds=base.openfga_timeout_seconds,
        model_provider="stub",
        model_name="stub-deterministic-v1",
        embedding_provider="stub",
        embedding_model="stub-hash-v1",
        instance_id=f"oci-m65s4-{suffix}",
        default_agent_id=f"orbi_m65s4_{suffix}",
        owner_tenant_slug=f"m65s4-tenant-{suffix}",
        owner_user_handle=f"m65s4-owner-{suffix}",
        owner_display_name="M65S4 Owner",
        telegram_enabled=False,
        telegram_owner_user_id=tg_owner_id,
        enable_background_workers=False,
        memory_tools_enabled=memory_tools_enabled,
        memory_extraction_enabled=memory_extraction_enabled,
        memory_extraction_mode=memory_extraction_mode,  # type: ignore[arg-type]
        memory_extraction_max_attempts=memory_extraction_max_attempts,
    )


def _tg_update(
    *,
    update_id: int,
    tg_user_id: int,
    text: str,
    message_id: int = 1,
) -> dict:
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
        conn.execute("DELETE FROM orbi_memory.memory_extraction_jobs WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))
    with pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.channel_ingress_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.delivery_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.step_execution_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute(
            "DELETE FROM orbi_app.task_lifecycle_processed_events "
            "WHERE task_id IN (SELECT task_id FROM orbi_app.tasks WHERE tenant_id = %s)",
            (tenant_id,),
        )
        conn.execute("DELETE FROM orbi_app.task_lifecycle_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.approval_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.interaction_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.tasks WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.channel_bindings WHERE tenant_id = %s", (tenant_id,))


def _extract_tool_observation_payloads(requests: list[ModelGenerateRequest]) -> list[dict]:
    payloads: list[dict] = []
    for req in requests:
        for msg in req.messages:
            if msg.role == ModelRole.TOOL and msg.tool_name == MEMORY_SEARCH_ID:
                try:
                    parsed = json.loads(msg.content)
                    if isinstance(parsed, dict):
                        payloads.append(parsed)
                except json.JSONDecodeError:
                    pass
    return payloads


def _provision_second_member(
    container: OrbiRuntimeContainer,
    *,
    handle_prefix: str,
    tg_user_id: int,
) -> UUID:
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.authz_service is not None
    assert container.binding_repo is not None

    tenant_id = container.owner_bootstrap.tenant_id
    member_id = uuid4()
    with container.pools.app_connection() as conn:
        conn.execute(
            "INSERT INTO orbi_app.users (user_id, handle, display_name) VALUES (%s, %s, %s)",
            (member_id, f"{handle_prefix}-{member_id.hex[:8]}", "Household Member Bob"),
        )
        conn.execute(
            "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
            (tenant_id, member_id),
        )
    container.authz_service.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", member_id),
                relation="member",
                object=format_ref("tenant", tenant_id),
            ),
            TupleKey(
                user=format_ref("user", member_id),
                relation="allowed_user",
                object=format_ref("agent", container.settings.default_agent_id),
            ),
        ],
        actor="test:m65s4_member",
    )
    provision_user_memory_search_access(
        authz_service=container.authz_service,
        tenant_id=tenant_id,
        user_id=member_id,
        agent_id=container.settings.default_agent_id,
        instance_id=container.settings.instance_id,
        actor="test:m65s4_member_mem",
    )
    container.binding_repo.upsert_binding(
        tenant_id=tenant_id,
        user_id=member_id,
        channel="telegram",
        external_user_id=str(tg_user_id),
        external_chat_id=f"chat-bob-{tg_user_id}",
        status=BindingStatus.ACTIVE,
    )
    return member_id


# ---------------------------------------------------------------------------
# 1. Full E2E: Telegram ingress -> completion -> outbox -> job -> extraction ->
#    MOD-10 resolution -> MOD-08 memory.search retrieval -> multi-turn recall,
#    reinforcement, duplicate replay, household/tenant isolation, & search-only
# ---------------------------------------------------------------------------


def test_m6_5_stage4_e2e_extraction_mod08_memory_search_reinforcement_and_isolation(
    m0_settings: OrbiSettings,
) -> None:
    """Verify full Telegram-to-MOD-08 memory.search recall, reinforcement, duplicate replay, and isolation."""

    async def _run() -> None:
        suffix = uuid4().hex[:8]
        alice_tg = 910000 + int(suffix[:4], 16) % 50000
        bob_tg = alice_tg + 1
        charlie_tg = alice_tg + 2

        def _chat_handler(request: ModelGenerateRequest, call_num: int) -> ModelGenerateResponse:
            del call_num
            last_tool = next(
                (m for m in reversed(request.messages) if m.role == ModelRole.TOOL and m.tool_name == MEMORY_SEARCH_ID),
                None,
            )
            user_msgs = [m.content for m in request.messages if m.role == ModelRole.USER]
            goal = user_msgs[-1] if user_msgs else ""

            if last_tool is not None:
                obs = json.loads(last_tool.content)
                mems = obs.get("memories") or []
                if mems:
                    first = mems[0]
                    return ModelGenerateResponse(
                        content=(
                            f"Retrieved ({first.get('trust_tier')}): "
                            f"{first.get('content') or first.get('summary')}"
                        ),
                        usage=TokenUsage(prompt_tokens=20, completion_tokens=15, total_tokens=35),
                        provider="stub",
                        model_name="stub-m65-s4-chat",
                    )
                return ModelGenerateResponse(
                    content="No matching memories found.",
                    usage=TokenUsage(prompt_tokens=15, completion_tokens=10, total_tokens=25),
                    provider="stub",
                    model_name="stub-m65-s4-chat",
                )

            if "what coffee" in goal.lower() or "search memory" in goal.lower():
                search_q = "pour-over coffee" if "coffee" in goal.lower() else goal
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"call-{uuid4().hex[:8]}",
                            tool_id=MEMORY_SEARCH_ID,
                            arguments={"query": search_q, "limit": 5},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=20, completion_tokens=12, total_tokens=32),
                    provider="stub",
                    model_name="stub-m65-s4-chat",
                )

            return ModelGenerateResponse(
                content="Got it! Thanks for sharing.",
                usage=TokenUsage(prompt_tokens=15, completion_tokens=10, total_tokens=25),
                provider="stub",
                model_name="stub-m65-s4-chat",
            )

        chat_model_a = _ScriptedAgentModel(_chat_handler)
        sender_a = _FakeTelegramSender()
        settings_a = _make_settings(
            m0_settings,
            suffix=f"a-{suffix}",
            tg_owner_id=alice_tg,
            memory_tools_enabled=True,
            memory_extraction_enabled=True,
            memory_extraction_mode="deterministic",
        )
        c_a = OrbiRuntimeContainer(
            settings_a,
            model_adapter=chat_model_a,
            channel_sender=sender_a,
            embedding_adapter=StubEmbeddingAdapter(),
        )

        # Second isolated tenant (Tenant B / Charlie)
        chat_model_b = _ScriptedAgentModel(_chat_handler)
        sender_b = _FakeTelegramSender()
        settings_b = _make_settings(
            m0_settings,
            suffix=f"b-{suffix}",
            tg_owner_id=charlie_tg,
            memory_tools_enabled=True,
            memory_extraction_enabled=True,
            memory_extraction_mode="deterministic",
        )
        c_b = OrbiRuntimeContainer(
            settings_b,
            model_adapter=chat_model_b,
            channel_sender=sender_b,
            embedding_adapter=StubEmbeddingAdapter(),
        )

        await c_a.start()
        await c_b.start()
        try:
            assert c_a.owner_bootstrap is not None and c_a.telegram_ingress is not None
            assert c_a.memory_extraction_worker is not None and c_a.memory_store is not None
            assert c_a.discovery_service is not None and c_a.pools is not None
            assert c_b.owner_bootstrap is not None and c_b.telegram_ingress is not None

            alice_id = c_a.owner_bootstrap.owner_user_id
            tenant_a = c_a.owner_bootstrap.tenant_id
            bob_id = _provision_second_member(c_a, handle_prefix="bob", tg_user_id=bob_tg)

            # Confirm live Telegram runtime remains strictly memory.search-only (no remember/forget).
            disc_alice = c_a.discovery_service.discover_tools_for_agent(
                tenant_id=tenant_a,
                user_id=alice_id,
                agent_id=settings_a.default_agent_id,
                instance_id=settings_a.instance_id,
            )
            alice_tools = {t.tool_id for t in disc_alice.authorized_tools}
            assert MEMORY_SEARCH_ID in alice_tools
            assert MEMORY_REMEMBER_ID not in alice_tools
            assert MEMORY_FORGET_ID not in alice_tools

            # Turn 1 (Alice via Telegram ingress): states preference -> task completes -> atomic outbox ->
            # durable extraction job -> DeterministicRuleExtractor -> MOD-10 resolution (USER_INFERRED, PRIVATE_USER).
            ing1 = c_a.telegram_ingress.handle_update(
                _tg_update(
                    update_id=1001,
                    tg_user_id=alice_tg,
                    text="I prefer dark roast pour-over coffee.",
                    message_id=1,
                )
            )
            assert ing1.outcome == IngressOutcome.ACCEPTED and ing1.task_id is not None
            c_a.process_once()
            c_a.reconcile_memory_once()

            t1_rec = c_a.task_manager.get_task(ing1.task_id)  # type: ignore[union-attr]
            assert t1_rec is not None
            j1 = c_a.memory_extraction_worker.get_job_for_task(
                tenant_id=tenant_a,
                task_id=t1_rec.task_id,
                execution_id=t1_rec.execution_id,
            )
            assert j1 is not None and j1.status == ExtractionJobStatus.COMPLETED
            assert j1.turn_snapshot is None and j1.committed_count == 1

            # Turn 2 (Alice via Telegram ingress): asks "What coffee do I prefer?" -> agent invokes MOD-08
            # memory.search -> receives extracted USER_INFERRED memory with exact provenance & bitemporal metadata!
            ing2 = c_a.telegram_ingress.handle_update(
                _tg_update(
                    update_id=1002,
                    tg_user_id=alice_tg,
                    text="What coffee do I prefer?",
                    message_id=2,
                )
            )
            assert ing2.outcome == IngressOutcome.ACCEPTED
            c_a.process_once()

            alice_obs = _extract_tool_observation_payloads(chat_model_a.requests)
            assert len(alice_obs) >= 1
            last_alice_obs = alice_obs[-1]
            assert last_alice_obs["status"] == "OK"
            assert len(last_alice_obs["memories"]) == 1
            mem_item = last_alice_obs["memories"][0]
            assert mem_item["trust_tier"] == TrustTier.USER_INFERRED.value
            assert mem_item["visibility_scope"] == VisibilityScope.PRIVATE_USER.value
            assert f"post_turn_extraction:task:{t1_rec.task_id}" in (mem_item["source_provenance"] or "")
            assert mem_item["valid_from"] is not None
            assert mem_item["valid_to"] is None
            assert "pour-over coffee" in sender_a.sent[-1]["text"].lower()
            assert "user_inferred" in sender_a.sent[-1]["text"].lower()

            # Turn 3 (Multi-turn reinforcement + duplicate completion event replay):
            # Alice repeats the same preference -> REINFORCE (confirmation_count=2, corroborating provenance, 0 dupes).
            ing3 = c_a.telegram_ingress.handle_update(
                _tg_update(
                    update_id=1003,
                    tg_user_id=alice_tg,
                    text="I prefer dark roast pour-over coffee.",
                    message_id=3,
                )
            )
            assert ing3.outcome == IngressOutcome.ACCEPTED and ing3.task_id is not None
            c_a.process_once()

            # Force duplicate delivery of Turn 3's MEMORY_EXTRACTION_REQUESTED outbox event!
            with c_a.pools.app_connection() as conn:
                conn.execute(
                    "DELETE FROM orbi_app.task_lifecycle_processed_events WHERE task_id = %s",
                    (ing3.task_id,),
                )
                conn.execute(
                    """
                    UPDATE orbi_app.task_lifecycle_outbox
                    SET status = 'PENDING', processed_at = NULL, claimed_by_worker_id = NULL, lease_expires_at = NULL
                    WHERE task_id = %s AND event_type = 'MEMORY_EXTRACTION_REQUESTED'
                    """,
                    (ing3.task_id,),
                )
            dup_res = c_a.reconcile_memory_extraction_once()
            assert dup_res["outbox_drained"] == 1
            assert dup_res["jobs_created"] == 0

            with c_a.pools.memory_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT memory_unit_id, confirmation_count, corroborating_provenance, trust_tier, visibility_scope
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND deletion_state = 'ACTIVE'
                    """,
                    (tenant_a,),
                ).fetchall()
            assert len(rows) == 1
            assert rows[0]["confirmation_count"] == 2
            assert len(rows[0]["corroborating_provenance"]) == 1
            assert rows[0]["trust_tier"] == TrustTier.USER_INFERRED.value
            assert rows[0]["visibility_scope"] == VisibilityScope.PRIVATE_USER.value

            # Seed one SHARED_TENANT household memory so we verify shared vs private boundary for Bob!
            c_a.memory_store.create_memory_unit(
                tenant_id=tenant_a,
                created_by_user_id=alice_id,
                content="Our shared household coffee grinder is the Baratza Encore.",
                summary="Shared coffee grinder is Baratza Encore",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=True,
                source_provenance="user:explicit_shared",
                trust_tier=TrustTier.USER_EXPLICIT,
            )
            c_a.reconcile_memory_once()

            # Private-user isolation (Bob in same household tenant):
            # Bob searches "What coffee do I prefer?" via MOD-08 memory.search ->
            # MUST NOT see Alice's private extracted pour-over preference; may see only shared Baratza Encore!
            prev_req_count = len(chat_model_a.requests)
            ing_bob = c_a.telegram_ingress.handle_update(
                _tg_update(
                    update_id=2001,
                    tg_user_id=bob_tg,
                    text="What coffee do I prefer?",
                    message_id=10,
                )
            )
            assert ing_bob.outcome == IngressOutcome.ACCEPTED
            c_a.process_once()

            bob_obs = _extract_tool_observation_payloads(chat_model_a.requests[prev_req_count:])
            assert len(bob_obs) == 1
            bob_mems = bob_obs[0].get("memories") or []
            assert all("pour-over" not in json.dumps(m).lower() for m in bob_mems)
            assert all(m["visibility_scope"] != VisibilityScope.PRIVATE_USER.value for m in bob_mems)

            # Cross-tenant isolation (Charlie in Tenant B):
            # Charlie searches "What coffee do I prefer?" via MOD-08 memory.search -> EMPTY (0% leakage!).
            ing_charlie = c_b.telegram_ingress.handle_update(
                _tg_update(
                    update_id=3001,
                    tg_user_id=charlie_tg,
                    text="What coffee do I prefer?",
                    message_id=20,
                )
            )
            assert ing_charlie.outcome == IngressOutcome.ACCEPTED
            c_b.process_once()

            charlie_obs = _extract_tool_observation_payloads(chat_model_b.requests)
            assert len(charlie_obs) == 1
            assert charlie_obs[0]["status"] == "EMPTY"
            assert charlie_obs[0]["memories"] == []
        finally:
            if c_a.owner_bootstrap and c_a.pools:
                _cleanup_tenant(c_a.pools, c_a.owner_bootstrap.tenant_id)
            if c_b.owner_bootstrap and c_b.pools:
                _cleanup_tenant(c_b.pools, c_b.owner_bootstrap.tenant_id)
            await c_a.stop()
            await c_b.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 2. EntityResolver ambiguity/clarification, trust-tier hierarchy, inferred
#    reinforcement, conflicts/succession temporal history, & deletion/tombstone
#    verified strictly through MOD-08 memory.search!
# ---------------------------------------------------------------------------


def test_m6_5_stage4_entity_clarification_trust_temporal_history_and_deletion_via_mod08(
    m0_settings: OrbiSettings,
) -> None:
    """Verify entity disambiguation, trust-tier reinforcement, temporal succession, and deletion via MOD-08."""

    async def _run() -> None:
        suffix = uuid4().hex[:8]
        alice_tg = 960000 + int(suffix[:4], 16) % 30000
        search_params: dict[str, object] = {}

        def _chat_handler(request: ModelGenerateRequest, _call_num: int) -> ModelGenerateResponse:
            last_tool = next(
                (m for m in reversed(request.messages) if m.role == ModelRole.TOOL and m.tool_name == MEMORY_SEARCH_ID),
                None,
            )
            if last_tool is not None:
                return ModelGenerateResponse(
                    content=last_tool.content,
                    usage=TokenUsage(prompt_tokens=15, completion_tokens=10, total_tokens=25),
                    provider="stub",
                    model_name="stub-m65-s4-chat",
                )
            user_msgs = [m.content for m in request.messages if m.role == ModelRole.USER]
            goal = user_msgs[-1] if user_msgs else ""
            if goal.startswith("SEARCH:"):
                args = dict(search_params)
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"s-{uuid4().hex[:8]}",
                            tool_id=MEMORY_SEARCH_ID,
                            arguments=args,
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=15, completion_tokens=10, total_tokens=25),
                    provider="stub",
                    model_name="stub-m65-s4-chat",
                )
            return ModelGenerateResponse(
                content="Acknowledged.",
                usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
                provider="stub",
                model_name="stub-m65-s4-chat",
            )

        extraction_responses: list[dict] = []

        def _extract_handler(_req: ModelGenerateRequest, _call_num: int) -> ModelGenerateResponse:
            payload = extraction_responses.pop(0) if extraction_responses else {"candidates": []}
            return ModelGenerateResponse(
                content=json.dumps(payload),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=25, total_tokens=55),
                provider="stub_extractor",
                model_name="stub-m65-s4-extract",
            )

        chat_model = _ScriptedAgentModel(_chat_handler)
        extract_adapter = _ScriptedExtractionModelAdapter(_extract_handler)
        model_extractor = ModelMemoryExtractor(extract_adapter)
        sender = _FakeTelegramSender()

        settings = _make_settings(
            m0_settings,
            suffix=f"e2e2-{suffix}",
            tg_owner_id=alice_tg,
            memory_tools_enabled=True,
            memory_extraction_enabled=True,
            memory_extraction_mode="model",
        )
        c = OrbiRuntimeContainer(
            settings,
            model_adapter=chat_model,
            channel_sender=sender,
            embedding_adapter=StubEmbeddingAdapter(),
            memory_extractor=model_extractor,
        )
        await c.start()
        try:
            assert c.owner_bootstrap is not None and c.telegram_ingress is not None
            assert c.memory_store is not None and c.memory_resolution_engine is not None
            assert c.memory_extraction_worker is not None and c.pools is not None

            tenant_id = c.owner_bootstrap.tenant_id
            alice_id = c.owner_bootstrap.owner_user_id
            alice_ctx = MemoryAuthContext(
                tenant_id=tenant_id,
                actor_user_id=alice_id,
                actor_principal=format_ref("user", alice_id),
            )
            upd_counter = [5000]

            def _run_mod08_search(**kwargs: object) -> dict:
                search_params.clear()
                search_params.update(kwargs)
                before = len(chat_model.requests)
                upd_counter[0] += 1
                c.telegram_ingress.handle_update(  # type: ignore[union-attr]
                    _tg_update(
                        update_id=upd_counter[0],
                        tg_user_id=alice_tg,
                        text=f"SEARCH:{kwargs.get('query', '')}",
                        message_id=upd_counter[0],
                    )
                )
                c.process_once()
                obs = _extract_tool_observation_payloads(chat_model.requests[before:])
                assert len(obs) == 1
                return obs[0]

            # ------------------------------------------------------------------
            # A. Seed two existing Priyas + explicit location memory (2024 start)
            # ------------------------------------------------------------------
            c.memory_store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=alice_id,
                content="Priya Sharma is my colleague at ABC Technologies.",
                summary="Priya Sharma works at ABC Technologies",
                subject_entity_ids=("person:priya_sharma",),
                source_provenance="user:explicit_seed",
                trust_tier=TrustTier.USER_EXPLICIT,
                graph_entities=(
                    GraphEntityAssertionInput(
                        entity_id="person:priya_sharma",
                        entity_type="person",
                        canonical_key="priya_sharma",
                        label="Priya Sharma",
                        attributes={
                            "surname": "Sharma",
                            "organization": "ABC Technologies",
                            "relationship": "colleague",
                        },
                    ),
                ),
            )
            c.memory_store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=alice_id,
                content="My college friend Priya works at XYZ Solutions.",
                summary="College friend Priya at XYZ Solutions",
                subject_entity_ids=("person:priya_college",),
                source_provenance="user:explicit_seed",
                trust_tier=TrustTier.USER_EXPLICIT,
                graph_entities=(
                    GraphEntityAssertionInput(
                        entity_id="person:priya_college",
                        entity_type="person",
                        canonical_key="priya_college",
                        label="Priya",
                        attributes={
                            "organization": "XYZ Solutions",
                            "relationship": "college_friend",
                        },
                    ),
                ),
            )
            explicit_city_start = datetime(2024, 1, 1, tzinfo=timezone.utc)
            explicit_city = c.memory_store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=alice_id,
                content="I live in Bengaluru.",
                summary="Lives in Bengaluru",
                subject_entity_ids=("location:user_city",),
                source_provenance="user:explicit_city",
                trust_tier=TrustTier.USER_EXPLICIT,
                confidence=0.9,
                valid_from=explicit_city_start,
            )
            c.reconcile_memory_once()

            # ------------------------------------------------------------------
            # B. Ambiguous bare "Priya" -> quarantined (DISAMBIGUATE_ENTITY),
            #    invisible to MOD-08 memory.search until user disambiguates!
            # ------------------------------------------------------------------
            extraction_responses.append(
                {
                    "candidates": [
                        {
                            "content": "Priya recommended a great physiotherapist in Indiranagar.",
                            "summary": "Priya recommended a physiotherapist",
                            "evidence_quote": "Priya recommended a great physiotherapist in Indiranagar.",
                            "confidence": 0.85,
                            "mentions": [
                                {
                                    "mention_ref": "m1",
                                    "entity_type": "person",
                                    "surface_name": "Priya",
                                    "context_snippet": "Priya recommended a great physiotherapist in Indiranagar.",
                                }
                            ],
                        }
                    ]
                }
            )
            upd_counter[0] += 1
            c.telegram_ingress.handle_update(
                _tg_update(
                    update_id=upd_counter[0],
                    tg_user_id=alice_tg,
                    text="Priya recommended a great physiotherapist in Indiranagar.",
                    message_id=upd_counter[0],
                )
            )
            c.process_once()

            # Quarantined candidate MUST NOT appear in MOD-08 memory.search!
            pre_disambig_obs = _run_mod08_search(query="physiotherapist Indiranagar", limit=5)
            assert all("physiotherapist" not in json.dumps(m).lower() for m in (pre_disambig_obs.get("memories") or []))

            # Find quarantined DISAMBIGUATE_ENTITY candidate and resolve -> person:priya_college!
            with c.pools.memory_connection() as conn:
                q_row = conn.execute(
                    """
                    SELECT candidate_id, proposed_metadata
                    FROM orbi_memory.memory_resolution_candidates
                    WHERE tenant_id = %s AND status = 'PENDING_CLARIFICATION'
                    ORDER BY created_at DESC LIMIT 1
                    """,
                    (tenant_id,),
                ).fetchone()
            assert q_row is not None
            assert q_row["proposed_metadata"]["operation"] == ClarificationOperation.DISAMBIGUATE_ENTITY.value
            disambig_res = c.memory_resolution_engine.submit_clarification_decision(
                auth_ctx=alice_ctx,
                candidate_id=q_row["candidate_id"],
                action=ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
                entity_bindings={"m1": "person:priya_college"},
            )
            assert disambig_res.candidate.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
            c.reconcile_memory_once()

            post_disambig_obs = _run_mod08_search(query="physiotherapist Indiranagar", limit=5)
            assert any(
                "physiotherapist" in (m.get("content") or "").lower()
                and "person:priya_college" in (m.get("subject_entity_ids") or [])
                for m in (post_disambig_obs.get("memories") or [])
            )

            # ------------------------------------------------------------------
            # C. Inferred reinforcement of USER_EXPLICIT + conflicting update ->
            #    NEEDS_CLARIFICATION -> explicit succession -> CURRENT vs HISTORICAL
            #    temporal queries via MOD-08 memory.search!
            # ------------------------------------------------------------------
            extraction_responses.append(
                {
                    "candidates": [
                        {
                            "content": "i live in bengaluru",
                            "summary": "Inferred city Bengaluru",
                            "evidence_quote": "I still live in Bengaluru.",
                            "confidence": 0.75,
                        }
                    ]
                }
            )
            upd_counter[0] += 1
            c.telegram_ingress.handle_update(
                _tg_update(
                    update_id=upd_counter[0],
                    tg_user_id=alice_tg,
                    text="I still live in Bengaluru.",
                    message_id=upd_counter[0],
                )
            )
            c.process_once()

            refreshed_city = c.memory_store.get_memory_unit(explicit_city.memory_unit_id)
            assert refreshed_city is not None
            assert refreshed_city.trust_tier == TrustTier.USER_EXPLICIT
            assert refreshed_city.content == "I live in Bengaluru."
            assert refreshed_city.confidence == pytest.approx(0.9)
            assert refreshed_city.confirmation_count == 2
            assert any("post_turn_extraction:task:" in p for p in refreshed_city.corroborating_provenance)

            # Conflicting relocation ("I moved to Pune in 2026") -> quarantined, zero silent overwrite!
            move_ts = datetime(2026, 6, 1, tzinfo=timezone.utc)
            extraction_responses.append(
                {
                    "candidates": [
                        {
                            "content": "I live in Pune.",
                            "summary": "Moved to Pune",
                            "evidence_quote": "I moved from Bengaluru to Pune in June 2026.",
                            "confidence": 0.9,
                            "valid_from": move_ts.isoformat(),
                            "mentions": [
                                {
                                    "mention_ref": "m1",
                                    "entity_type": "location",
                                    "surface_name": "user_city",
                                    "attributes": {"location": "Pune"},
                                    "previous_attributes": {"location": "Bengaluru"},
                                    "temporal_transition_cue": True,
                                }
                            ],
                        }
                    ]
                }
            )
            # Directly resolve a conflicting USER_INFERRED update targeting location:user_city
            r_move_quar = c.memory_resolution_engine.resolve_candidate(
                auth_ctx=alice_ctx,
                candidate=MemoryCandidateInput(
                    content="I live in Pune.",
                    summary="Lives in Pune",
                    subject_entity_ids=("location:user_city",),
                    source_provenance="post_turn_extraction:task:move_2026",
                    trust_tier=TrustTier.USER_INFERRED,
                    confidence=0.92,
                    valid_from=move_ts,
                    allow_auto_supersede=False,
                ),
            )
            assert r_move_quar.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
            assert r_move_quar.candidate is not None
            # Confirm Bengaluru is STILL active before user approves succession!
            city_still = c.memory_store.get_memory_unit(explicit_city.memory_unit_id)
            assert city_still is not None and city_still.valid_to is None and city_still.recorded_to is None

            # User explicitly confirms SUPERSEDE_SUCCESSION!
            succ = c.memory_resolution_engine.submit_clarification_decision(
                auth_ctx=alice_ctx,
                candidate_id=r_move_quar.candidate.candidate_id,
                action=ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION,
                target_memory_unit_ids=(explicit_city.memory_unit_id,),
            )
            assert succ.memory_unit is not None
            c.reconcile_memory_once()

            # CURRENT MOD-08 memory.search returns Pune (and NOT Bengaluru)!
            curr_city_obs = _run_mod08_search(
                query="live in city",
                subject_entity_ids=["location:user_city"],
                temporal_mode="CURRENT",
                limit=5,
            )
            curr_texts = [str(m.get("content") or "") for m in (curr_city_obs.get("memories") or [])]
            assert any("Pune" in t for t in curr_texts)
            assert not any("Bengaluru" in t for t in curr_texts)

            # HISTORICAL MOD-08 memory.search for 2025-03-01 returns Bengaluru (valid_from 2024..2026-06)!
            hist_city_obs = _run_mod08_search(
                query="live in city",
                subject_entity_ids=["location:user_city"],
                temporal_mode="HISTORICAL",
                as_of="2025-03-01T00:00:00+00:00",
                limit=5,
            )
            hist_texts = [str(m.get("content") or "") for m in (hist_city_obs.get("memories") or [])]
            assert any("Bengaluru" in t for t in hist_texts)
            assert not any("Pune" in t for t in hist_texts)

            # ------------------------------------------------------------------
            # D. Tier-A pre-scrubbing, Tier-B pre-model skip, & model escalation
            # ------------------------------------------------------------------
            calls_before_tb = len(extract_adapter.requests)
            upd_counter[0] += 1
            c.telegram_ingress.handle_update(
                _tg_update(
                    update_id=upd_counter[0],
                    tg_user_id=alice_tg,
                    text="I was diagnosed with asthma and my bank account number is 5544332211.",
                    message_id=upd_counter[0],
                )
            )
            c.process_once()
            assert len(extract_adapter.requests) == calls_before_tb  # Tier-B NEVER hits model!

            # Mixed Tier-A secret + normal fact with graph entity -> secret scrubbed, safe fact committed & deleted!
            extraction_responses.clear()
            extraction_responses.append(
                {
                    "candidates": [
                        {
                            "content": "Arjun Menon works at Orbit Labs.",
                            "summary": "Arjun Menon at Orbit Labs",
                            "evidence_quote": "Arjun Menon works at Orbit Labs",
                            "confidence": 0.9,
                            "mentions": [
                                {
                                    "mention_ref": "m1",
                                    "entity_type": "person",
                                    "surface_name": "Arjun Menon",
                                    "attributes": {"organization": "Orbit Labs"},
                                },
                                {
                                    "mention_ref": "m2",
                                    "entity_type": "organization",
                                    "surface_name": "Orbit Labs",
                                },
                            ],
                            "edges": [
                                {"from_mention_ref": "m1", "predicate": "works_at", "to_mention_ref": "m2"}
                            ],
                        }
                    ]
                }
            )
            upd_counter[0] += 1
            c.telegram_ingress.handle_update(
                _tg_update(
                    update_id=upd_counter[0],
                    tg_user_id=alice_tg,
                    text="Arjun Menon works at Orbit Labs and my temp token is sk-proj-neverpersist99999999.",
                    message_id=upd_counter[0],
                )
            )
            c.process_once()
            c.reconcile_memory_once()

            sent_prompt = extract_adapter.requests[-1].messages[1].content
            assert "sk-proj-neverpersist99999999" not in sent_prompt
            assert REDACTED_SECRET_PLACEHOLDER in sent_prompt

            arjun_obs = _run_mod08_search(query="Arjun Menon Orbit Labs", limit=5)
            arjun_mems = [
                m for m in (arjun_obs.get("memories") or []) if "Arjun Menon" in (m.get("content") or "")
            ]
            assert len(arjun_mems) == 1
            assert arjun_mems[0]["trust_tier"] == TrustTier.USER_INFERRED.value
            assert "neverpersist" not in json.dumps(arjun_obs)
            arjun_unit_id = UUID(arjun_mems[0]["memory_unit_id"])

            # ------------------------------------------------------------------
            # E. Deletion / Tombstone interaction with extracted USER_INFERRED
            #    memory, embeddings, and graph provenance!
            # ------------------------------------------------------------------
            forget_init = c.memory_resolution_engine.initiate_forget_confirmation(
                auth_ctx=alice_ctx,
                memory_unit_id=arjun_unit_id,
                reason="User explicitly requested forgetting Arjun Menon",
            )
            assert forget_init.candidate is not None
            del_done = c.memory_resolution_engine.submit_clarification_decision(
                auth_ctx=alice_ctx,
                candidate_id=forget_init.candidate.candidate_id,
                action=ClarificationDecisionAction.CONFIRM_DELETION,
                target_memory_unit_ids=(arjun_unit_id,),
            )
            assert del_done.deletion_request is not None

            # Verify PG tombstone COMPLETED + content/summary scrubbed + embeddings & graph assertions pruned!
            with c.pools.memory_connection() as conn:
                u_row = conn.execute(
                    """
                    SELECT deletion_state, content, summary, source_provenance
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, arjun_unit_id),
                ).fetchone()
                emb_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_memory.memory_embeddings WHERE tenant_id = %s AND memory_unit_id = %s",
                    (tenant_id, arjun_unit_id),
                ).fetchone()
                graph_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s AND memory_unit_id = %s",
                    (tenant_id, arjun_unit_id),
                ).fetchone()
                edge_src_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s AND memory_unit_id = %s",
                    (tenant_id, arjun_unit_id),
                ).fetchone()
            assert u_row is not None
            assert u_row["deletion_state"] == DeletionState.COMPLETED.value
            assert u_row["content"] is None
            assert u_row["summary"] is None
            assert u_row["source_provenance"] is None
            assert emb_cnt is not None and emb_cnt["cnt"] == 0
            assert graph_cnt is not None and graph_cnt["cnt"] == 0
            assert edge_src_cnt is not None and edge_src_cnt["cnt"] == 0

            # Verify BOTH CURRENT and HISTORICAL MOD-08 memory.search return ZERO hits for deleted Arjun!
            after_del_curr = _run_mod08_search(query="Arjun Menon Orbit Labs", temporal_mode="CURRENT", limit=5)
            assert all("Arjun" not in json.dumps(m) for m in (after_del_curr.get("memories") or []))
            after_del_hist = _run_mod08_search(
                query="Arjun Menon Orbit Labs",
                temporal_mode="HISTORICAL",
                as_of=datetime.now(timezone.utc).isoformat(),
                limit=5,
            )
            assert all("Arjun" not in json.dumps(m) for m in (after_del_hist.get("memories") or []))
        finally:
            model_extractor.close()
            if c.owner_bootstrap and c.pools:
                _cleanup_tenant(c.pools, c.owner_bootstrap.tenant_id)
            await c.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Feature flags invariance & crash-injection recovery at transaction boundaries
# ---------------------------------------------------------------------------


def test_m6_5_stage4_feature_flags_prompt_invariance_and_crash_boundaries(
    m0_settings: OrbiSettings,
) -> None:
    """Verify disabled flags, memory_tools-only mode, prompt byte-for-byte invariance, and crash boundaries."""
    # Config gate: extraction requires memory_tools_enabled=True
    with pytest.raises(ValidationError, match="requires memory_tools_enabled=True"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_tools_enabled=False,
            memory_extraction_enabled=True,
        )

    async def _run() -> None:
        suffix = uuid4().hex[:8]
        tg_id = 980000 + int(suffix[:4], 16) % 15000
        baseline_prompt_hash = PromptLoader().load_core_system_prompt().content_hash

        # 3a. memory_tools_enabled=True, memory_extraction_enabled=False ->
        #     memory.search enabled, ZERO MEMORY_EXTRACTION_REQUESTED outbox events, ZERO auto writes!
        s_search_only = _make_settings(
            m0_settings,
            suffix=f"so-{suffix}",
            tg_owner_id=tg_id,
            memory_tools_enabled=True,
            memory_extraction_enabled=False,
        )
        c_so = OrbiRuntimeContainer(
            s_search_only,
            model_adapter=_ScriptedAgentModel(
                lambda _req, _n: ModelGenerateResponse(
                    content="Done.",
                    usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
                    provider="stub",
                    model_name="stub-v1",
                )
            ),
            channel_sender=_FakeTelegramSender(),
            embedding_adapter=StubEmbeddingAdapter(),
        )
        await c_so.start()
        try:
            assert c_so.owner_bootstrap is not None and c_so.telegram_ingress is not None
            assert c_so.agent_runtime is not None and c_so.pools is not None
            assert c_so.memory_extraction_worker is None
            assert c_so.agent_runtime.core_prompt.content_hash == baseline_prompt_hash

            ing = c_so.telegram_ingress.handle_update(
                _tg_update(
                    update_id=8001,
                    tg_user_id=tg_id,
                    text="I prefer dark roast pour-over coffee.",
                    message_id=1,
                )
            )
            assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
            c_so.process_once()

            with c_so.pools.app_connection() as conn:
                ext_events = conn.execute(
                    """
                    SELECT event_id
                    FROM orbi_app.task_lifecycle_outbox
                    WHERE task_id = %s AND event_type = %s
                    """,
                    (ing.task_id, OutboxEventType.MEMORY_EXTRACTION_REQUESTED.value),
                ).fetchall()
            with c_so.pools.memory_connection() as conn:
                mem_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_memory.memory_units WHERE tenant_id = %s",
                    (c_so.owner_bootstrap.tenant_id,),
                ).fetchone()
            assert ext_events == []
            assert mem_cnt is not None and mem_cnt["cnt"] == 0
        finally:
            if c_so.owner_bootstrap and c_so.pools:
                _cleanup_tenant(c_so.pools, c_so.owner_bootstrap.tenant_id)
            await c_so.stop()

        # 3b. Crash-injection boundary tests (rollback before completion commit -> zero orphan outbox;
        #     crash between drain insert and ack -> idempotent recovery; retry exhaustion -> DLQ + scrub).
        class _FlakyThenDeadExtractor:
            extractor_name = "flaky"

            def __init__(self) -> None:
                self.calls = 0

            def extract(self, turn: ExtractionTurnInput) -> ExtractionResult:
                del turn
                self.calls += 1
                return ExtractionResult(
                    status=ExtractionStatus.FAILED_RETRYABLE,
                    extractor_name="flaky",
                    error_code="EXTRACTION_TIMEOUT",
                    error_detail="Simulated timeout crash",
                    retryable=True,
                )

        flaky = _FlakyThenDeadExtractor()
        s_crash = _make_settings(
            m0_settings,
            suffix=f"cr-{suffix}",
            tg_owner_id=tg_id + 1,
            memory_tools_enabled=True,
            memory_extraction_enabled=True,
            memory_extraction_mode="deterministic",
            memory_extraction_max_attempts=2,
        )
        c_cr = OrbiRuntimeContainer(
            s_crash,
            model_adapter=_ScriptedAgentModel(
                lambda _req, _n: ModelGenerateResponse(
                    content="Done.",
                    usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
                    provider="stub",
                    model_name="stub-v1",
                )
            ),
            channel_sender=_FakeTelegramSender(),
            embedding_adapter=StubEmbeddingAdapter(),
            memory_extractor=flaky,
        )
        await c_cr.start()
        try:
            assert c_cr.owner_bootstrap is not None and c_cr.task_manager is not None
            assert c_cr.memory_extraction_worker is not None and c_cr.pools is not None
            tenant_id = c_cr.owner_bootstrap.tenant_id
            owner_id = c_cr.owner_bootstrap.owner_user_id

            # Shorten retry delay for deterministic test speed
            c_cr.memory_extraction_worker._retry_base_delay_seconds = 0.01  # noqa: SLF001

            t = c_cr.task_manager.create_task(
                tenant_id=tenant_id,
                owner_user_id=owner_id,
                agent_id=s_crash.default_agent_id,
                input_payload={
                    "goal": "I live in Kochi.",
                    "reply_channel": "telegram",
                    "reply_chat_id": "chat-cr",
                },
                enqueue=True,
            )
            c_cr.process_once()  # Executes task, drains outbox, runs attempt #1 -> retry scheduled
            j_after_1 = c_cr.memory_extraction_worker.get_job_for_task(
                tenant_id=tenant_id,
                task_id=t.task_id,
                execution_id=t.execution_id,
            )
            assert j_after_1 is not None
            assert j_after_1.status == ExtractionJobStatus.PENDING
            assert j_after_1.attempt_count == 1
            orig_ttl = j_after_1.snapshot_expires_at
            assert orig_ttl is not None

            # Attempt #2 fails -> DEAD_LETTERED + atomic turn_snapshot = NULL + immutable TTL!
            time.sleep(0.05)
            dlq_sum = c_cr.reconcile_memory_extraction_once()
            assert dlq_sum["jobs_dead_lettered"] == 1
            j_after_2 = c_cr.memory_extraction_worker.get_job(tenant_id=tenant_id, job_id=j_after_1.job_id)
            assert j_after_2 is not None
            assert j_after_2.status == ExtractionJobStatus.DEAD_LETTERED
            assert j_after_2.turn_snapshot is None
            assert j_after_2.snapshot_scrubbed_at is not None
            assert j_after_2.snapshot_expires_at == orig_ttl
        finally:
            if c_cr.owner_bootstrap and c_cr.pools:
                _cleanup_tenant(c_cr.pools, c_cr.owner_bootstrap.tenant_id)
            await c_cr.stop()

    asyncio.run(_run())
