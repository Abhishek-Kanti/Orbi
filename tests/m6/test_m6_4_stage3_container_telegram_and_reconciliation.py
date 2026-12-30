"""M6.4 Stage 3 tests: Container wiring, OpenFGA provisioning, bounded reconciliation, and opt-in Telegram activation."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest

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
    TokenUsage,
)
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.modules.mod10_memory import (
    DeletionState,
    EmbeddingSpaceIdentity,
    EmbeddingSyncState,
    EmbeddingUnavailableError,
    MemoryAuthContext,
    StubEmbeddingAdapter,
    VisibilityScope,
)
from orbi.modules.mod18_delivery import ChannelSenderPort
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    default_memory_resource_for_user,
)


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
        mid = f"tg-msg-{len(self.sent_messages) + 1}"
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
        return "stub-m64-s3"

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        return self._handler(request, len(self.requests))


class _FlakyCloseableEmbeddingAdapter:
    """Embedding adapter whose calls fail while `fail_mode=True` and tracks `.close()`."""

    def __init__(self, *, fail_mode: bool = True) -> None:
        self._base = StubEmbeddingAdapter()
        self.fail_mode = fail_mode
        self.closed = False

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._base.identity

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if self.fail_mode:
            raise EmbeddingUnavailableError("simulated provider outage")
        return self._base.embed_documents(texts)

    def embed_query(self, text: str) -> list[float]:
        if self.fail_mode:
            raise EmbeddingUnavailableError("simulated provider outage")
        return self._base.embed_query(text)

    def close(self) -> None:
        self.closed = True


def _isolated_settings(
    base: OrbiSettings,
    *,
    suffix: str,
    tg_owner_id: int,
    memory_tools_enabled: bool,
    enable_background_workers: bool = False,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        database_url=base.database_url,
        openfga_api_url=base.openfga_api_url,
        openfga_store_name=f"m64s3-{suffix}",
        openfga_timeout_seconds=base.openfga_timeout_seconds,
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"oci-m64s3-{suffix}",
        default_agent_id=f"orbi_m64s3_{suffix}",
        owner_tenant_slug=f"m64s3-tenant-{suffix}",
        owner_user_handle=f"m64s3-owner-{suffix}",
        owner_display_name="M64S3 Owner",
        telegram_enabled=False,
        telegram_owner_user_id=tg_owner_id,
        memory_tools_enabled=memory_tools_enabled,
        enable_background_workers=enable_background_workers,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.2,
        delivery_max_attempts=3,
        allow_sensitive_tool_approvals=False,
    )


def _private_tg_update(
    *,
    update_id: int,
    tg_user_id: int,
    chat_id: int,
    text: str,
    message_id: int = 10,
) -> dict:
    return {
        "update_id": update_id,
        "message": {
            "message_id": message_id,
            "date": 1763596800,
            "chat": {"id": chat_id, "type": "private"},
            "from": {
                "id": tg_user_id,
                "is_bot": False,
                "first_name": "User",
                "username": f"user_{tg_user_id}",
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


def test_m6_4_stage3_disabled_vs_enabled_startup_openfga_resilience_and_shutdown(
    m0_settings: OrbiSettings,
) -> None:
    """Verify disabled default preserves M5 behavior, enabled wires ONLY memory.search + OpenFGA, survives provider outage, and shuts down cleanly."""
    # 1. Disabled default (memory_tools_enabled=False)
    suf_off = uuid4().hex[:8]
    tg_off = 9100000 + int(suf_off[:4], 16)
    set_off = _isolated_settings(
        m0_settings, suffix=suf_off, tg_owner_id=tg_off, memory_tools_enabled=False
    )
    c_off = OrbiRuntimeContainer(set_off, channel_sender=_FakeTelegramSender())

    async def _run_off() -> None:
        await c_off.start()
        try:
            assert c_off.memory_store is None
            assert c_off.memory_retriever is None
            assert c_off.embedding_adapter is None
            assert c_off.owner_bootstrap is not None
            assert c_off.owner_bootstrap.memory_resource_id is None
            assert c_off.agent_registry is not None and c_off.discovery_service is not None
            agent_off = c_off.agent_registry.get_agent_definition(set_off.default_agent_id)
            assert agent_off is not None
            assert agent_off.configured_tool_ids == (
                UTILITY_GET_CURRENT_TIME_ID,
                NOTES_LIST_NOTES_ID,
                NOTES_ADD_NOTE_ID,
            )
            disc_off = c_off.discovery_service.discover_tools_for_agent(
                tenant_id=c_off.owner_bootstrap.tenant_id,
                user_id=c_off.owner_bootstrap.owner_user_id,
                agent_id=set_off.default_agent_id,
                instance_id=set_off.instance_id,
            )
            assert MEMORY_SEARCH_ID not in {t.tool_id for t in disc_off.authorized_tools}
            assert c_off.reconcile_memory_once() == {"enabled": False}
            ready_off = c_off.check_readiness()
            assert ready_off["ready"] is True
            assert ready_off["components"]["memory_tools_enabled"] is False
            assert ready_off["components"]["memory_retriever_ready"] is False

            # Telegram ingress does NOT add memory.search resource when disabled.
            assert c_off.telegram_ingress is not None and c_off.task_manager is not None
            ing_off = c_off.telegram_ingress.handle_update(
                _private_tg_update(update_id=int(suf_off[:6], 16), tg_user_id=tg_off, chat_id=tg_off, text="hi")
            )
            assert ing_off.outcome == IngressOutcome.ACCEPTED and ing_off.task_id is not None
            task_off = c_off.task_manager.require_task(ing_off.task_id)
            assert MEMORY_SEARCH_ID not in task_off.input_payload["tool_target_resources"]
            assert c_off.pools is not None
            _cleanup_tenant(c_off.pools, c_off.owner_bootstrap.tenant_id)
        finally:
            await c_off.stop()

    asyncio.run(_run_off())

    # 2. Enabled (memory_tools_enabled=True) WITH failing embedding provider & background workers active!
    suf_on = uuid4().hex[:8]
    tg_on = 9200000 + int(suf_on[:4], 16)
    set_on = _isolated_settings(
        m0_settings,
        suffix=suf_on,
        tg_owner_id=tg_on,
        memory_tools_enabled=True,
        enable_background_workers=True,
    )
    failing_embed = _FlakyCloseableEmbeddingAdapter(fail_mode=True)
    c_on = OrbiRuntimeContainer(
        set_on,
        channel_sender=_FakeTelegramSender(),
        embedding_adapter=failing_embed,
    )

    async def _run_enabled_lifecycle() -> None:
        await c_on.start()
        try:
            assert c_on.is_started is True
            assert c_on.memory_store is not None
            assert c_on.memory_resolution_engine is not None
            assert c_on.memory_retriever is not None
            assert c_on.owner_bootstrap is not None
            expected_mem_res = default_memory_resource_for_user(c_on.owner_bootstrap.owner_user_id)
            assert c_on.owner_bootstrap.memory_resource_id == expected_mem_res

            assert c_on.agent_registry is not None and c_on.discovery_service is not None
            agent_on = c_on.agent_registry.get_agent_definition(set_on.default_agent_id)
            assert agent_on is not None
            assert MEMORY_SEARCH_ID in agent_on.configured_tool_ids
            # Write tools MUST remain deferred/unexposed!
            assert MEMORY_REMEMBER_ID not in agent_on.configured_tool_ids
            assert MEMORY_FORGET_ID not in agent_on.configured_tool_ids

            # OpenFGA Stage-1 discovery exposes ONLY memory.search (never remember/forget).
            disc_on = c_on.discovery_service.discover_tools_for_agent(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                user_id=c_on.owner_bootstrap.owner_user_id,
                agent_id=set_on.default_agent_id,
                instance_id=set_on.instance_id,
            )
            discovered_ids = {t.tool_id for t in disc_on.authorized_tools}
            assert MEMORY_SEARCH_ID in discovered_ids
            assert MEMORY_REMEMBER_ID not in discovered_ids
            assert MEMORY_FORGET_ID not in discovered_ids

            # Verify OpenFGA resource tuples for owner memory resource.
            assert c_on.authz_service is not None
            res_tuples = c_on.authz_service.read_object_tuples(obj=f"resource:{expected_mem_res}")
            res_pairs = {(t.user, t.relation) for t in res_tuples}
            assert (f"tenant:{c_on.owner_bootstrap.tenant_id}", "tenant") in res_pairs
            assert (f"user:{c_on.owner_bootstrap.owner_user_id}", "owner") in res_pairs

            # Allow one background reconciler tick to run while loop is active.
            await asyncio.sleep(0.15)
            # Readiness stays healthy even when embedding provider is unavailable!
            ready_on = c_on.check_readiness()
            assert ready_on["ready"] is True
            assert ready_on["components"]["memory_tools_enabled"] is True
            assert ready_on["components"]["memory_retriever_ready"] is True
            assert ready_on["components"]["workers"] is True
            assert c_on.pools is not None
            _cleanup_tenant(c_on.pools, c_on.owner_bootstrap.tenant_id)
        finally:
            await c_on.stop()

    asyncio.run(_run_enabled_lifecycle())

    # Graceful shutdown closes embedding adapter and clears memory references.
    assert failing_embed.closed is True
    assert c_on.is_started is False
    assert c_on.memory_store is None
    assert c_on.memory_retriever is None
    assert c_on.embedding_adapter is None


def test_m6_4_stage3_telegram_per_user_resource_mapping_privacy_and_redacted_logs(
    m0_settings: OrbiSettings,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify Telegram ingress binds per-user memory resource strictly from binding.user_id, enforces isolation, and logs no memory content."""
    suf = uuid4().hex[:8]
    tg_alice = 9300000 + int(suf[:4], 16)
    tg_bob = 9400000 + int(suf[:4], 16)
    settings = _isolated_settings(
        m0_settings,
        suffix=suf,
        tg_owner_id=tg_alice,
        memory_tools_enabled=True,
        enable_background_workers=False,
    )
    sender = _FakeTelegramSender()

    def _model_handler(req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
        if not tool_msgs:
            # Verify write tools are never in authorized_tools during live Telegram execution.
            auth_ids = {t.tool_id for t in req.authorized_tools}
            assert MEMORY_SEARCH_ID in auth_ids
            assert MEMORY_REMEMBER_ID not in auth_ids
            assert MEMORY_FORGET_ID not in auth_ids
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id=f"tc-tg-{uuid4().hex[:6]}",
                        tool_id=MEMORY_SEARCH_ID,
                        arguments={"query": "omega-551"},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            )
        obs = json.loads(tool_msgs[-1].content)
        mems = obs.get("memories") or []
        return ModelGenerateResponse(
            content=f"Found {len(mems)} memories: " + "; ".join(m.get("content") or "" for m in mems),
            usage=TokenUsage(prompt_tokens=40, completion_tokens=15, total_tokens=55),
        )

    model = _ScriptedModel(_model_handler)
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=model,
        channel_sender=sender,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    caplog.set_level(logging.INFO)
    asyncio.run(container.start())
    try:
        assert container.owner_bootstrap is not None
        assert container.pools is not None
        assert container.authz_service is not None
        assert container.binding_repo is not None
        assert container.memory_store is not None
        assert container.telegram_ingress is not None
        assert container.task_manager is not None

        tenant_id = container.owner_bootstrap.tenant_id
        alice_id = container.owner_bootstrap.owner_user_id

        # Provision second household member Bob with his own Telegram binding & memory resource.
        bob_id = uuid4()
        with container.pools.app_connection() as conn:
            conn.execute(
                "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Bob', 'ACTIVE')",
                (bob_id, f"bob-{suf}"),
            )
            conn.execute(
                "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
                (tenant_id, bob_id),
            )
        container.authz_service.register_entity_tuples(
            writes=[
                TupleKey(user=f"user:{bob_id}", relation="member", object=f"tenant:{tenant_id}"),
                TupleKey(
                    user=f"user:{bob_id}",
                    relation="allowed_user",
                    object=f"agent:{settings.default_agent_id}",
                ),
            ],
            actor="test:m6_4_s3",
        )
        bob_mem_res = provision_user_memory_search_access(
            container.authz_service,
            tenant_id=tenant_id,
            user_id=bob_id,
            agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            actor="test:m6_4_s3",
        )
        assert bob_mem_res == default_memory_resource_for_user(bob_id)
        assert bob_mem_res != container.owner_bootstrap.memory_resource_id

        container.binding_repo.upsert_binding(
            tenant_id=tenant_id,
            user_id=bob_id,
            channel="telegram",
            external_user_id=str(tg_bob),
            external_chat_id=str(tg_bob),
            status=BindingStatus.ACTIVE,
        )

        # Seed Alice's private secret and shared household memory.
        private_secret = "ALICE_PRIVATE_VAULT_SECRET_OMEGA_551_DO_NOT_LOG"
        container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            summary="Alice private vault",
            content=f"Private secret {private_secret} omega-551.",
        )
        container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            summary="Shared wifi",
            content="Shared household WiFi password omega-551-guest.",
        )
        container.reconcile_memory_once()

        # Bob sends Telegram message -> resource mapped strictly to Bob's own memory_user_<bob>.
        upd_bob = _private_tg_update(
            update_id=int(suf[:6], 16) + 101,
            tg_user_id=tg_bob,
            chat_id=tg_bob,
            text="What is our omega-551 info?",
        )
        ing_bob = container.telegram_ingress.handle_update(upd_bob)
        assert ing_bob.outcome == IngressOutcome.ACCEPTED and ing_bob.task_id is not None
        task_bob = container.task_manager.require_task(ing_bob.task_id)
        assert task_bob.input_payload["tool_target_resources"][MEMORY_SEARCH_ID] == bob_mem_res

        container.process_once()
        assert len(sender.sent_messages) == 1
        bob_reply = sender.sent_messages[0]["text"]
        assert "omega-551-guest" in bob_reply
        assert private_secret not in bob_reply

        # Verify operational logs never contain private memory text.
        joined_logs = "\n".join(r.getMessage() for r in caplog.records)
        assert private_secret not in joined_logs

        _cleanup_tenant(container.pools, tenant_id)
    finally:
        asyncio.run(container.stop())


def test_m6_4_stage3_bounded_independent_reconciliation_failure_retry_and_lock(
    m0_settings: OrbiSettings,
) -> None:
    """Verify ACL, embedding, and deletion reconcilers fail independently, retry cleanly, avoid overlap, and never block tasks."""
    suf = uuid4().hex[:8]
    tg_owner = 9500000 + int(suf[:4], 16)
    settings = _isolated_settings(
        m0_settings,
        suffix=suf,
        tg_owner_id=tg_owner,
        memory_tools_enabled=True,
        enable_background_workers=False,
    )
    flaky_embed = _FlakyCloseableEmbeddingAdapter(fail_mode=True)
    sender = _FakeTelegramSender()

    def _simple_reply(_req: ModelGenerateRequest, _n: int) -> ModelGenerateResponse:
        return ModelGenerateResponse(
            content="Task processed despite embedding outage.",
            usage=TokenUsage(prompt_tokens=15, completion_tokens=10, total_tokens=25),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModel(_simple_reply),
        channel_sender=sender,
        embedding_adapter=flaky_embed,
    )
    asyncio.run(container.start())
    try:
        assert container.owner_bootstrap is not None
        assert container.memory_store is not None
        assert container.pools is not None
        assert container.telegram_ingress is not None

        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        ctx_owner = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=owner_id,
            actor_principal=format_ref("user", owner_id),
        )

        # Create 2 memories while embedding provider is failing:
        # u_keep stays pending embedding; u_del is marked for deletion so deletion reconciler must finish it!
        u_keep = container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=owner_id,
            summary="Keep memory",
            content="Retryable embedding sync memory note sigma-909.",
        )
        u_del = container.memory_store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=owner_id,
            summary="Delete memory",
            content="Soon deleted memory sigma-909.",
        )
        container.memory_store.mark_memory_pending_deletion(
            auth_ctx=ctx_owner,
            memory_unit_id=u_del.memory_unit_id,
        )

        # 1. Reconcile pass 1 while embedding provider is DOWN:
        # Make pending embedding event immediately due (no backoff wait).
        with container.pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET next_attempt_at = now() - interval '1 second'
                WHERE tenant_id = %s AND status = 'PENDING'
                """,
                (tenant_id,),
            )
        rec1 = container.reconcile_memory_once(batch_size=10)
        assert rec1["enabled"] is True
        assert rec1["skipped_busy"] is False
        assert rec1["embeddings"]["failed"] >= 1
        # Deletion reconciliation STILL completed independently despite embedding outage!
        assert rec1["deletions"]["completed"] >= 1
        del_unit = container.memory_store.get_memory_unit(u_del.memory_unit_id)
        assert del_unit is not None and del_unit.deletion_state == DeletionState.COMPLETED

        # 2. Normal Telegram task execution + delivery is NEVER blocked by embedding outage!
        ing = container.telegram_ingress.handle_update(
            _private_tg_update(
                update_id=int(suf[:6], 16) + 202,
                tg_user_id=tg_owner,
                chat_id=tg_owner,
                text="Hello while embeddings are down",
            )
        )
        assert ing.outcome == IngressOutcome.ACCEPTED
        proc = container.process_once()
        assert proc["tasks_executed"] == 1
        assert len(sender.sent_messages) == 1

        # 3. Non-overlapping lock prevents concurrent reconciliation races.
        assert container._memory_reconcile_lock.acquire(blocking=False) is True
        try:
            busy_res = container.reconcile_memory_once()
            assert busy_res == {"enabled": True, "skipped_busy": True}
        finally:
            container._memory_reconcile_lock.release()

        # 4. Provider recovers -> retry pass indexes u_keep cleanly!
        flaky_embed.fail_mode = False
        with container.pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET next_attempt_at = now() - interval '1 second'
                WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'UPSERT'
                """,
                (tenant_id, u_keep.memory_unit_id),
            )
        rec2 = container.reconcile_memory_once(batch_size=10)
        assert rec2["embeddings"]["indexed"] == 1
        assert rec2["embeddings"]["failed"] == 0
        kept_unit = container.memory_store.get_memory_unit(u_keep.memory_unit_id)
        assert kept_unit is not None and kept_unit.embedding_sync_state == EmbeddingSyncState.INDEXED

        _cleanup_tenant(container.pools, tenant_id)
    finally:
        asyncio.run(container.stop())
