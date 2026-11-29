"""M7 Stage 2A tests: Memory clarification reconciliation, standalone async delivery,
payload contracts, rate limiting, crash recovery, anti-resurrection, and honest failure notices.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest
from aiogram.types import Update

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.modules.mod01_telegram import (
    TELEGRAM_CALLBACK_MAX_BYTES,
    IngressOutcome,
    build_inline_keyboard,
    decode_callback_data,
    encode_option_callback,
    format_telegram_messages,
)
from orbi.modules.mod03_tasks import (
    InteractionAuthorizationError,
    InteractionStatus,
    InteractionType,
    OutboxEventType,
    PresentationKind,
    TaskStatus,
)
from orbi.modules.mod04_runtime import StubModelAdapter
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ClarificationCandidateStatus,
    ClarificationDecisionAction,
    ClarificationOperation,
    DeletionState,
    EntityCandidateOption,
    EntityResolutionOutcome,
    ExtractedCandidateDraft,
    ExtractionResult,
    ExtractionStatus,
    ExtractionTurnInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    ProvisionalEntityMention,
    ResolutionOutcome,
    ResolvedEntityMention,
    TrustTier,
    VisibilityScope,
    assess_memory_sensitivity,
)
from orbi.modules.mod18_delivery import ContentFormat, DeliveryStatus, InteractionPresentation


def _settings(**overrides: Any) -> OrbiSettings:
    defaults: dict[str, Any] = {
        "model_provider": "stub",
        "model_name": "stub-v1",
        "openfga_store_name": f"orbi-s2a-{uuid4().hex[:8]}",
        "telegram_enabled": False,
        "enable_background_workers": False,
        "telegram_owner_user_id": None,
        "memory_tools_enabled": True,
        "memory_curation_enabled": False,
        "memory_extraction_enabled": True,
        "memory_extraction_mode": "deterministic",
        "memory_clarification_ttl_seconds": 86400,
        "memory_clarification_max_open_per_user": 1,
        "embedding_provider": "stub",
        "allow_sensitive_tool_approvals": False,
    }
    defaults.update(overrides)
    return OrbiSettings(_env_file=None, **defaults)


class _RecordingTelegramSender:
    """In-memory Telegram sender recording messages, inline keyboards, edits, and callback acks."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.edits: list[dict[str, Any]] = []
        self.callback_acks: list[dict[str, Any]] = []
        self._next_msg_id = 8000

    @property
    def channel_name(self) -> str:
        return "telegram"

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> str:
        self._next_msg_id += 1
        chunks = format_telegram_messages(text, content_format=content_format)
        markup = build_inline_keyboard(presentation)
        self.sent.append(
            {
                "message_id": str(self._next_msg_id),
                "chat_id": chat_id,
                "raw_text": text,
                "chunks": chunks,
                "reply_to_message_id": reply_to_message_id,
                "presentation": presentation,
                "reply_markup": markup,
                "content_format": content_format,
            }
        )
        return str(self._next_msg_id)

    def edit_message(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> bool:
        chunks = format_telegram_messages(text, content_format=content_format)
        markup = build_inline_keyboard(presentation)
        self.edits.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "raw_text": text,
                "chunks": chunks,
                "presentation": presentation,
                "reply_markup": markup,
            }
        )
        return True

    def answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> bool:
        self.callback_acks.append(
            {
                "callback_query_id": callback_query_id,
                "text": text,
                "show_alert": show_alert,
            }
        )
        return True


class _StaticMemoryExtractor:
    """Deterministic test extractor returning preconfigured drafts."""

    def __init__(self, drafts: list[ExtractedCandidateDraft]) -> None:
        self._drafts = list(drafts)

    def extract(self, turn_input: ExtractionTurnInput) -> ExtractionResult:
        return ExtractionResult(
            status=ExtractionStatus.EXTRACTED,
            candidates=tuple(self._drafts),
        )


def _run_async(coro: Any) -> Any:
    return asyncio.run(coro)


def _clean_stale_pending_queues(container: OrbiRuntimeContainer) -> None:
    """Clear leftover pending rows from prior local DB test runs so Stage 2A assertions are deterministic."""
    assert container.pools is not None
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PROCESSED', processed_at = now(), updated_at = now()
            WHERE status IN ('PENDING', 'PROCESSING')
            """
        )
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'CANCELLED', updated_at = now()
            WHERE status IN ('QUEUED', 'RUNNING')
            """
        )
    with container.pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_resolution_candidates
            SET status = 'EXPIRED', resolution_reason = 'TEST_CLEANUP', updated_at = now()
            WHERE status = 'PENDING_CLARIFICATION'
            """
        )


def _create_completed_task(
    container: OrbiRuntimeContainer,
    *,
    tenant_id: UUID,
    user_id: UUID,
    chat_id: str = "555001",
    user_text: str = "hello",
) -> UUID:
    assert container.task_manager is not None
    task = container.task_manager.create_task(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        agent_id=container.settings.default_agent_id,
        title="Stage 2A test task",
        input_payload={
            "user_text": user_text,
            "reply_channel": "telegram",
            "reply_chat_id": chat_id,
            "reply_to_message_id": 101,
        },
    )
    claimed = container.task_manager.claim_next_task(worker_id="stage2a-worker")
    assert claimed is not None and claimed.task.task_id == task.task_id
    container.task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id="stage2a-worker",
        claim_epoch=claimed.claim_epoch,
        result_payload={"final_answer": "Done."},
    )
    return task.task_id


def _drain_deliveries(container: OrbiRuntimeContainer, *, max_count: int = 20) -> int:
    assert container.delivery_service is not None
    delivered = 0
    for _ in range(max_count):
        rec = container.delivery_service.deliver_next_pending(worker_id="stage2a-deliv")
        if rec is None:
            break
        delivered += 1
    return delivered


def _create_second_member(
    container: OrbiRuntimeContainer,
    *,
    tenant_id: UUID,
    telegram_user_id: int,
    handle: str,
) -> UUID:
    assert container.pools is not None and container.binding_repo is not None and container.authz_service is not None
    second_user_id = uuid4()
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (second_user_id, handle, f"User {handle}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'MEMBER')
            """,
            (tenant_id, second_user_id),
        )
    container.binding_repo.upsert_binding(
        tenant_id=tenant_id,
        user_id=second_user_id,
        channel="telegram",
        external_user_id=str(telegram_user_id),
        external_chat_id=str(telegram_user_id),
    )
    container.authz_service.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", second_user_id),
                relation="member",
                object=format_ref("tenant", tenant_id),
            ),
        ],
        actor="test:stage2a",
    )
    return second_user_id


_UPDATE_SEQ = 100_000_000 + int(uuid4().int % 800_000_000)


def _tap_button_by_option_id(
    container: OrbiRuntimeContainer,
    *,
    sender: _RecordingTelegramSender,
    telegram_user_id: int,
    chat_id: int,
    interaction_id: UUID,
    option_id: str,
    version: int = 1,
) -> Any:
    global _UPDATE_SEQ
    assert container.telegram_ingress is not None
    cb_data = encode_option_callback(
        interaction_id=interaction_id,
        interaction_version=version,
        option_id=option_id,
    )
    assert len(cb_data.encode("utf-8")) <= TELEGRAM_CALLBACK_MAX_BYTES
    parsed = decode_callback_data(cb_data)
    assert parsed is not None and parsed.option_id == option_id
    _UPDATE_SEQ += 1
    upd = Update.model_validate(
        {
            "update_id": _UPDATE_SEQ,
            "callback_query": {
                "id": f"cbq-{uuid4().hex[:10]}",
                "from": {
                    "id": telegram_user_id,
                    "is_bot": False,
                    "first_name": "Tester",
                },
                "chat_instance": f"ci-{chat_id}",
                "data": cb_data,
                "message": {
                    "message_id": 9001,
                    "date": 1732400000,
                    "chat": {"id": chat_id, "type": "private"},
                    "text": "Memory clarification prompt",
                },
            },
        }
    )
    return container.telegram_ingress.handle_update(upd)


# ---------------------------------------------------------------------------
# 1. Config & Stage 2A Safety Guardrails
# ---------------------------------------------------------------------------


def test_stage2a_config_flags_and_write_tools_remain_locked() -> None:
    """Dedicated ORBI_MEMORY_CURATION_ENABLED defaults False, requires memory_tools_enabled, and Stage 2A keeps write tools locked."""
    default_cfg = OrbiSettings(_env_file=None)
    assert default_cfg.memory_curation_enabled is False
    assert default_cfg.memory_clarification_ttl_seconds == 86400
    assert default_cfg.memory_clarification_max_open_per_user == 1
    assert default_cfg.allow_sensitive_tool_approvals is False

    with pytest.raises(ValueError, match="memory_curation_enabled=True requires memory_tools_enabled=True"):
        OrbiSettings(_env_file=None, memory_tools_enabled=False, memory_curation_enabled=True)

    with pytest.raises(ValueError):
        OrbiSettings(_env_file=None, memory_clarification_ttl_seconds=10)
    with pytest.raises(ValueError):
        OrbiSettings(_env_file=None, memory_clarification_max_open_per_user=0)
    with pytest.raises(ValueError):
        OrbiSettings(_env_file=None, memory_clarification_max_open_per_user=10)

    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-cfg-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            memory_tools_enabled=True,
            memory_curation_enabled=False,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        assert container.tool_registry is not None and container.agent_registry is not None
        assert container.gateway is not None
        assert container.tool_registry.get_tool_definition("memory.search") is not None
        # Stage 2A must NOT enable memory.remember or memory.forget for live execution.
        agent = container.agent_registry.get_agent_definition(container.settings.default_agent_id)
        assert agent is not None
        assert "memory.search" in agent.configured_tool_ids
        assert "memory.remember" not in agent.configured_tool_ids
        assert "memory.forget" not in agent.configured_tool_ids
        from orbi.modules.mod04_runtime.graph import _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS

        assert "memory.remember" in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS
        assert "memory.forget" in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS
        readiness = container.check_readiness()
        assert readiness["components"]["memory_curation_enabled"] is False
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 2. All Five Clarification Operation Types End-to-End via Telegram Callbacks
# ---------------------------------------------------------------------------


def test_stage2a_all_five_clarification_operations_end_to_end() -> None:
    """Validate all 5 clarification operations end-to-end through standalone prompts, MOD-18, Telegram callbacks, and container reconciliation."""
    tg_uid = 710001
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-5ops-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=tg_uid,
            memory_clarification_max_open_per_user=5,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert container.owner_bootstrap is not None
        assert container.memory_resolution_engine is not None
        assert container.memory_store is not None
        assert container.task_manager is not None
        assert container.authz_service is not None

        tenant_id = container.owner_bootstrap.tenant_id
        user_id = container.owner_bootstrap.owner_user_id
        auth_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal=format_ref("user", user_id),
        )
        engine = container.memory_resolution_engine
        store = container.memory_store
        tm = container.task_manager

        # Grant tenant share permission to owner for CONFIRM_SHARE test.
        container.authz_service.register_entity_tuples(
            writes=[
                TupleKey(
                    user=format_ref("user", user_id),
                    relation="member",
                    object=format_ref("tenant", tenant_id),
                )
            ],
            actor="test:stage2a",
        )

        # ---- (1) MEMORY_RESOLUTION (SUPERSEDE_SUCCESSION) ----
        task1 = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(tg_uid))
        old_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User lives in Bengaluru",
                summary="Lives in Bengaluru",
                subject_entity_ids=("person:owner",),
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task1,
            ),
        )
        assert old_res.outcome == ResolutionOutcome.CREATE and old_res.memory_unit is not None
        old_unit_id = old_res.memory_unit.memory_unit_id

        # Lower-trust USER_INFERRED conflict quarantines to MEMORY_RESOLUTION (cannot silently overwrite!).
        conflict_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User moved to Pune",
                summary="Moved to Pune",
                subject_entity_ids=("person:owner",),
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task1,
                allow_auto_supersede=False,
            ),
        )
        assert conflict_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert conflict_res.candidate is not None
        cand1_id = conflict_res.candidate.candidate_id

        rec_summary = container.reconcile_memory_once()
        assert rec_summary["clarification_dispatch"]["dispatched"] >= 1
        _drain_deliveries(container)

        cand1 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1 is not None and cand1.interaction_id is not None
        inter1 = tm.get_interaction(cand1.interaction_id)
        assert inter1 is not None
        assert inter1.prompt_payload["presentation_kind"] == PresentationKind.CLARIFICATION.value
        assert inter1.prompt_payload["title"] == "Clarify Memory Update"
        # Standalone prompt MUST NOT suspend the completed task!
        t1_after = tm.require_task(task1)
        assert t1_after.status == TaskStatus.COMPLETED
        assert t1_after.active_interaction_id is None

        tap1 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand1.interaction_id,
            option_id="supersede_new",
        )
        assert tap1.outcome == IngressOutcome.ACCEPTED

        rec1 = container.reconcile_memory_once()
        assert rec1["clarifications"]["applied"] >= 1
        cand1_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1_done is not None
        assert cand1_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand1_done.resolved_memory_unit_id is not None
        old_after = store.get_memory_unit(old_unit_id)
        assert old_after is not None and old_after.superseded_by == cand1_done.resolved_memory_unit_id
        assert old_after.recorded_to is not None

        # ---- (2) CONFIRM_SHARE ----
        task2 = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(tg_uid))
        share_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="Family WiFi router sits in the hallway",
                summary="WiFi router in hallway",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=False,
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task2,
            ),
        )
        assert share_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION and share_res.candidate is not None
        cand2_id = share_res.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand2 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand2_id)
        assert cand2 is not None and cand2.interaction_id is not None
        inter2 = tm.get_interaction(cand2.interaction_id)
        assert inter2 is not None and inter2.prompt_payload["presentation_kind"] == PresentationKind.CONFIRMATION.value

        tap2 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand2.interaction_id,
            option_id="confirm_share",
        )
        assert tap2.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        cand2_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand2_id)
        assert cand2_done is not None and cand2_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand2_done.resolved_memory_unit_id is not None
        shared_unit = store.get_memory_unit(cand2_done.resolved_memory_unit_id)
        assert shared_unit is not None
        assert shared_unit.visibility_scope == VisibilityScope.SHARED_TENANT
        assert shared_unit.sharing_basis == "EXPLICIT_USER_ACTION"

        # ---- (3) CONFIRM_DELETION ----
        task3 = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(tg_uid))
        del_target_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User likes dark roast espresso",
                summary="Likes dark roast espresso",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task3,
            ),
        )
        assert del_target_res.memory_unit is not None
        del_target_id = del_target_res.memory_unit.memory_unit_id

        forget1 = engine.initiate_forget_confirmation(
            auth_ctx=auth_ctx,
            memory_unit_id=del_target_id,
            source_task_id=task3,
        )
        assert forget1.status == "CONFIRMATION_REQUIRED" and forget1.candidate is not None
        cand3_id = forget1.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand3 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand3_id)
        assert cand3 is not None and cand3.interaction_id is not None

        tap3 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand3.interaction_id,
            option_id="confirm_del",
        )
        assert tap3.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        cand3_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand3_id)
        assert cand3_done is not None
        assert cand3_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand3_done.resolution_reason == "USER_CONFIRMED_DELETION"
        assert cand3_done.resolved_deletion_request_id is not None
        del_req3 = store.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=cand3_done.resolved_deletion_request_id,
        )
        assert del_req3 is not None and del_req3.status == DeletionState.COMPLETED
        deleted_unit = store.get_memory_unit(del_target_id)
        assert deleted_unit is not None
        assert deleted_unit.deletion_state == DeletionState.COMPLETED
        assert deleted_unit.content is None

        # ---- (4) DISAMBIGUATE_DELETION ----
        task4 = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(tg_uid))
        m_a = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User keeps passport in desk drawer",
                summary="Passport in desk drawer",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task4,
            ),
        ).memory_unit
        m_b = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User keeps spare keys in hallway bowl",
                summary="Spare keys in hallway bowl",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task4,
            ),
        ).memory_unit
        assert m_a is not None and m_b is not None

        forget2 = engine.initiate_forget_confirmation(
            auth_ctx=auth_ctx,
            query="keeps",
            source_task_id=task4,
        )
        assert forget2.status == "DISAMBIGUATION_REQUIRED" and forget2.candidate is not None
        cand4_id = forget2.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand4 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand4_id)
        assert cand4 is not None and cand4.interaction_id is not None
        inter4 = tm.get_interaction(cand4.interaction_id)
        assert inter4 is not None and inter4.prompt_payload["presentation_kind"] == PresentationKind.CHOICE.value
        # Identify exact option_id corresponding to m_a.
        opt_for_a = next(
            opt["option_id"]
            for opt in inter4.prompt_payload["options"]
            if opt.get("memory_unit_id") == str(m_a.memory_unit_id)
        )
        tap4 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand4.interaction_id,
            option_id=opt_for_a,
        )
        assert tap4.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        cand4_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand4_id)
        assert cand4_done is not None and cand4_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        unit_a_after = store.get_memory_unit(m_a.memory_unit_id)
        unit_b_after = store.get_memory_unit(m_b.memory_unit_id)
        assert unit_a_after is not None and unit_a_after.deletion_state == DeletionState.COMPLETED
        assert unit_b_after is not None and unit_b_after.deletion_state == DeletionState.ACTIVE

        # ---- (5) DISAMBIGUATE_ENTITY (both existing entity selection AND new entity) ----
        task5 = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(tg_uid))
        seed_ent = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="Priya from college works in Seattle",
                summary="Priya (college) in Seattle",
                subject_entity_ids=("person:priya_college",),
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task5,
                graph_entities=(
                    GraphEntityAssertionInput(
                        entity_id="person:priya_college",
                        entity_type="person",
                        canonical_key="priya_college",
                        label="Priya",
                    ),
                ),
            ),
        )
        assert seed_ent.memory_unit is not None

        pm_priya = ProvisionalEntityMention(
            mention_ref="m1",
            entity_type="person",
            surface_name="Priya",
        )
        ambig_mention = ResolvedEntityMention(
            mention_ref="m1",
            entity_type="person",
            surface_name="Priya",
            outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
            candidate_options=(
                EntityCandidateOption(
                    entity_id="person:priya_college",
                    entity_type="person",
                    display_label="Priya",
                    distinguishing_summary="Priya from college (Seattle)",
                    authorized_source_unit_ids=(seed_ent.memory_unit.memory_unit_id,),
                ),
            ),
            reason="MULTIPLE_CANDIDATE_ENTITIES",
        )
        ent_q = engine.quarantine_ambiguous_entity_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="Priya visited Tokyo last week",
                summary="Priya visited Tokyo",
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task5,
            ),
            provisional_mentions=(pm_priya,),
            ambiguous_mentions=(ambig_mention,),
            resolved_entity_map={},
        )
        assert ent_q.candidate is not None
        cand5_id = ent_q.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand5 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand5_id)
        assert cand5 is not None and cand5.interaction_id is not None
        inter5 = tm.get_interaction(cand5.interaction_id)
        assert inter5 is not None and inter5.prompt_payload["title"] == "Clarify Memory Entity"
        tap5 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand5.interaction_id,
            option_id="ent_0",
        )
        assert tap5.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        cand5_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand5_id)
        assert cand5_done is not None and cand5_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand5_done.resolved_memory_unit_id is not None
        resolved_ent_unit = store.get_memory_unit(cand5_done.resolved_memory_unit_id)
        assert resolved_ent_unit is not None
        assert "person:priya_college" in resolved_ent_unit.subject_entity_ids

        # Also verify RESOLVE_ENTITY_NEW creates a distinct separate entity without merging.
        ent_q_new = engine.quarantine_ambiguous_entity_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="Priya from gym runs marathons",
                summary="Priya (gym) runs marathons",
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task5,
            ),
            provisional_mentions=(pm_priya,),
            ambiguous_mentions=(ambig_mention,),
            resolved_entity_map={},
        )
        assert ent_q_new.candidate is not None
        cand5b_id = ent_q_new.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand5b = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand5b_id)
        assert cand5b is not None and cand5b.interaction_id is not None
        tap5b = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=tg_uid,
            chat_id=tg_uid,
            interaction_id=cand5b.interaction_id,
            option_id="ent_new",
        )
        assert tap5b.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        cand5b_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand5b_id)
        assert cand5b_done is not None and cand5b_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert cand5b_done.resolved_memory_unit_id is not None
        new_ent_unit = store.get_memory_unit(cand5b_done.resolved_memory_unit_id)
        assert new_ent_unit is not None
        assert "person:priya_college" not in new_ent_unit.subject_entity_ids
        assert any(eid.startswith("person:priya") for eid in new_ent_unit.subject_entity_ids)
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 3. Duplicate/Out-of-Order Taps, Unauthorized Responders, Expiry & Idempotency
# ---------------------------------------------------------------------------


def test_stage2a_duplicate_taps_unauthorized_responder_expiry_and_idempotency() -> None:
    """Verify single-use responder enforcement, duplicate tap safety, expiry, and duplicate outbox replay safety."""
    owner_tg = 720001
    other_tg = 720002
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-sec-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=owner_tg,
            memory_clarification_max_open_per_user=2,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert container.owner_bootstrap is not None
        assert container.memory_resolution_engine is not None
        assert container.memory_store is not None
        assert container.task_manager is not None
        assert container.pools is not None

        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        _create_second_member(
            container,
            tenant_id=tenant_id,
            telegram_user_id=other_tg,
            handle=f"member-{uuid4().hex[:6]}",
        )
        auth_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=owner_id,
            actor_principal=format_ref("user", owner_id),
        )
        engine = container.memory_resolution_engine
        store = container.memory_store
        tm = container.task_manager

        task_id = _create_completed_task(container, tenant_id=tenant_id, user_id=owner_id, chat_id=str(owner_tg))
        u1 = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User prefers window seats on trains",
                summary="Window seats on trains",
                subject_entity_ids=("pref:train",),
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task_id,
            ),
        ).memory_unit
        assert u1 is not None
        q1 = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User prefers aisle seats on trains",
                summary="Aisle seats on trains",
                subject_entity_ids=("pref:train",),
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task_id,
                allow_auto_supersede=False,
            ),
        )
        assert q1.candidate is not None
        cand1_id = q1.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand1 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1 is not None and cand1.interaction_id is not None

        # Unauthorized responder in the same tenant MUST be denied with zero mutation!
        unauth_res = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=other_tg,
            chat_id=other_tg,
            interaction_id=cand1.interaction_id,
            option_id="supersede_new",
        )
        assert unauth_res.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
        still_pending = tm.get_interaction(cand1.interaction_id)
        assert still_pending is not None and still_pending.status == InteractionStatus.PENDING

        # Authorized owner taps once, then duplicate-taps same button and taps conflicting option.
        ok_tap = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=cand1.interaction_id,
            option_id="supersede_new",
        )
        assert ok_tap.outcome == IngressOutcome.ACCEPTED

        dup_tap = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=cand1.interaction_id,
            option_id="supersede_new",
        )
        assert dup_tap.outcome == IngressOutcome.ACCEPTED

        out_of_order_tap = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=cand1.interaction_id,
            option_id="cancel",
        )
        assert out_of_order_tap.outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD

        container.reconcile_memory_once()
        cand1_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1_done is not None and cand1_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        resolved_mid = cand1_done.resolved_memory_unit_id
        assert resolved_mid is not None

        # Duplicate reconciliation replay via submit_clarification_decision MUST be idempotent.
        replay = engine.submit_clarification_decision(
            auth_ctx=auth_ctx,
            candidate_id=cand1_id,
            action=ClarificationDecisionAction.COMMIT_SUPERSEDE_SUCCESSION,
            expected_task_id=task_id,
            expected_interaction_id=cand1.interaction_id,
        )
        assert replay.idempotent_replay is True
        assert replay.memory_unit is not None and replay.memory_unit.memory_unit_id == resolved_mid

        # Expired standalone interaction transitions candidate to EXPIRED with zero memory mutation.
        q2 = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User prefers standing desks",
                summary="Standing desks",
                subject_entity_ids=("pref:train",),
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task_id,
                allow_auto_supersede=False,
            ),
        )
        assert q2.candidate is not None
        cand2_id = q2.candidate.candidate_id
        past_expiry = datetime.now(timezone.utc) - timedelta(minutes=5)
        cand2_bound, inter2_id = engine.open_standalone_clarification_interaction(
            task_manager=tm,
            tenant_id=tenant_id,
            candidate_id=cand2_id,
            task_id=task_id,
            expires_at=past_expiry,
        )
        assert cand2_bound.interaction_id == inter2_id
        tm.reconcile_stale_state()
        rec_exp = container.reconcile_memory_once()
        assert rec_exp["clarifications"]["expired"] >= 1
        cand2_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand2_id)
        assert cand2_after is not None and cand2_after.status == ClarificationCandidateStatus.EXPIRED
        assert cand2_after.resolved_memory_unit_id is None
        inter2_after = tm.get_interaction(inter2_id)
        assert inter2_after is not None and inter2_after.status == InteractionStatus.EXPIRED
        # Verify expired tap is rejected cleanly.
        late_tap = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=inter2_id,
            option_id="supersede_new",
        )
        assert late_tap.outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD
        assert store.get_memory_unit(resolved_mid) is not None
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 4. Rate Limiting, FIFO Queue Progression & Crash-Unlinked Recovery
# ---------------------------------------------------------------------------


def test_stage2a_rate_limit_fifo_queue_and_crash_binding_recovery() -> None:
    """Enforce max_open_per_user=1 FIFO queue progression and recover crash-unlinked interactions without duplicates."""
    owner_tg = 730001
    second_tg = 730002
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-rate-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=owner_tg,
            memory_clarification_max_open_per_user=1,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert container.owner_bootstrap is not None
        assert container.memory_resolution_engine is not None
        assert container.task_manager is not None
        assert container.pools is not None

        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        second_id = _create_second_member(
            container,
            tenant_id=tenant_id,
            telegram_user_id=second_tg,
            handle=f"user2-{uuid4().hex[:6]}",
        )
        engine = container.memory_resolution_engine
        tm = container.task_manager
        owner_ctx = MemoryAuthContext(tenant_id=tenant_id, actor_user_id=owner_id, actor_principal=format_ref("user", owner_id))
        second_ctx = MemoryAuthContext(tenant_id=tenant_id, actor_user_id=second_id, actor_principal=format_ref("user", second_id))

        task_owner = _create_completed_task(container, tenant_id=tenant_id, user_id=owner_id, chat_id=str(owner_tg))
        task_second = _create_completed_task(container, tenant_id=tenant_id, user_id=second_id, chat_id=str(second_tg))

        # Queue 3 candidates for owner + 1 candidate for second user.
        owner_cands: list[UUID] = []
        for idx in range(3):
            res = engine.resolve_candidate(
                auth_ctx=owner_ctx,
                candidate=MemoryCandidateInput(
                    content=f"Owner queued fact number {idx}",
                    summary=f"Queued fact {idx}",
                    proposed_outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
                    trust_tier=TrustTier.USER_INFERRED,
                    source_task_id=task_owner,
                ),
            )
            assert res.candidate is not None
            owner_cands.append(res.candidate.candidate_id)

        second_cand_res = engine.resolve_candidate(
            auth_ctx=second_ctx,
            candidate=MemoryCandidateInput(
                content="Second user queued fact",
                summary="Second user fact",
                proposed_outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task_second,
            ),
        )
        assert second_cand_res.candidate is not None
        second_cand_id = second_cand_res.candidate.candidate_id

        # Pass 1: dispatches owner #0 (rate-limiting #1 and #2) AND second user #0 independently.
        p1 = container.reconcile_memory_once()
        assert p1["clarification_dispatch"]["dispatched"] == 2
        assert p1["clarification_dispatch"]["rate_limited"] == 2
        _drain_deliveries(container)

        c0 = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[0])
        c1 = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[1])
        c2 = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[2])
        cs = engine.get_candidate(tenant_id=tenant_id, candidate_id=second_cand_id)
        assert c0 is not None and c0.interaction_id is not None
        assert c1 is not None and c1.interaction_id is None
        assert c2 is not None and c2.interaction_id is None
        assert cs is not None and cs.interaction_id is not None

        # Simulate crash between create_standalone_interaction() and link_candidate_interaction() on c0:
        # clear interaction_id on c0, then run dispatch — MUST recover existing interaction with ZERO duplicates!
        with container.pools.memory_connection() as conn:
            conn.execute(
                "UPDATE orbi_memory.memory_resolution_candidates SET interaction_id = NULL WHERE candidate_id = %s",
                (owner_cands[0],),
            )
        sent_before_recovery = len(sender.sent)
        p_rec = container.reconcile_memory_once()
        assert p_rec["clarification_dispatch"]["recovered"] == 1
        assert p_rec["clarification_dispatch"]["dispatched"] == 0
        _drain_deliveries(container)
        assert len(sender.sent) == sent_before_recovery  # Zero duplicate Telegram prompts!
        c0_rebound = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[0])
        assert c0_rebound is not None and c0_rebound.interaction_id == c0.interaction_id

        # Crash-window button tap test: unlink c0 again, tap button BEFORE dispatch runs, reconcile!
        with container.pools.memory_connection() as conn:
            conn.execute(
                "UPDATE orbi_memory.memory_resolution_candidates SET interaction_id = NULL WHERE candidate_id = %s",
                (owner_cands[0],),
            )
        tap0 = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=c0.interaction_id,
            option_id="cancel",
        )
        assert tap0.outcome == IngressOutcome.ACCEPTED

        # Reconcile processes tap0 (backfilling interaction_id & discarding c0) AND dispatches FIFO next c1!
        p2 = container.reconcile_memory_once()
        assert p2["clarifications"]["applied"] >= 1
        assert p2["clarification_dispatch"]["dispatched"] == 1
        assert p2["clarification_dispatch"]["rate_limited"] == 1
        c0_final = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[0])
        c1_dispatched = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[1])
        c2_still_waiting = engine.get_candidate(tenant_id=tenant_id, candidate_id=owner_cands[2])
        assert c0_final is not None
        assert c0_final.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        assert c0_final.interaction_id == c0.interaction_id
        assert c1_dispatched is not None and c1_dispatched.interaction_id is not None
        assert c2_still_waiting is not None and c2_still_waiting.interaction_id is None
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 5. Deletion Anti-Resurrection, Stale Candidate Cleanup & Explicit Re-Remember
# ---------------------------------------------------------------------------


def test_stage2a_anti_resurrection_stale_cleanup_and_explicit_reremember() -> None:
    """Tombstoned facts cannot be resurrected by USER_INFERRED extraction, stale candidates are discarded, and explicit re-remember creates a fresh unit."""
    owner_tg = 740001
    sender = _RecordingTelegramSender()
    forgotten_fact = "User drinks oat milk in coffee"
    extractor = _StaticMemoryExtractor(
        [
            ExtractedCandidateDraft(
                content=forgotten_fact,
                summary="Drinks oat milk",
                evidence_quote="I drink oat milk in coffee",
                confidence=0.95,
                grounding_verified=True,
                sensitivity_assessment=assess_memory_sensitivity(forgotten_fact),
            )
        ]
    )
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-tomb-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=owner_tg,
            memory_clarification_max_open_per_user=3,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
        memory_extractor=extractor,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert container.owner_bootstrap is not None
        assert container.memory_resolution_engine is not None
        assert container.memory_store is not None
        assert container.task_manager is not None
        assert container.memory_extraction_worker is not None
        assert container.pools is not None

        tenant_id = container.owner_bootstrap.tenant_id
        user_id = container.owner_bootstrap.owner_user_id
        auth_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal=format_ref("user", user_id),
        )
        engine = container.memory_resolution_engine
        store = container.memory_store
        tm = container.task_manager

        task_id = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(owner_tg))
        orig_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content=forgotten_fact,
                summary="Drinks oat milk",
                subject_entity_ids=("pref:coffee",),
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task_id,
            ),
        )
        assert orig_res.memory_unit is not None
        orig_id = orig_res.memory_unit.memory_unit_id

        # Create a stale pending clarification referencing orig_id AND open its standalone interaction!
        stale_q = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User drinks almond milk in coffee",
                summary="Drinks almond milk",
                subject_entity_ids=("pref:coffee",),
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task_id,
                allow_auto_supersede=False,
            ),
        )
        assert stale_q.candidate is not None
        stale_cand_id = stale_q.candidate.candidate_id
        _, stale_inter_id = engine.open_standalone_clarification_interaction(
            task_manager=tm,
            tenant_id=tenant_id,
            candidate_id=stale_cand_id,
            task_id=task_id,
        )

        # Now confirm deletion of orig_id through the full standalone confirmation flow!
        forget_res = engine.initiate_forget_confirmation(
            auth_ctx=auth_ctx,
            memory_unit_id=orig_id,
            source_task_id=task_id,
        )
        assert forget_res.candidate is not None
        del_cand_id = forget_res.candidate.candidate_id
        _, del_inter_id = engine.open_standalone_clarification_interaction(
            task_manager=tm,
            tenant_id=tenant_id,
            candidate_id=del_cand_id,
            task_id=task_id,
        )
        _drain_deliveries(container)

        tap_del = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=del_inter_id,
            option_id="confirm_del",
        )
        assert tap_del.outcome == IngressOutcome.ACCEPTED
        rec_del = container.reconcile_memory_once()
        assert rec_del["clarifications"]["applied"] >= 1
        assert rec_del["clarifications"]["cancelled_interactions"] >= 1

        # Verify orig_id is tombstoned COMPLETED AND stale candidate + its standalone interaction are discarded/cancelled!
        orig_tombstone = store.get_memory_unit(orig_id)
        assert orig_tombstone is not None
        assert orig_tombstone.deletion_state == DeletionState.COMPLETED
        assert orig_tombstone.content is None
        orig_deleted_at = orig_tombstone.deleted_at
        assert orig_deleted_at is not None

        stale_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=stale_cand_id)
        assert stale_after is not None
        assert stale_after.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        assert stale_after.resolution_reason == "TARGET_MEMORY_DELETED"
        stale_inter_after = tm.get_interaction(stale_inter_id)
        assert stale_inter_after is not None
        assert stale_inter_after.status == InteractionStatus.CANCELLED

        # 1) Direct USER_INFERRED resolve_candidate MUST be suppressed (no resurrection, no quarantine).
        inferred_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="  user drinks   oat milk in coffee ",
                summary="Drinks oat milk",
                trust_tier=TrustTier.USER_INFERRED,
                source_task_id=task_id,
                allow_auto_supersede=False,
            ),
        )
        assert inferred_res.outcome == ResolutionOutcome.SUPPRESSED_TOMBSTONED
        assert inferred_res.memory_unit is None
        assert inferred_res.candidate is None

        # 2) Post-turn MemoryExtractionWorker run with the same fact MUST also suppress without resurrecting!
        _create_completed_task(
            container,
            tenant_id=tenant_id,
            user_id=user_id,
            chat_id=str(owner_tg),
            user_text="By the way, I drink oat milk in coffee every morning.",
        )
        ext_summary = container.reconcile_memory_extraction_once()
        assert ext_summary["candidates_committed"] == 0
        assert ext_summary["candidates_clarification"] == 0

        # Verify ZERO active units exist for the forgotten fact AND audit logged suppression without plaintext.
        with container.pools.memory_connection() as conn:
            active_rows = conn.execute(
                "SELECT memory_unit_id FROM orbi_memory.memory_units WHERE tenant_id = %s AND deletion_state = 'ACTIVE'",
                (tenant_id,),
            ).fetchall()
            assert active_rows == []
        with container.pools.app_connection() as conn:
            audit_rows = conn.execute(
                "SELECT details FROM orbi_app.audit_events WHERE tenant_id = %s AND event_type = 'memory.extraction.suppressed_tombstoned'",
                (tenant_id,),
            ).fetchall()
            assert len(audit_rows) >= 1
            for arow in audit_rows:
                assert "oat milk" not in str(arow["details"]).lower()

        # 3) Explicit USER_EXPLICIT re-remember creates a BRAND-NEW memory unit and NEVER mutates/reactivates the tombstone!
        re_res = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content=forgotten_fact,
                summary="Drinks oat milk (re-remembered)",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_provenance="user:explicit_reremember",
                source_task_id=task_id,
            ),
        )
        assert re_res.outcome == ResolutionOutcome.CREATE
        assert re_res.memory_unit is not None
        assert re_res.memory_unit.memory_unit_id != orig_id
        assert re_res.memory_unit.trust_tier == TrustTier.USER_EXPLICIT
        assert re_res.memory_unit.source_provenance == "user:explicit_reremember"
        assert re_res.memory_unit.deletion_state == DeletionState.ACTIVE

        # Old tombstone row remains completely untouched!
        orig_still_tombstone = store.get_memory_unit(orig_id)
        assert orig_still_tombstone is not None
        assert orig_still_tombstone.deletion_state == DeletionState.COMPLETED
        assert orig_still_tombstone.content is None
        assert orig_still_tombstone.deleted_at == orig_deleted_at
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 6. Authorization Denial & Honest User Failure Notices via MOD-18
# ---------------------------------------------------------------------------


def test_stage2a_authz_revocation_and_deletion_failure_deliver_honest_notices(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When an accepted tap fails in MOD-10 (authz revoked or deletion verification fails), MOD-18 delivers an honest failure notice."""
    owner_tg = 750001
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2a-fail-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=owner_tg,
            memory_clarification_max_open_per_user=3,
        ),
        model_adapter=StubModelAdapter(),
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert container.owner_bootstrap is not None
        assert container.memory_resolution_engine is not None
        assert container.memory_store is not None
        assert container.task_manager is not None
        assert container.authz_service is not None

        tenant_id = container.owner_bootstrap.tenant_id
        user_id = container.owner_bootstrap.owner_user_id
        auth_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=user_id,
            actor_principal=format_ref("user", user_id),
        )
        engine = container.memory_resolution_engine
        store = container.memory_store
        tm = container.task_manager

        task_id = _create_completed_task(container, tenant_id=tenant_id, user_id=user_id, chat_id=str(owner_tg))
        m1 = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User owns a blue bicycle",
                summary="Owns blue bicycle",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task_id,
            ),
        ).memory_unit
        assert m1 is not None

        forget1 = engine.initiate_forget_confirmation(
            auth_ctx=auth_ctx,
            memory_unit_id=m1.memory_unit_id,
            source_task_id=task_id,
        )
        assert forget1.candidate is not None
        cand1_id = forget1.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand1 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1 is not None and cand1.interaction_id is not None

        # Revoke deleter/owner OpenFGA tuples on m1 BEFORE the user taps confirm!
        existing_tuples = container.authz_service.read_object_tuples(
            obj=format_ref("memory_unit", m1.memory_unit_id)
        )
        container.authz_service.delete_entity_tuples(deletes=existing_tuples, actor="test:revoke")

        sent_before = len(sender.sent)
        tap_revoked = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=cand1.interaction_id,
            option_id="confirm_del",
        )
        assert tap_revoked.outcome == IngressOutcome.ACCEPTED

        rec_denied = container.reconcile_memory_once()
        assert rec_denied["clarifications"]["denied"] == 1
        assert rec_denied["clarifications"]["notices_sent"] == 1

        # Candidate discarded, memory untouched, and MOD-18 delivers an honest failure notice!
        cand1_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand1_id)
        assert cand1_after is not None and cand1_after.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        m1_after = store.get_memory_unit(m1.memory_unit_id)
        assert m1_after is not None and m1_after.deletion_state == DeletionState.ACTIVE

        delivered_notices = _drain_deliveries(container)
        assert delivered_notices >= 1
        new_msgs = sender.sent[sent_before:]
        assert len(new_msgs) == 1
        notice_msg = new_msgs[0]
        assert notice_msg["presentation"] is None  # Plain concise notice, no inline buttons.
        assert "authorization was denied or revoked" in notice_msg["raw_text"].lower()
        assert "no change was made" in notice_msg["raw_text"].lower()

        # Re-running reconcile_memory_once() must NOT replay the denied event or send duplicate notices.
        rec_again = container.reconcile_memory_once()
        assert rec_again["clarifications"]["denied"] == 0
        assert rec_again["clarifications"]["notices_sent"] == 0
        assert _drain_deliveries(container) == 0

        # ---- Case 2: Deletion verification failure -> FAILED_REQUIRES_RECONCILIATION -> honest failure notice ----
        m2 = engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=MemoryCandidateInput(
                content="User collects vintage postcards",
                summary="Collects vintage postcards",
                trust_tier=TrustTier.USER_EXPLICIT,
                source_task_id=task_id,
            ),
        ).memory_unit
        assert m2 is not None
        forget2 = engine.initiate_forget_confirmation(
            auth_ctx=auth_ctx,
            memory_unit_id=m2.memory_unit_id,
            source_task_id=task_id,
        )
        assert forget2.candidate is not None
        cand2_id = forget2.candidate.candidate_id
        container.reconcile_memory_once()
        _drain_deliveries(container)
        cand2 = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand2_id)
        assert cand2 is not None and cand2.interaction_id is not None

        # Force zero-retrievability verification to fail so deletion enters FAILED_REQUIRES_RECONCILIATION.
        def _fail_verify(**kwargs: Any) -> None:
            raise RuntimeError("Simulated residual vector check failure")

        monkeypatch.setattr(store, "_verify_zero_retrievability", _fail_verify)

        # Force immediate exhaustion (max_attempts=1) on inline deletion.
        orig_init_del = store.initiate_durable_deletion

        def _init_del_single_attempt(**kwargs: Any) -> Any:
            kwargs["max_attempts"] = 1
            return orig_init_del(**kwargs)

        monkeypatch.setattr(store, "initiate_durable_deletion", _init_del_single_attempt)

        sent_before_del_fail = len(sender.sent)
        tap_del_fail = _tap_button_by_option_id(
            container,
            sender=sender,
            telegram_user_id=owner_tg,
            chat_id=owner_tg,
            interaction_id=cand2.interaction_id,
            option_id="confirm_del",
        )
        assert tap_del_fail.outcome == IngressOutcome.ACCEPTED

        rec_del_fail = container.reconcile_memory_once()
        assert rec_del_fail["clarifications"]["failed"] >= 1
        assert rec_del_fail["clarifications"]["notices_sent"] >= 1
        cand2_after = engine.get_candidate(tenant_id=tenant_id, candidate_id=cand2_id)
        assert cand2_after is not None
        assert cand2_after.status == ClarificationCandidateStatus.REJECTED_DISCARDED
        assert cand2_after.resolution_reason == "DELETION_VERIFICATION_FAILED"

        assert _drain_deliveries(container) >= 1
        del_fail_msgs = sender.sent[sent_before_del_fail:]
        assert len(del_fail_msgs) == 1
        assert "could not be verified complete" in del_fail_msgs[0]["raw_text"].lower()
        assert "not confirmed" in del_fail_msgs[0]["raw_text"].lower()
    finally:
        _run_async(container.stop())
