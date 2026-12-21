"""Stage A tests: Channel-independent persistent conversational context & Notes-vs-Memory disambiguation.

Covers:
1. Feature-flag-off invariance (ORBI_CONVERSATION_MEMORY_ENABLED=false).
2. Multi-turn continuity across separate Telegram tasks (task-scoped thread_id == task_id preserved).
3. Cross-channel continuity (Telegram -> Voice -> Telegram + Web attachment) on one logical conversation.
4. Follow-up pronoun/reference resolution ("that approach").
5. Token-budget packing (variable message counts, oversized message handling, compact tool digests,
   native langchain_core trim_messages helper, Stage B summary seam).
6. Valid 1-to-1 assistant tool_call / tool_result pairing preservation and orphan stripping.
7. Strict isolation across users and tenants (fail-closed ConversationAccessError).
8. Strict isolation between separate logical conversations belonging to the same user.
9. Channel attachment, explicit switching, and default-conversation resolution policy.
10. Concurrent message while prior task is WAITING_FOR_USER never corrupts checkpoints/task state.
11. Notes vs. MOD-10 memory prompt disambiguation and accurate terminology.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from orbi.app import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import IngressOutcome, default_notes_resource_for_user
from orbi.modules.mod03_tasks import (
    DEFAULT_CONVERSATION_KEY,
    ConversationAccessError,
    ConversationContextSnapshot,
    ConversationMessageInput,
    ConversationNotFoundError,
    TaskStatus,
)
from orbi.modules.mod04_runtime import (
    INTERACTION_REQUEST_CHOICE_ACTION,
    ConversationContextAssembler,
    ConversationContextBudget,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelMessage,
    ModelRole,
    ModelToolCall,
    PromptSection,
    TokenUsage,
    build_conversation_context_guidance_section,
    build_memory_guidance_section,
    compact_completed_turn_messages,
    compact_tool_observation_for_history,
    estimate_model_message_tokens,
    sanitize_tool_pairings,
    trim_langchain_messages_to_budget,
)
from orbi.tools import MEMORY_REMEMBER_ID, MEMORY_SEARCH_ID, NOTES_ADD_NOTE_ID, NOTES_LIST_NOTES_ID
from tests.m5.test_telegram_and_app import (
    _FakeTelegramSender,
    _build_isolated_settings,
    _cleanup_tenant_tasks,
    _private_tg_update,
)


class _ScriptedModelAdapter:
    """Deterministic ModelAdapterPort recording every request and invoking a scripted handler."""

    def __init__(
        self,
        handler: Callable[[ModelGenerateRequest, int], ModelGenerateResponse],
    ) -> None:
        self._handler = handler
        self.requests: list[ModelGenerateRequest] = []

    @property
    def provider_name(self) -> str:
        return "stub"

    @property
    def model_name(self) -> str:
        return "stub-stage-a-v1"

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        idx = len(self.requests)
        self.requests.append(request)
        return self._handler(request, idx)


def _create_second_user_in_tenant(
    pools: DatabasePools,
    *,
    tenant_id: UUID,
    handle_prefix: str = "other",
) -> UUID:
    uid = uuid4()
    with pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (uid, f"{handle_prefix}_{uid.hex[:8]}", "Other User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'MEMBER')
            """,
            (tenant_id, uid),
        )
    return uid


def _create_second_tenant_and_user(pools: DatabasePools) -> tuple[UUID, UUID]:
    tid = uuid4()
    uid = uuid4()
    with pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tid, f"other-tenant-{tid.hex[:8]}", "Other Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (uid, f"tenant_b_user_{uid.hex[:8]}", "Tenant B User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tid, uid),
        )
    return tid, uid


def _cleanup_conversations_and_tasks(pools: DatabasePools, tenant_id: UUID) -> None:
    with pools.app_connection() as conn:
        conn.execute(
            "UPDATE orbi_app.tasks SET conversation_id = NULL WHERE tenant_id = %s",
            (tenant_id,),
        )
        conn.execute(
            "DELETE FROM orbi_app.conversation_messages WHERE tenant_id = %s",
            (tenant_id,),
        )
        conn.execute(
            "DELETE FROM orbi_app.conversation_channel_attachments WHERE tenant_id = %s",
            (tenant_id,),
        )
        conn.execute(
            "DELETE FROM orbi_app.conversations WHERE tenant_id = %s",
            (tenant_id,),
        )
    _cleanup_tenant_tasks(pools, tenant_id)


def _fresh_int() -> int:
    return (uuid4().int % 900_000_000) + 100_000_000


def _tg_msg(_unused_seed: int, tg_uid: int, text: str) -> dict[str, Any]:
    return _private_tg_update(
        update_id=_fresh_int(),
        tg_user_id=tg_uid,
        chat_id=tg_uid,
        text=text,
    )


def _submit_simulated_channel_turn(
    container: OrbiRuntimeContainer,
    *,
    channel: str,
    external_session_id: str,
    text: str,
    explicit_conversation_id: UUID | None = None,
) -> UUID:
    """Simulate a non-Telegram channel (e.g., voice or web) resolving via MOD-03 ConversationStore."""
    assert container.task_manager is not None
    assert container.owner_bootstrap is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id
    agent_id = container.owner_bootstrap.agent_id

    conv = container.task_manager.conversations.resolve_conversation_for_channel(
        tenant_id=tid,
        owner_user_id=uid,
        agent_id=agent_id,
        channel=channel,
        external_session_id=external_session_id,
        explicit_conversation_id=explicit_conversation_id,
    )
    notes_res = default_notes_resource_for_user(uid)
    task = container.task_manager.create_task(
        tenant_id=tid,
        owner_user_id=uid,
        agent_id=agent_id,
        title=f"{channel} request ({external_session_id})",
        input_payload={
            "goal": text,
            "source_channel": channel,
            "target_resource": notes_res,
            "tool_target_resources": {
                NOTES_ADD_NOTE_ID: notes_res,
                NOTES_LIST_NOTES_ID: notes_res,
            },
        },
        conversation_id=conv.conversation_id,
        enqueue=True,
    )
    return task.task_id


# ---------------------------------------------------------------------------
# 1. Pure Unit Tests: Token-Budget Packing, Pairing, Oversized Handling, Disambiguation
# ---------------------------------------------------------------------------


def test_stage_a_token_budget_packing_oversized_messages_tool_digests_and_trim_helper() -> None:
    """Packing respects token budgets (not fixed counts), handles oversized messages, and preserves pairings."""
    from datetime import datetime, timezone

    from orbi.modules.mod03_tasks.conversations import (
        ConversationMessageRecord,
        ConversationRecord,
        ConversationStatus,
    )

    cid = uuid4()
    tid = uuid4()
    uid = uuid4()
    now = datetime.now(timezone.utc)
    conv = ConversationRecord(
        conversation_id=cid,
        tenant_id=tid,
        owner_user_id=uid,
        agent_id="orbi_assistant",
        conversation_key=DEFAULT_CONVERSATION_KEY,
        title="Default",
        status=ConversationStatus.ACTIVE,
        last_turn_seq=4,
        last_msg_seq=8,
        metadata={},
        created_at=now,
        updated_at=now,
    )

    def _rec(turn_seq: int, msg_seq: int, role: str, content: str, **kw: Any) -> ConversationMessageRecord:
        m = ModelMessage(
            role=ModelRole(role),
            content=content,
            tool_calls=tuple(ModelToolCall.from_dict(tc) for tc in kw.get("tool_calls", ())),
            tool_call_id=kw.get("tool_call_id"),
            tool_name=kw.get("tool_name"),
        )
        return ConversationMessageRecord(
            message_id=uuid4(),
            conversation_id=cid,
            tenant_id=tid,
            owner_user_id=uid,
            task_id=uuid4(),
            turn_seq=turn_seq,
            msg_seq=msg_seq,
            role=role,
            content=content,
            tool_calls=tuple(kw.get("tool_calls", ())),
            tool_call_id=kw.get("tool_call_id"),
            tool_name=kw.get("tool_name"),
            provenance=None,
            source_channel="telegram",
            estimated_tokens=estimate_model_message_tokens(m),
            created_at=now,
        )

    # 1. Variable message-count packing strictly driven by token budget.
    short_records = [
        _rec(1, 1, "user", "Hi 1"),
        _rec(1, 2, "assistant", "Ok 1"),
        _rec(2, 3, "user", "Hi 2"),
        _rec(2, 4, "assistant", "Ok 2"),
        _rec(3, 5, "user", "Hi 3"),
        _rec(3, 6, "assistant", "Ok 3"),
        _rec(4, 7, "user", "Hi 4"),
        _rec(4, 8, "assistant", "Ok 4"),
    ]
    long_records = [
        _rec(1, 1, "user", "Alpha " * 60),
        _rec(1, 2, "assistant", "Beta " * 60),
        _rec(2, 3, "user", "Gamma " * 60),
        _rec(2, 4, "assistant", "Delta " * 60),
    ]
    tight_budget = ConversationContextBudget(
        recent_budget_tokens=180,
        max_single_message_tokens=160,
        max_tool_digest_chars=300,
    )
    assembler = ConversationContextAssembler(tight_budget)

    res_short = assembler.assemble(ConversationContextSnapshot(conversation=conv, messages=tuple(short_records)))
    res_long = assembler.assemble(ConversationContextSnapshot(conversation=conv, messages=tuple(long_records)))
    # Short turns fit all 4 turns (8 messages); long turns only fit the most recent turn within the SAME 180-token budget!
    assert res_short.included_turns == 4
    assert res_short.omitted_turns == 0
    assert res_long.included_turns == 1
    assert res_long.omitted_turns == 1
    assert res_long.total_tokens <= tight_budget.recent_budget_tokens
    assert "Gamma" in res_long.messages[0].content

    # 2. Oversized single most-recent turn safely truncated without dropping all context or exceeding budget.
    huge_records = [
        _rec(1, 1, "user", "Huge prompt " * 400),
        _rec(1, 2, "assistant", "Huge answer " * 400),
    ]
    res_huge = assembler.assemble(ConversationContextSnapshot(conversation=conv, messages=tuple(huge_records)))
    assert res_huge.included_turns == 1
    assert res_huge.truncated_oversized is True
    assert res_huge.total_tokens <= tight_budget.recent_budget_tokens
    assert "truncated to fit context budget" in res_huge.messages[0].content

    # 3. Massive raw tool output is compacted into bounded structured digest.
    massive_notes_payload = json.dumps(
        {
            "count": 20,
            "notes": [
                {
                    "note_id": f"note-{i}",
                    "title": f"Architecture Note {i}",
                    "body": "Very detailed raw note body " * 50,
                }
                for i in range(20)
            ],
            "resource_id": "resource:notes_user_abc",
        }
    )
    digest = compact_tool_observation_for_history(
        massive_notes_payload,
        tool_name=NOTES_LIST_NOTES_ID,
        max_chars=450,
    )
    assert len(digest) <= 450
    parsed_digest = json.loads(digest)
    assert parsed_digest["count"] == 20
    assert parsed_digest["digest_truncated"] is True

    # 4. Strict 1-to-1 assistant tool_call / tool_result pairing & orphan removal.
    broken_seq = [
        ModelMessage(role=ModelRole.TOOL, content='{"orphan": true}', tool_call_id="call-orphan", tool_name="notes.list_notes"),
        ModelMessage(role=ModelRole.USER, content="Check notes"),
        ModelMessage(
            role=ModelRole.ASSISTANT,
            content="Checking",
            tool_calls=(ModelToolCall(call_id="call-good", tool_id="notes.list_notes", arguments={}),),
        ),
        ModelMessage(role=ModelRole.TOOL, content='{"count": 1}', tool_call_id="call-good", tool_name="notes.list_notes"),
        ModelMessage(
            role=ModelRole.ASSISTANT,
            content="Incomplete call text",
            tool_calls=(ModelToolCall(call_id="call-missing-result", tool_id="notes.add_note", arguments={}),),
        ),
        ModelMessage(role=ModelRole.ASSISTANT, content="Done"),
    ]
    paired = sanitize_tool_pairings(broken_seq)
    assert [m.role for m in paired] == [
        ModelRole.USER,
        ModelRole.ASSISTANT,
        ModelRole.TOOL,
        ModelRole.ASSISTANT,
        ModelRole.ASSISTANT,
    ]
    assert paired[1].tool_calls[0].call_id == "call-good"
    assert paired[2].tool_call_id == "call-good"
    # Incomplete tool call stripped its broken tool_calls while retaining assistant text.
    assert paired[3].tool_calls == ()
    assert paired[3].content == "Incomplete call text"

    # 5. Native langchain_core trim_messages helper integrates cleanly with Orbi's token counter.
    lc_trimmed = trim_langchain_messages_to_budget(
        [
            SystemMessage(content="System"),
            HumanMessage(content="Old " * 100),
            AIMessage(content="Old reply " * 100),
            HumanMessage(content="Recent question"),
            AIMessage(content="Recent answer"),
        ],
        max_tokens=60,
        include_system=True,
    )
    assert isinstance(lc_trimmed[0], SystemMessage)
    assert any("Recent answer" in str(m.content) for m in lc_trimmed)
    assert all("Old reply" not in str(m.content) for m in lc_trimmed)

    # 6. Clean Stage B summary seam works when injected, remains unused (None) by default in Stage A.
    class _StubSummaryProvider:
        def get_summary_section(
            self, snapshot: ConversationContextSnapshot, *, max_tokens: int
        ) -> PromptSection | None:
            return PromptSection(title="Conversation Summary", content="Earlier topic: PostgreSQL.")

    stage_b_seam = ConversationContextAssembler(
        ConversationContextBudget(recent_budget_tokens=300, summary_budget_tokens=80),
        summary_provider=_StubSummaryProvider(),
    )
    res_seam = stage_b_seam.assemble(
        ConversationContextSnapshot(conversation=conv, messages=tuple(short_records))
    )
    assert res_seam.summary_section is not None
    assert "PostgreSQL" in res_seam.summary_section.content
    assert res_short.summary_section is None


def test_stage_a_notes_vs_memory_prompt_disambiguation_and_m64_invariance() -> None:
    """Notes vs MOD-10 memory vs conversation context boundaries are explicit without breaking M6.4 invariance."""
    # M6.4 exact invariance when only memory.search is enabled without notes or curation.
    m64 = build_memory_guidance_section(has_memory_search=True)
    assert m64 is not None
    assert "notes.*" not in m64.content

    # When both Notes and Memory tools are authorized, disambiguation is explicit.
    both = build_memory_guidance_section(
        has_memory_search=True,
        has_memory_remember=True,
        has_memory_forget=True,
        has_notes_tools=True,
    )
    assert both is not None
    assert "notes.add_note" in both.content
    assert "Never describe notes.* records as MOD-10 long-term memory" in both.content

    # Conversation context guidance is None when disabled (flag-off invariance).
    assert build_conversation_context_guidance_section(has_conversation_context=False) is None

    # When conversation context is active with Notes only (memory tools off), explicitly prevents calling Notes "long-term memory".
    conv_notes_only = build_conversation_context_guidance_section(
        has_conversation_context=True,
        has_notes_tools=True,
        has_memory_tools=False,
    )
    assert conv_notes_only is not None
    assert "NOT MOD-10 long-term memory" in conv_notes_only.content
    assert "never claim they are stored in long-term memory" in conv_notes_only.content

    # When both Notes and Memory tools are active with conversation context, all three layers are distinguished.
    conv_all = build_conversation_context_guidance_section(
        has_conversation_context=True,
        has_notes_tools=True,
        has_memory_tools=True,
    )
    assert conv_all is not None
    assert "recent conversation context" in conv_all.content
    assert "notes.*" in conv_all.content
    assert "memory.*" in conv_all.content


def _stage_a_settings(
    tg_uid: int,
    *,
    conversation_memory_enabled: bool = True,
    memory_tools_enabled: bool = False,
    memory_curation_enabled: bool = False,
    embedding_provider: str = "stub",
    conversation_include_historical_tool_transcripts: bool = False,
) -> OrbiSettings:
    base = _build_isolated_settings(
        OrbiSettings(_env_file=None),
        suffix=f"sa-{tg_uid}-{uuid4().hex[:6]}",
        tg_owner_id=tg_uid,
    )
    return base.model_copy(
        update={
            "conversation_memory_enabled": conversation_memory_enabled,
            "memory_tools_enabled": memory_tools_enabled,
            "memory_curation_enabled": memory_curation_enabled,
            "embedding_provider": embedding_provider,
            "conversation_include_historical_tool_transcripts": (
                conversation_include_historical_tool_transcripts
            ),
        }
    )


# ---------------------------------------------------------------------------
# 2. Feature-Flag-Off Invariance (Database + MOD-01 + MOD-04)
# ---------------------------------------------------------------------------


def test_stage_a_feature_flag_off_invariance() -> None:
    """With ORBI_CONVERSATION_MEMORY_ENABLED=false, no conversation rows are created and turns stay isolated."""
    tg_uid = _fresh_int()
    settings = _stage_a_settings(
        tg_uid,
        conversation_memory_enabled=False,
        memory_tools_enabled=False,
        memory_curation_enabled=False,
    )
    assert settings.conversation_memory_enabled is False

    def _handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        return ModelGenerateResponse(
            content=f"Reply to: {req.messages[-1].content}",
            usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
        )

    model = _ScriptedModelAdapter(_handler)
    sender = _FakeTelegramSender()
    sender.supports_interactive_choices = True  # type: ignore[attr-defined]
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=sender)
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.telegram_ingress is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id

    try:
        r1 = container.telegram_ingress.handle_update(
            _tg_msg(840101, tg_uid, "First message with flag off")
        )
        assert r1.outcome == IngressOutcome.ACCEPTED and r1.task_id is not None
        t1 = container.task_manager.require_task(r1.task_id)
        assert t1.conversation_id is None
        out1 = container.agent_runtime.poll_and_run_once(worker_id="w-off-1")
        assert out1 is not None and out1.status == TaskStatus.COMPLETED

        r2 = container.telegram_ingress.handle_update(
            _tg_msg(840102, tg_uid, "Second message with flag off")
        )
        assert r2.outcome == IngressOutcome.ACCEPTED and r2.task_id is not None
        t2 = container.task_manager.require_task(r2.task_id)
        assert t2.conversation_id is None
        out2 = container.agent_runtime.poll_and_run_once(worker_id="w-off-2")
        assert out2 is not None and out2.status == TaskStatus.COMPLETED

        # Turn 2 saw ONLY [SYSTEM, USER] — zero conversation history and zero Conversation Context Guidance.
        assert len(model.requests) == 2
        assert [m.role for m in model.requests[1].messages] == [ModelRole.SYSTEM, ModelRole.USER]
        assert "Conversation Context Guidance" not in model.requests[1].messages[0].content

        with container.pools.app_connection() as conn:
            conv_cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_app.conversations WHERE tenant_id = %s",
                (tid,),
            ).fetchone()
            msg_cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_app.conversation_messages WHERE tenant_id = %s",
                (tid,),
            ).fetchone()
            assert conv_cnt is not None and conv_cnt["c"] == 0
            assert msg_cnt is not None and msg_cnt["c"] == 0
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 3. Multi-Turn Telegram + Cross-Channel Continuity (Telegram -> Voice -> Telegram)
#    + Pronoun Resolution + Tool-Call/Tool-Result Pairing Across Turns
# ---------------------------------------------------------------------------


def test_stage_a_cross_channel_continuity_pronoun_resolution_and_tool_pairing() -> None:
    """Telegram -> Voice -> Telegram share one logical conversation with separate task-scoped checkpoints."""
    tg_uid = _fresh_int()
    # Explicitly opt into historical tool transcript inclusion for this Stage A pairing test;
    # CM-1 defaults ORBI_CONVERSATION_INCLUDE_HISTORICAL_TOOL_TRANSCRIPTS=false.
    settings = _stage_a_settings(
        tg_uid,
        conversation_memory_enabled=True,
        memory_tools_enabled=False,
        memory_curation_enabled=False,
        conversation_include_historical_tool_transcripts=True,
    )

    def _handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        goal = next(m.content for m in reversed(req.messages) if m.role == ModelRole.USER)
        history_text = "\n".join(m.content for m in req.messages[1:-1])

        if "considering PostgreSQL" in goal:
            return ModelGenerateResponse(
                content="PostgreSQL is a strong choice for Orbi's memory due to ACID transactions, pgvector, and FTS.",
                usage=TokenUsage(prompt_tokens=30, completion_tokens=20, total_tokens=50),
            )
        if "disadvantages of that approach" in goal:
            # Resolve pronoun "that approach" strictly from prior conversation messages!
            assert "PostgreSQL for Orbi's memory" in history_text
            return ModelGenerateResponse(
                content="Main disadvantages of using PostgreSQL for Orbi's memory are scaling write-heavy graph traversals and tuning pgvector recall at very large scale.",
                usage=TokenUsage(prompt_tokens=60, completion_tokens=30, total_tokens=90),
            )
        if "Save a quick note summarizing those disadvantages" in goal:
            # Step 1: call notes.add_note; Step 2 (after TOOL result): summarize.
            has_tool_result = any(m.role == ModelRole.TOOL and m.tool_name == NOTES_ADD_NOTE_ID for m in req.messages)
            if not has_tool_result:
                assert "scaling write-heavy graph traversals" in history_text
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call-add-pg-note",
                            tool_id=NOTES_ADD_NOTE_ID,
                            arguments={
                                "title": "PostgreSQL Memory Tradeoffs",
                                "body": "Graph traversal scaling and pgvector recall tuning.",
                            },
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=80, completion_tokens=25, total_tokens=105),
                )
            return ModelGenerateResponse(
                content="I saved a personal note titled 'PostgreSQL Memory Tradeoffs' summarizing those disadvantages.",
                usage=TokenUsage(prompt_tokens=110, completion_tokens=25, total_tokens=135),
            )
        if "What title did you use for that note?" in goal:
            # Verify persisted tool call + tool result digest from Turn 3 arrived with valid 1-to-1 pairing!
            paired_assistant = [
                m for m in req.messages if m.role == ModelRole.ASSISTANT and m.tool_calls
            ]
            paired_tools = [m for m in req.messages if m.role == ModelRole.TOOL]
            assert len(paired_assistant) == 1
            assert len(paired_tools) == 1
            assert paired_assistant[0].tool_calls[0].call_id == paired_tools[0].tool_call_id
            assert "PostgreSQL Memory Tradeoffs" in paired_tools[0].content
            return ModelGenerateResponse(
                content="The personal note title was 'PostgreSQL Memory Tradeoffs'.",
                usage=TokenUsage(prompt_tokens=130, completion_tokens=15, total_tokens=145),
            )
        raise AssertionError(f"Unexpected goal: {goal!r}")

    model = _ScriptedModelAdapter(_handler)
    sender = _FakeTelegramSender()
    sender.supports_interactive_choices = True  # type: ignore[attr-defined]
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=sender)
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.telegram_ingress is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id

    try:
        # Turn 1 (Telegram): Establish topic
        r1 = container.telegram_ingress.handle_update(
            _tg_msg(840201, tg_uid, "I'm considering PostgreSQL for Orbi's memory.")
        )
        assert r1.outcome == IngressOutcome.ACCEPTED and r1.task_id is not None
        t1 = container.task_manager.require_task(r1.task_id)
        assert t1.conversation_id is not None
        assert t1.thread_id == str(t1.task_id)
        out1 = container.agent_runtime.poll_and_run_once(worker_id="w-cc-1")
        assert out1 is not None and out1.status == TaskStatus.COMPLETED

        # Turn 2 (Voice channel): Ask pronoun follow-up without copying Telegram history
        voice_task_id = _submit_simulated_channel_turn(
            container,
            channel="voice",
            external_session_id="voice-session-42",
            text="What are the disadvantages of that approach?",
        )
        t2 = container.task_manager.require_task(voice_task_id)
        assert t2.conversation_id == t1.conversation_id  # Same logical conversation!
        assert t2.thread_id == str(t2.task_id) and t2.thread_id != t1.thread_id  # Task-scoped checkpoints!
        out2 = container.agent_runtime.poll_and_run_once(worker_id="w-cc-2")
        assert out2 is not None and out2.status == TaskStatus.COMPLETED
        assert "PostgreSQL" in (out2.final_answer or "")

        # Turn 3 (Back to Telegram): Continue same discussion + execute notes.add_note (verified via probe)
        r3 = container.telegram_ingress.handle_update(
            _tg_msg(840202, tg_uid, "Save a quick note summarizing those disadvantages.")
        )
        assert r3.outcome == IngressOutcome.ACCEPTED and r3.task_id is not None
        t3 = container.task_manager.require_task(r3.task_id)
        assert t3.conversation_id == t1.conversation_id
        out3 = container.agent_runtime.poll_and_run_once(worker_id="w-cc-3")
        assert out3 is not None and out3.status == TaskStatus.COMPLETED

        # Turn 4 (Voice again): Follow-up referencing tool output from Turn 3
        voice_task_4 = _submit_simulated_channel_turn(
            container,
            channel="voice",
            external_session_id="voice-session-42",
            text="What title did you use for that note?",
        )
        out4 = container.agent_runtime.poll_and_run_once(worker_id="w-cc-4")
        assert out4 is not None and out4.status == TaskStatus.COMPLETED
        assert "PostgreSQL Memory Tradeoffs" in (out4.final_answer or "")

        # System prompt includes Conversation Context Guidance + Notes-not-long-term-memory rule.
        sys_prompt = model.requests[-1].messages[0].content
        assert "[Conversation Context Guidance]" in sys_prompt
        assert "NOT MOD-10 long-term memory" in sys_prompt

        # Verify source_channel provenance recorded cleanly on shared conversation_messages.
        snap = container.task_manager.conversations.load_recent_context(
            conversation_id=t1.conversation_id,
            tenant_id=tid,
            owner_user_id=container.owner_bootstrap.owner_user_id,
        )
        channels_seen = {m.source_channel for m in snap.messages}
        assert channels_seen == {"telegram", "voice"}
        assert snap.conversation.last_turn_seq == 4
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 4. Isolation: Cross-User, Cross-Tenant, Separate Conversations for Same User,
#    and Channel Attachment / Re-Attachment Behavior
# ---------------------------------------------------------------------------


def test_stage_a_isolation_and_channel_attachment_policies() -> None:
    """Enforces user/tenant isolation, separate conversations per user, and explicit channel attachment."""
    tg_uid = _fresh_int()
    settings = _stage_a_settings(
        tg_uid,
        conversation_memory_enabled=True,
    )

    def _echo_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        history_joined = " | ".join(m.content for m in req.messages[1:-1])
        return ModelGenerateResponse(
            content=f"HIST=[{history_joined}] GOAL=[{req.messages[-1].content}]",
            usage=TokenUsage(prompt_tokens=20, completion_tokens=15, total_tokens=35),
        )

    model = _ScriptedModelAdapter(_echo_handler)
    sender = _FakeTelegramSender()
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=sender)
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None

    tid_a = container.owner_bootstrap.tenant_id
    uid_a = container.owner_bootstrap.owner_user_id
    agent_id = container.owner_bootstrap.agent_id
    uid_b = _create_second_user_in_tenant(container.pools, tenant_id=tid_a)
    tid_other, uid_other = _create_second_tenant_and_user(container.pools)
    store = container.task_manager.conversations

    try:
        # 1. Create two separate logical conversations for the SAME user (default vs dedicated topic).
        conv_default = store.resolve_conversation_for_channel(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            channel="telegram",
            external_session_id="tg-chat-1",
        )
        conv_project = store.create_conversation(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            title="Project Helios",
        )
        assert conv_project.conversation_id != conv_default.conversation_id

        # Attach web channel explicitly to Project Helios; telegram stays on default.
        store.attach_channel_session(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            channel="web",
            external_session_id="web-tab-helios",
            conversation_id=conv_project.conversation_id,
        )
        # Re-resolving telegram still hits default; web hits Project Helios.
        assert (
            store.resolve_conversation_for_channel(
                tenant_id=tid_a,
                owner_user_id=uid_a,
                agent_id=agent_id,
                channel="telegram",
                external_session_id="tg-chat-1",
            ).conversation_id
            == conv_default.conversation_id
        )
        assert (
            store.resolve_conversation_for_channel(
                tenant_id=tid_a,
                owner_user_id=uid_a,
                agent_id=agent_id,
                channel="web",
                external_session_id="web-tab-helios",
            ).conversation_id
            == conv_project.conversation_id
        )
        # auto_attach_default=False raises ConversationNotFoundError for unattached session.
        with pytest.raises(ConversationNotFoundError):
            store.resolve_conversation_for_channel(
                tenant_id=tid_a,
                owner_user_id=uid_a,
                agent_id=agent_id,
                channel="desktop",
                external_session_id="desktop-unattached",
                auto_attach_default=False,
            )

        # 2. Run turns in both conversations and verify ZERO cross-conversation leakage for same user.
        t_def_1 = container.task_manager.create_task(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            title="Default 1",
            input_payload={"goal": "Secret default fact: bluejay", "source_channel": "telegram"},
            conversation_id=conv_default.conversation_id,
        )
        out = container.agent_runtime.poll_and_run_once(worker_id="w-iso-1")
        assert out is not None and out.task_id == t_def_1.task_id

        t_proj_1 = container.task_manager.create_task(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            title="Helios 1",
            input_payload={"goal": "Project Helios uses Rust", "source_channel": "web"},
            conversation_id=conv_project.conversation_id,
        )
        out_p1 = container.agent_runtime.poll_and_run_once(worker_id="w-iso-2")
        assert out_p1 is not None and out_p1.task_id == t_proj_1.task_id
        assert "bluejay" not in (out_p1.final_answer or "")

        t_proj_2 = container.task_manager.create_task(
            tenant_id=tid_a,
            owner_user_id=uid_a,
            agent_id=agent_id,
            title="Helios 2",
            input_payload={"goal": "Follow up on Helios", "source_channel": "web"},
            conversation_id=conv_project.conversation_id,
        )
        out_p2 = container.agent_runtime.poll_and_run_once(worker_id="w-iso-3")
        assert out_p2 is not None and out_p2.task_id == t_proj_2.task_id
        assert "Project Helios uses Rust" in (out_p2.final_answer or "")
        assert "bluejay" not in (out_p2.final_answer or "")

        # 3. Fail-closed isolation across users in SAME tenant and across DIFFERENT tenants.
        for bad_tid, bad_uid in ((tid_a, uid_b), (tid_other, uid_other)):
            with pytest.raises(ConversationAccessError):
                store.get_conversation(
                    conversation_id=conv_default.conversation_id,
                    tenant_id=bad_tid,
                    owner_user_id=bad_uid,
                )
            with pytest.raises(ConversationAccessError):
                store.load_recent_context(
                    conversation_id=conv_default.conversation_id,
                    tenant_id=bad_tid,
                    owner_user_id=bad_uid,
                )
            with pytest.raises(ConversationAccessError):
                store.attach_channel_session(
                    tenant_id=bad_tid,
                    owner_user_id=bad_uid,
                    agent_id=agent_id,
                    channel="voice",
                    external_session_id="attacker-voice",
                    conversation_id=conv_default.conversation_id,
                )
            with pytest.raises(ConversationAccessError):
                container.task_manager.create_task(
                    tenant_id=bad_tid,
                    owner_user_id=bad_uid,
                    agent_id=agent_id,
                    title="Hijack attempt",
                    input_payload={"goal": "Read victim history"},
                    conversation_id=conv_default.conversation_id,
                )
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid_a)
        _cleanup_conversations_and_tasks(container.pools, tid_other)
        with container.pools.app_connection() as conn:
            conn.execute("DELETE FROM orbi_app.tenant_memberships WHERE tenant_id = %s", (tid_other,))
            conn.execute("DELETE FROM orbi_app.tenant_memberships WHERE user_id = %s", (uid_b,))
            conn.execute("DELETE FROM orbi_app.users WHERE user_id IN (%s, %s)", (uid_b, uid_other))
            conn.execute("DELETE FROM orbi_app.tenants WHERE tenant_id = %s", (tid_other,))
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 5. Concurrency: Message Arriving While Prior Task Is WAITING_FOR_USER
# ---------------------------------------------------------------------------


def test_stage_a_concurrent_turn_while_prior_task_waiting_for_user_preserves_checkpoint() -> None:
    """A new turn on the same conversation while Task 1 is WAITING_FOR_USER never corrupts Task 1."""
    tg_uid = _fresh_int()
    settings = _stage_a_settings(
        tg_uid,
        conversation_memory_enabled=True,
    )

    def _handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        goal = next(m.content for m in reversed(req.messages) if m.role == ModelRole.USER)
        has_choice_answer = any(
            m.role == ModelRole.TOOL and m.tool_name == INTERACTION_REQUEST_CHOICE_ACTION
            for m in req.messages
        )
        if "Choose a database" in goal and not has_choice_answer:
            return ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-choice-db",
                        tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                        arguments={
                            "prompt": "Pick one database",
                            "options": [{"label": "PostgreSQL"}, {"label": "SQLite"}],
                        },
                    ),
                ),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=20, total_tokens=50),
            )
        if has_choice_answer:
            return ModelGenerateResponse(
                content="Great, proceeding with your selected database: PostgreSQL.",
                usage=TokenUsage(prompt_tokens=45, completion_tokens=15, total_tokens=60),
            )
        # Task 2 (concurrent quick question while Task 1 is suspended): must NOT see Task 1's unfinished state!
        history_text = " ".join(m.content for m in req.messages[1:-1])
        assert "Choose a database" not in history_text
        assert "Pick one database" not in history_text
        return ModelGenerateResponse(
            content="Quick answer: 42.",
            usage=TokenUsage(prompt_tokens=25, completion_tokens=10, total_tokens=35),
        )

    model = _ScriptedModelAdapter(_handler)
    sender = _FakeTelegramSender()
    sender.supports_interactive_choices = True  # type: ignore[attr-defined]
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=sender)
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.telegram_ingress is not None
    assert container.task_manager is not None
    assert container.agent_runtime is not None
    assert container.checkpointer is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id

    try:
        # 1. Task 1 suspends in WAITING_FOR_USER via interaction.request_choice.
        r1 = container.telegram_ingress.handle_update(
            _tg_msg(840301, tg_uid, "Choose a database for me")
        )
        assert r1.outcome == IngressOutcome.ACCEPTED and r1.task_id is not None
        out1 = container.agent_runtime.poll_and_run_once(worker_id="w-conc-1")
        assert out1 is not None and out1.status == TaskStatus.WAITING_FOR_USER
        assert out1.interaction_id is not None and out1.checkpoint_id is not None

        t1_suspended = container.task_manager.require_task(r1.task_id)
        assert t1_suspended.conversation_id is not None
        assert t1_suspended.thread_id == str(t1_suspended.task_id)

        # Unfinished/suspended Task 1 must NOT be in conversation_messages yet.
        snap_before = container.task_manager.conversations.load_recent_context(
            conversation_id=t1_suspended.conversation_id,
            tenant_id=tid,
            owner_user_id=uid,
        )
        assert len(snap_before.messages) == 0

        # 2. While Task 1 is WAITING_FOR_USER, user sends Task 2 on another channel (voice) on the SAME conversation.
        t2_id = _submit_simulated_channel_turn(
            container,
            channel="voice",
            external_session_id="voice-conc-1",
            text="What is 6 * 7?",
        )
        t2 = container.task_manager.require_task(t2_id)
        assert t2.conversation_id == t1_suspended.conversation_id
        assert t2.thread_id != t1_suspended.thread_id

        out2 = container.agent_runtime.poll_and_run_once(worker_id="w-conc-2")
        assert out2 is not None and out2.status == TaskStatus.COMPLETED
        assert out2.final_answer == "Quick answer: 42."

        # Task 1's checkpoint and WAITING_FOR_USER state remain completely intact!
        t1_check = container.task_manager.require_task(r1.task_id)
        assert t1_check.status == TaskStatus.WAITING_FOR_USER
        assert t1_check.current_checkpoint_id == out1.checkpoint_id
        assert container.checkpointer.verify_checkpoint(
            t1_check.thread_id, out1.checkpoint_id, require_interrupt=True
        )

        # 3. User responds to Task 1's choice interaction; Task 1 resumes cleanly and completes.
        container.task_manager.submit_interaction_response(
            interaction_id=out1.interaction_id,
            responder_user_id=uid,
            selected_option_id="o0",
        )
        out1_resumed = container.agent_runtime.poll_and_run_once(worker_id="w-conc-3")
        assert out1_resumed is not None and out1_resumed.status == TaskStatus.COMPLETED
        assert out1_resumed.resumed_from_checkpoint is True
        assert "PostgreSQL" in (out1_resumed.final_answer or "")

        # Both completed turns now exist in conversation_messages (Task 2 completed first, Task 1 second).
        snap_after = container.task_manager.conversations.load_recent_context(
            conversation_id=t1_suspended.conversation_id,
            tenant_id=tid,
            owner_user_id=uid,
        )
        assert snap_after.conversation.last_turn_seq == 2
        assert {m.task_id for m in snap_after.messages} == {t2_id, r1.task_id}
    finally:
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())


# ---------------------------------------------------------------------------
# 6. Notes vs. MOD-10 Tool Selection & Accurate Terminology E2E
# ---------------------------------------------------------------------------


def test_stage_a_notes_vs_memory_tool_disambiguation_e2e() -> None:
    """When both Notes and MOD-10 memory tools are active, runtime disambiguates storage & persists accurately."""
    tg_uid = _fresh_int()
    settings = _stage_a_settings(
        tg_uid,
        conversation_memory_enabled=True,
        memory_tools_enabled=True,
        memory_curation_enabled=True,
        embedding_provider="stub",
    )

    def _handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        goal = next(m.content for m in reversed(req.messages) if m.role == ModelRole.USER)
        tool_ids = {t.tool_id for t in req.authorized_tools}
        sys_prompt = req.messages[0].content

        # Both tool families authorized + clear disambiguation guidance injected!
        assert NOTES_ADD_NOTE_ID in tool_ids
        assert MEMORY_REMEMBER_ID in tool_ids
        assert MEMORY_SEARCH_ID in tool_ids
        assert "Never describe notes.* records as MOD-10 long-term memory" in sys_prompt
        assert "[Conversation Context Guidance]" in sys_prompt

        has_mem_res = any(m.role == ModelRole.TOOL and m.tool_name == MEMORY_REMEMBER_ID for m in req.messages)
        has_note_res = any(m.role == ModelRole.TOOL and m.tool_name == NOTES_ADD_NOTE_ID for m in req.messages)

        if "prefer backend and AI" in goal:
            if not has_mem_res:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call-mem-pref",
                            tool_id=MEMORY_REMEMBER_ID,
                            arguments={
                                "content": "User prefers backend and AI development over frontend.",
                                "summary": "Development work preference",
                            },
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=40, completion_tokens=20, total_tokens=60),
                )
            return ModelGenerateResponse(
                content="Saved your development preference to MOD-10 long-term memory.",
                usage=TokenUsage(prompt_tokens=60, completion_tokens=15, total_tokens=75),
            )

        if "grocery note" in goal:
            if not has_note_res:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call-note-groc",
                            tool_id=NOTES_ADD_NOTE_ID,
                            arguments={"title": "Groceries", "body": "Milk, eggs, coffee"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=50, completion_tokens=20, total_tokens=70),
                )
            return ModelGenerateResponse(
                content="Saved 'Groceries' to your personal notes.",
                usage=TokenUsage(prompt_tokens=70, completion_tokens=15, total_tokens=85),
            )
        raise AssertionError(f"Unexpected goal: {goal!r}")

    model = _ScriptedModelAdapter(_handler)
    sender = _FakeTelegramSender()
    sender.supports_interactive_choices = True  # type: ignore[attr-defined]
    container = OrbiRuntimeContainer(settings, model_adapter=model, channel_sender=sender)
    asyncio.run(container.start())
    assert container.pools is not None
    assert container.owner_bootstrap is not None
    assert container.telegram_ingress is not None
    assert container.agent_runtime is not None
    tid = container.owner_bootstrap.tenant_id

    try:
        # Turn 1: Preference -> MOD-10 memory.remember@1.1.0 (NOT notes)
        r1 = container.telegram_ingress.handle_update(
            _tg_msg(840401, tg_uid, "Remember that I prefer backend and AI over frontend.")
        )
        assert r1.outcome == IngressOutcome.ACCEPTED
        out1 = container.agent_runtime.poll_and_run_once(worker_id="w-dis-1")
        assert out1 is not None and out1.status == TaskStatus.COMPLETED

        # Turn 2: Grocery note -> notes.add_note (NOT MOD-10)
        r2 = container.telegram_ingress.handle_update(
            _tg_msg(840402, tg_uid, "Add a grocery note for milk, eggs, and coffee.")
        )
        assert r2.outcome == IngressOutcome.ACCEPTED
        out2 = container.agent_runtime.poll_and_run_once(worker_id="w-dis-2")
        assert out2 is not None and out2.status == TaskStatus.COMPLETED

        # Verify authoritative DB storage separation: 1 row in orbi_memory.memory_units, 1 row in orbi_app.personal_notes.
        with container.pools.memory_connection() as mconn:
            mem_rows = mconn.execute(
                "SELECT content FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tid,),
            ).fetchall()
            assert len(mem_rows) == 1
            assert "backend and AI" in mem_rows[0]["content"]

        with container.pools.app_connection() as aconn:
            note_rows = aconn.execute(
                "SELECT title, body FROM orbi_app.personal_notes WHERE tenant_id = %s",
                (tid,),
            ).fetchall()
            assert len(note_rows) == 1
            assert note_rows[0]["title"] == "Groceries"
    finally:
        with container.pools.memory_connection() as mconn:
            mconn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tid,))
            mconn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tid,))
            mconn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tid,))
        with container.pools.app_connection() as aconn:
            aconn.execute("DELETE FROM orbi_app.personal_notes WHERE tenant_id = %s", (tid,))
        _cleanup_conversations_and_tasks(container.pools, tid)
        asyncio.run(container.stop())
