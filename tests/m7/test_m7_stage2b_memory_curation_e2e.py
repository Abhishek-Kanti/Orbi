"""M7 Stage 2B tests: Hardened conversational memory curation (`memory.remember@1.1.0`,
`memory.forget@1.0.0`, `memory.search@1.1.0`), trust/provenance locks, Tier-A/Tier-B sensitivity,
conflict/correction/tombstone re-remember standalone flows, cross-user isolation, and M6.5 meta-turn filtering.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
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
    provision_user_memory_curation_access,
)
from orbi.modules.mod03_tasks import (
    InteractionStatus,
    PresentationKind,
    TaskStatus,
)
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
    TokenUsage,
)
from orbi.modules.mod04_runtime.prompts import build_memory_guidance_section
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ClarificationCandidateStatus,
    DeletionState,
    ExtractedCandidateDraft,
    ExtractionResult,
    ExtractionStatus,
    ExtractionTurnInput,
    MemoryAuthContext,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
    assess_memory_sensitivity,
    evaluate_tier1_skip_filter,
)
from orbi.modules.mod18_delivery import ContentFormat, InteractionPresentation
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_REMEMBER_V11_VERSION,
    MEMORY_SEARCH_ID,
)


def _settings(**overrides: Any) -> OrbiSettings:
    defaults: dict[str, Any] = {
        "model_provider": "stub",
        "model_name": "stub-v1",
        "openfga_store_name": f"orbi-s2b-{uuid4().hex[:8]}",
        "telegram_enabled": False,
        "enable_background_workers": False,
        "telegram_owner_user_id": None,
        "memory_tools_enabled": True,
        "memory_curation_enabled": True,
        "memory_extraction_enabled": False,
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

    supports_interactive_choices = True

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.edits: list[dict[str, Any]] = []
        self.callback_acks: list[dict[str, Any]] = []
        self._next_msg_id = 9100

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
        self.edits.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "raw_text": text,
                "presentation": presentation,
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


class _ScriptedModelAdapter:
    """Deterministic ModelAdapterPort executing scripted tool-call / text responses while recording requests."""

    def __init__(self, responses: Sequence[ModelGenerateResponse]) -> None:
        self._responses = list(responses)
        self.requests: list[ModelGenerateRequest] = []
        self.tool_observations: list[dict[str, Any]] = []

    @property
    def provider_name(self) -> str:
        return "stub"

    @property
    def model_name(self) -> str:
        return "scripted-stage2b"

    def push(self, *responses: ModelGenerateResponse) -> None:
        self._responses.extend(responses)

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        self.requests.append(request)
        trailing_tools: list[dict[str, Any]] = []
        for msg in reversed(request.messages):
            if msg.role.value != "tool":
                break
            try:
                trailing_tools.append(json.loads(msg.content))
            except Exception:
                trailing_tools.append({"raw": msg.content})
        for obs in reversed(trailing_tools):
            self.tool_observations.append(obs)
        if not self._responses:
            return ModelGenerateResponse(
                content="Done.",
                usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
            )
        return self._responses.pop(0)


class _EchoingExtractor:
    """Test extractor that proposes whatever utterance text reaches it (to prove Tier-1 skipped meta-turns)."""

    def __init__(self) -> None:
        self.called_utterances: list[str] = []

    def extract(self, turn_input: ExtractionTurnInput) -> ExtractionResult:
        self.called_utterances.append(turn_input.user_utterance)
        text = turn_input.user_utterance
        return ExtractionResult(
            status=ExtractionStatus.EXTRACTED,
            extractor_name="echo-test",
            candidates=(
                ExtractedCandidateDraft(
                    content=text,
                    summary=text[:120],
                    evidence_quote=text[:80],
                    grounding_verified=True,
                    confidence=0.95,
                    sensitivity_assessment=assess_memory_sensitivity(text),
                ),
            ),
        )


_UPDATE_SEQ = 200_000_000 + int(uuid4().int % 700_000_000)


def _run_async(coro: Any) -> Any:
    return asyncio.run(coro)


def _clean_stale_pending_queues(container: OrbiRuntimeContainer) -> None:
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


def _send_telegram_message(
    container: OrbiRuntimeContainer,
    *,
    telegram_user_id: int,
    text: str,
) -> Any:
    global _UPDATE_SEQ
    assert container.telegram_ingress is not None
    _UPDATE_SEQ += 1
    upd = Update.model_validate(
        {
            "update_id": _UPDATE_SEQ,
            "message": {
                "message_id": _UPDATE_SEQ % 100000,
                "date": 1732400000,
                "chat": {"id": telegram_user_id, "type": "private"},
                "from": {
                    "id": telegram_user_id,
                    "is_bot": False,
                    "first_name": "Tester",
                },
                "text": text,
            },
        }
    )
    return container.telegram_ingress.handle_update(upd)


def _tap_button(
    container: OrbiRuntimeContainer,
    *,
    telegram_user_id: int,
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
                "chat_instance": f"ci-{telegram_user_id}",
                "data": cb_data,
                "message": {
                    "message_id": 9201,
                    "date": 1732400000,
                    "chat": {"id": telegram_user_id, "type": "private"},
                    "text": "Memory confirmation prompt",
                },
            },
        }
    )
    return container.telegram_ingress.handle_update(upd)


def _create_second_member_with_curation(
    container: OrbiRuntimeContainer,
    *,
    tenant_id: UUID,
    telegram_user_id: int,
    handle: str,
) -> UUID:
    assert (
        container.pools is not None
        and container.binding_repo is not None
        and container.authz_service is not None
    )
    second_uid = uuid4()
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (second_uid, handle, f"Member {handle}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'MEMBER')
            """,
            (tenant_id, second_uid),
        )
    container.binding_repo.upsert_binding(
        tenant_id=tenant_id,
        user_id=second_uid,
        channel="telegram",
        external_user_id=str(telegram_user_id),
        external_chat_id=str(telegram_user_id),
    )
    container.authz_service.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", second_uid),
                relation="member",
                object=format_ref("tenant", tenant_id),
            ),
            TupleKey(
                user=format_ref("user", second_uid),
                relation="allowed_user",
                object=f"agent:{container.settings.default_agent_id}",
            ),
        ],
        actor="test:stage2b",
    )
    provision_user_memory_curation_access(
        container.authz_service,
        tenant_id=tenant_id,
        user_id=second_uid,
        agent_id=container.settings.default_agent_id,
        instance_id=container.settings.instance_id,
        actor="test:stage2b",
    )
    return second_uid


# ---------------------------------------------------------------------------
# 1. Feature Flag Off vs. On & M6.4 Prompt Invariance
# ---------------------------------------------------------------------------


def test_stage2b_feature_flag_gating_and_prompt_invariance() -> None:
    """With curation off, write tools are unavailable & prompts stay byte-identical; with curation on, v1.1.0 is active."""
    # Exact M6.4 prompt invariance when curation is off.
    m64_only = build_memory_guidance_section(has_memory_search=True)
    m64_explicit_off = build_memory_guidance_section(
        has_memory_search=True,
        has_memory_remember=False,
        has_memory_forget=False,
    )
    assert m64_only is not None and m64_explicit_off == m64_only
    assert "memory.remember" not in m64_only.content
    assert "memory.forget" not in m64_only.content

    # Curation guidance appears ONLY when remember/forget are authorized.
    curation_sec = build_memory_guidance_section(
        has_memory_search=True,
        has_memory_remember=True,
        has_memory_forget=True,
    )
    assert curation_sec is not None
    assert "memory.remember" in curation_sec.content
    assert "memory.forget" in curation_sec.content

    # Flag off: write tools absent from agent config, discovery, and ingress bindings.
    tg_off = 810001
    model_off = _ScriptedModelAdapter(
        [
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="call-blocked-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={"content": "Should be blocked"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="Unable to save memory right now."),
        ]
    )
    sender_off = _RecordingTelegramSender()
    c_off = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2b-off-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=tg_off,
            memory_tools_enabled=True,
            memory_curation_enabled=False,
        ),
        model_adapter=model_off,
        channel_sender=sender_off,
    )
    _run_async(c_off.start())
    try:
        _clean_stale_pending_queues(c_off)
        assert c_off.agent_registry is not None and c_off.task_manager is not None
        agent = c_off.agent_registry.get_agent_definition(c_off.settings.default_agent_id)
        assert agent is not None
        assert MEMORY_SEARCH_ID in agent.configured_tool_ids
        assert MEMORY_REMEMBER_ID not in agent.configured_tool_ids
        assert MEMORY_FORGET_ID not in agent.configured_tool_ids

        ing = _send_telegram_message(c_off, telegram_user_id=tg_off, text="Remember I like tea")
        assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
        task = c_off.task_manager.require_task(ing.task_id)
        assert MEMORY_SEARCH_ID in task.input_payload["tool_target_resources"]
        assert MEMORY_REMEMBER_ID not in task.input_payload["tool_target_resources"]
        assert MEMORY_FORGET_ID not in task.input_payload["tool_target_resources"]

        c_off.process_once()
        # First model request MUST NOT expose memory.remember or memory.forget in authorized_tools!
        exposed_ids = {t.tool_id for t in model_off.requests[0].authorized_tools}
        assert MEMORY_SEARCH_ID in exposed_ids
        assert MEMORY_REMEMBER_ID not in exposed_ids
        assert MEMORY_FORGET_ID not in exposed_ids
        # Forced call to memory.remember is blocked with MEMORY_WRITE_TOOL_DEFERRED!
        assert any(
            obs.get("error_code") == "MEMORY_WRITE_TOOL_DEFERRED"
            for obs in model_off.tool_observations
        )
    finally:
        _run_async(c_off.stop())


# ---------------------------------------------------------------------------
# 2. Novel Explicit Remember, Inspection, Forgery Blocking, Tier-A & Tier-B
# ---------------------------------------------------------------------------


def test_stage2b_novel_remember_forgery_rejection_tier_a_and_tier_b() -> None:
    """Verify Option 2B-1 novel save, LLM forgery blocking, Tier-A rejection, and Tier-B standalone confirmation."""
    tg_uid = 820001
    model = _ScriptedModelAdapter([])
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2b-trust-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=tg_uid,
            memory_tools_enabled=True,
            memory_curation_enabled=True,
        ),
        model_adapter=model,
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert (
            container.owner_bootstrap is not None
            and container.tool_registry is not None
            and container.memory_store is not None
            and container.memory_resolution_engine is not None
            and container.task_manager is not None
        )
        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        tm = container.task_manager
        store = container.memory_store
        engine = container.memory_resolution_engine

        # Hardened immutable memory.remember@1.1.0 is the active version!
        rem_def = container.tool_registry.get_tool_definition(MEMORY_REMEMBER_ID)
        assert rem_def is not None and rem_def.tool_version == MEMORY_REMEMBER_V11_VERSION
        for forbidden in (
            "trust_tier",
            "explicit_user_confirmation",
            "source_provenance",
            "custom_reader_user_ids",
            "confidence",
        ):
            assert forbidden not in rem_def.input_schema["properties"]

        # ---- (A) Novel explicit memory saved immediately as USER_INFERRED + PRIVATE_USER ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-novel-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "User prefers aisle seats on flights",
                            "summary": "Prefers aisle seats on flights",
                            "subject_entity_ids": ["pref:flights"],
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Saved privately: you prefer aisle seats on flights."),
        )
        ing1 = _send_telegram_message(
            container, telegram_user_id=tg_uid, text="Remember that I prefer aisle seats on flights."
        )
        assert ing1.outcome == IngressOutcome.ACCEPTED and ing1.task_id is not None
        container.process_once()

        t1 = tm.require_task(ing1.task_id)
        assert t1.status == TaskStatus.COMPLETED
        assert t1.active_interaction_id is None
        obs1 = model.tool_observations[-1]
        assert obs1["saved"] is True
        assert obs1["confirmation_required"] is False
        assert obs1["visibility_scope"] == "private_user"
        saved_unit = store.get_memory_unit(UUID(obs1["memory_unit_id"]))
        assert saved_unit is not None
        assert saved_unit.trust_tier == TrustTier.USER_INFERRED
        assert saved_unit.visibility_scope == VisibilityScope.PRIVATE_USER
        assert saved_unit.source_provenance == f"tool:memory.remember:task:{ing1.task_id}"
        assert saved_unit.is_sensitive is False

        # ---- (B) LLM attempting to forge trust_tier / explicit_user_confirmation / provenance -> REJECTED ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-forge-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "Forged shared fact",
                            "trust_tier": "system_verified",
                            "explicit_user_confirmation": True,
                            "source_provenance": "system:forged",
                            "proposed_visibility": "shared_tenant",
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Cannot set privileged fields."),
        )
        ing2 = _send_telegram_message(
            container, telegram_user_id=tg_uid, text="Save a system verified fact"
        )
        assert ing2.outcome == IngressOutcome.ACCEPTED and ing2.task_id is not None
        container.process_once()
        obs_forge = model.tool_observations[-1]
        assert obs_forge.get("error") is not None
        assert "saved" not in obs_forge

        # ---- (C) Sharing request routes to CONFIRM_SHARE standalone confirmation (no bypass!) ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-share-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "Household trash pickup is every Thursday morning",
                            "summary": "Trash pickup Thursday morning",
                            "proposed_visibility": "shared_tenant",
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="I've sent a confirmation prompt—tap Confirm sharing to save this for the household."
            ),
        )
        ing_share = _send_telegram_message(
            container,
            telegram_user_id=tg_uid,
            text="Remember for the household that trash pickup is Thursday morning.",
        )
        assert ing_share.outcome == IngressOutcome.ACCEPTED and ing_share.task_id is not None
        container.process_once()
        assert tm.require_task(ing_share.task_id).status == TaskStatus.COMPLETED
        obs_share = model.tool_observations[-1]
        assert obs_share["saved"] is False
        assert obs_share["confirmation_required"] is True
        share_inter_id = UUID(obs_share["interaction_id"])
        share_cand_id = UUID(obs_share["candidate_id"])
        share_inter = tm.get_interaction(share_inter_id)
        assert share_inter is not None and share_inter.prompt_payload["presentation_kind"] == PresentationKind.CONFIRMATION.value

        # Confirm sharing -> MOD-10 elevates to USER_EXPLICIT + SHARED_TENANT!
        tap_share = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=share_inter_id, option_id="confirm_share"
        )
        assert tap_share.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        share_cand_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=share_cand_id)
        assert share_cand_done is not None and share_cand_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert share_cand_done.resolved_memory_unit_id is not None
        shared_unit = store.get_memory_unit(share_cand_done.resolved_memory_unit_id)
        assert shared_unit is not None
        assert shared_unit.visibility_scope == VisibilityScope.SHARED_TENANT
        assert shared_unit.trust_tier == TrustTier.USER_EXPLICIT

        # ---- (D) Tier-A secret hard-rejected with zero persistence and zero plaintext audit ----
        secret_val = "sk-proj-TestSecretKey9876543210ABCDEF"
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-secret-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={"content": f"My API key is {secret_val}"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="I cannot store secrets or API keys in memory."),
        )
        ing_sec = _send_telegram_message(
            container, telegram_user_id=tg_uid, text=f"Remember my API key is {secret_val}"
        )
        assert ing_sec.outcome == IngressOutcome.ACCEPTED and ing_sec.task_id is not None
        container.process_once()
        obs_sec = model.tool_observations[-1]
        assert obs_sec.get("error_code") == "MEMORY_SECRET_BLOCKED"
        assert container.pools is not None
        with container.pools.app_connection() as conn:
            audit_rows = conn.execute(
                """
                SELECT details
                FROM orbi_app.audit_events
                WHERE tenant_id = %s AND event_type = 'memory.remember.tier_a_secret_blocked'
                """,
                (tenant_id,),
            ).fetchall()
            assert len(audit_rows) == 1
            assert secret_val not in str(audit_rows[0]["details"])

        # ---- (E) Tier-B sensitive personal info requires standalone confirmation & persists PRIVATE_USER + sensitive ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-tierb-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "User takes 50 mg metformin daily for diabetes",
                            "summary": "Takes 50 mg metformin daily",
                            "proposed_visibility": "shared_tenant",  # Must be forced private!
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="This looks like sensitive medical info. Please tap the confirmation button to save it privately."
            ),
        )
        ing_tb = _send_telegram_message(
            container,
            telegram_user_id=tg_uid,
            text="Remember I take 50 mg metformin daily for diabetes.",
        )
        assert ing_tb.outcome == IngressOutcome.ACCEPTED and ing_tb.task_id is not None
        container.process_once()
        assert tm.require_task(ing_tb.task_id).status == TaskStatus.COMPLETED
        obs_tb = model.tool_observations[-1]
        assert obs_tb["saved"] is False
        assert obs_tb["confirmation_required"] is True
        assert obs_tb["reason"] == "TIER_B_SENSITIVE_CONFIRMATION_REQUIRED"
        assert obs_tb["visibility_scope"] == "private_user"
        tb_cand_id = UUID(obs_tb["candidate_id"])
        tb_inter_id = UUID(obs_tb["interaction_id"])
        tb_inter = tm.get_interaction(tb_inter_id)
        assert tb_inter is not None
        assert tb_inter.prompt_payload["title"] == "Confirm Saving Sensitive Memory"
        assert tb_inter.prompt_payload["presentation_kind"] == PresentationKind.CONFIRMATION.value

        # Confirm saving Tier-B sensitive info -> commits as is_sensitive=True, PRIVATE_USER, USER_EXPLICIT!
        tap_tb = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=tb_inter_id, option_id="confirm_save"
        )
        assert tap_tb.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        tb_cand_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=tb_cand_id)
        assert tb_cand_done is not None and tb_cand_done.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert tb_cand_done.resolved_memory_unit_id is not None
        tb_unit = store.get_memory_unit(tb_cand_done.resolved_memory_unit_id)
        assert tb_unit is not None
        assert tb_unit.is_sensitive is True
        assert tb_unit.visibility_scope == VisibilityScope.PRIVATE_USER
        assert tb_unit.trust_tier == TrustTier.USER_EXPLICIT
        assert tb_unit.created_by_user_id == owner_id
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 3. Conflict/Correction, Forget Confirmation/Disambiguation, Tombstone Re-Remember
# ---------------------------------------------------------------------------


def test_stage2b_conflict_correction_forget_and_tombstone_reremember() -> None:
    """Verify full E2E correction with history, single & multi forget confirmation, deletion verification, and tombstoned re-remember."""
    tg_uid = 830001
    model = _ScriptedModelAdapter([])
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2b-flow-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=tg_uid,
            memory_tools_enabled=True,
            memory_curation_enabled=True,
        ),
        model_adapter=model,
        channel_sender=sender,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert (
            container.owner_bootstrap is not None
            and container.memory_store is not None
            and container.memory_resolution_engine is not None
            and container.task_manager is not None
        )
        tenant_id = container.owner_bootstrap.tenant_id
        owner_id = container.owner_bootstrap.owner_user_id
        auth_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=owner_id,
            actor_principal=format_ref("user", owner_id),
        )
        tm = container.task_manager
        store = container.memory_store
        engine = container.memory_resolution_engine

        # ---- (1) Save initial city memory, then explicitly update/correct via standalone confirmation ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-city-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "User lives in Bengaluru",
                            "summary": "Lives in Bengaluru",
                            "subject_entity_ids": ["person:owner_city"],
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Saved that you live in Bengaluru."),
        )
        ing_c1 = _send_telegram_message(container, telegram_user_id=tg_uid, text="Remember I live in Bengaluru.")
        assert ing_c1.outcome == IngressOutcome.ACCEPTED
        container.process_once()
        orig_city_id = UUID(model.tool_observations[-1]["memory_unit_id"])

        # Update to Pune -> must quarantine (allow_auto_supersede=False) and complete task cleanly!
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-city-2",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "User moved to Pune",
                            "summary": "Moved to Pune",
                            "subject_entity_ids": ["person:owner_city"],
                            "proposed_outcome": "SUPERSEDE_SUCCESSION",
                            "target_memory_unit_id": str(orig_city_id),
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Please confirm how to update your city using the prompt buttons."),
        )
        ing_c2 = _send_telegram_message(container, telegram_user_id=tg_uid, text="Actually I moved to Pune.")
        assert ing_c2.outcome == IngressOutcome.ACCEPTED and ing_c2.task_id is not None
        container.process_once()
        assert tm.require_task(ing_c2.task_id).status == TaskStatus.COMPLETED
        obs_c2 = model.tool_observations[-1]
        assert obs_c2["saved"] is False and obs_c2["confirmation_required"] is True
        city_inter_id = UUID(obs_c2["interaction_id"])
        city_cand_id = UUID(obs_c2["candidate_id"])

        tap_city = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=city_inter_id, option_id="supersede_new"
        )
        assert tap_city.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        city_cand_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=city_cand_id)
        assert city_cand_done is not None and city_cand_done.resolved_memory_unit_id is not None
        new_city_id = city_cand_done.resolved_memory_unit_id
        old_city = store.get_memory_unit(orig_city_id)
        new_city = store.get_memory_unit(new_city_id)
        assert old_city is not None and old_city.superseded_by == new_city_id and old_city.recorded_to is not None
        assert new_city is not None and new_city.trust_tier == TrustTier.USER_EXPLICIT

        # Historical inspection via memory.search returns superseded Bengaluru fact!
        hist = store.search_authorized_memories(
            auth_ctx=auth_ctx,
            query="Bengaluru",
            temporal_mode=TemporalQueryMode.HISTORICAL,
        )
        assert any(u.memory_unit_id == orig_city_id for u in hist.items)

        # ---- (2) Single-target forget via memory.forget -> standalone confirm -> durable COMPLETED deletion ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-forget-1",
                        tool_id=MEMORY_FORGET_ID,
                        arguments={"query": "Pune"},
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="I've sent a deletion confirmation prompt. Tap Confirm permanent deletion to erase it."
            ),
        )
        ing_f1 = _send_telegram_message(container, telegram_user_id=tg_uid, text="Forget that I moved to Pune.")
        assert ing_f1.outcome == IngressOutcome.ACCEPTED and ing_f1.task_id is not None
        container.process_once()
        assert tm.require_task(ing_f1.task_id).status == TaskStatus.COMPLETED
        obs_f1 = model.tool_observations[-1]
        assert obs_f1["status"] == "CONFIRMATION_REQUIRED"
        f1_inter_id = UUID(obs_f1["interaction_id"])
        # Memory MUST STILL BE ACTIVE until user taps Confirm!
        assert store.get_memory_unit(new_city_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]

        tap_f1 = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=f1_inter_id, option_id="confirm_del"
        )
        assert tap_f1.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        pune_tombstone = store.get_memory_unit(new_city_id)
        assert pune_tombstone is not None
        assert pune_tombstone.deletion_state == DeletionState.COMPLETED
        assert pune_tombstone.content is None
        pune_deleted_at = pune_tombstone.deleted_at

        # ---- (3) Explicit re-remember of tombstoned fact -> standalone confirmation -> fresh USER_EXPLICIT unit ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-rerem-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={"content": "User moved to Pune", "summary": "Moved to Pune"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="That memory was previously deleted. Tap confirm to save it again."),
        )
        ing_rr = _send_telegram_message(container, telegram_user_id=tg_uid, text="Actually remember I moved to Pune.")
        assert ing_rr.outcome == IngressOutcome.ACCEPTED and ing_rr.task_id is not None
        container.process_once()
        assert tm.require_task(ing_rr.task_id).status == TaskStatus.COMPLETED
        obs_rr = model.tool_observations[-1]
        assert obs_rr["saved"] is False
        assert obs_rr["confirmation_required"] is True
        assert obs_rr["reason"] == "TOMBSTONED_MEMORY_REREMEMBER_CONFIRMATION_REQUIRED"
        rr_inter_id = UUID(obs_rr["interaction_id"])
        rr_cand_id = UUID(obs_rr["candidate_id"])
        rr_inter = tm.get_interaction(rr_inter_id)
        assert rr_inter is not None and rr_inter.prompt_payload["title"] == "Confirm Re-Saving Deleted Memory"

        tap_rr = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=rr_inter_id, option_id="confirm_save"
        )
        assert tap_rr.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        rr_done = engine.get_candidate(tenant_id=tenant_id, candidate_id=rr_cand_id)
        assert rr_done is not None and rr_done.resolved_memory_unit_id is not None
        assert rr_done.resolved_memory_unit_id != new_city_id
        fresh_unit = store.get_memory_unit(rr_done.resolved_memory_unit_id)
        assert fresh_unit is not None
        assert fresh_unit.trust_tier == TrustTier.USER_EXPLICIT
        assert fresh_unit.deletion_state == DeletionState.ACTIVE
        # Old tombstone MUST NEVER be mutated or reactivated!
        old_tombstone_again = store.get_memory_unit(new_city_id)
        assert old_tombstone_again is not None
        assert old_tombstone_again.deletion_state == DeletionState.COMPLETED
        assert old_tombstone_again.content is None
        assert old_tombstone_again.deleted_at == pune_deleted_at

        # ---- (4) Multi-target forget disambiguation ----
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-tea-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={"content": "User brews green jasmine beverage daily", "summary": "Green jasmine beverage"},
                    ),
                    ModelToolCall(
                        call_id="c-tea-2",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={"content": "User brews black Assam beverage weekends", "summary": "Black Assam beverage"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="Saved both beverage notes."),
        )
        _send_telegram_message(container, telegram_user_id=tg_uid, text="Remember both beverage habits.")
        container.process_once()
        tea1_id = UUID(model.tool_observations[-2]["memory_unit_id"])
        tea2_id = UUID(model.tool_observations[-1]["memory_unit_id"])

        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-forget-multi",
                        tool_id=MEMORY_FORGET_ID,
                        arguments={"query": "brews beverage"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="Multiple matches found—choose which one to delete."),
        )
        ing_fm = _send_telegram_message(container, telegram_user_id=tg_uid, text="Forget my beverage habit.")
        assert ing_fm.outcome == IngressOutcome.ACCEPTED
        container.process_once()
        obs_fm = model.tool_observations[-1]
        assert obs_fm["status"] == "DISAMBIGUATION_REQUIRED"
        fm_inter_id = UUID(obs_fm["interaction_id"])
        fm_inter = tm.get_interaction(fm_inter_id)
        assert fm_inter is not None
        opt_tea1 = next(
            opt["option_id"]
            for opt in fm_inter.prompt_payload["options"]
            if opt.get("memory_unit_id") == str(tea1_id)
        )
        tap_fm = _tap_button(
            container, telegram_user_id=tg_uid, interaction_id=fm_inter_id, option_id=opt_tea1
        )
        assert tap_fm.outcome == IngressOutcome.ACCEPTED
        container.reconcile_memory_once()
        assert store.get_memory_unit(tea1_id).deletion_state == DeletionState.COMPLETED  # type: ignore[union-attr]
        assert store.get_memory_unit(tea2_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
    finally:
        _run_async(container.stop())


# ---------------------------------------------------------------------------
# 4. Cross-User Isolation & M6.5 Meta-Turn Extraction Filtering
# ---------------------------------------------------------------------------


def test_stage2b_cross_user_isolation_and_m65_meta_turn_filtering() -> None:
    """User B cannot inspect/forget/modify User A's private memories, and M6.5 skips memory-management meta-turns."""
    # Unit assertions for expanded Tier-1 meta-turn skip filter.
    for meta_turn, expected_reason in [
        ("Forget that I drink oat milk", "EXPLICIT_FORGET_INTENT"),
        ("Please forget I live in Bengaluru", "EXPLICIT_FORGET_INTENT"),
        ("Clear all my memories", "EXPLICIT_FORGET_INTENT"),
        ("What do you remember about my favorite coffee?", "MEMORY_INSPECTION_META_TURN"),
        ("List what you remember about me", "MEMORY_INSPECTION_META_TURN"),
        ("Show my memories", "MEMORY_INSPECTION_META_TURN"),
    ]:
        dec = evaluate_tier1_skip_filter(meta_turn)
        assert dec.should_skip is True, f"Expected skip for {meta_turn!r}"
        assert dec.reason == expected_reason

    # Ordinary declarative statements remain eligible.
    normal_dec = evaluate_tier1_skip_filter("I live in Pune and work at Acme Corp.")
    assert normal_dec.should_skip is False

    owner_tg = 840001
    member_tg = 840002
    model = _ScriptedModelAdapter([])
    sender = _RecordingTelegramSender()
    echo_extractor = _EchoingExtractor()
    container = OrbiRuntimeContainer(
        _settings(
            owner_tenant_slug=f"s2b-iso-{uuid4().hex[:8]}",
            owner_user_handle=f"owner-{uuid4().hex[:8]}",
            telegram_owner_user_id=owner_tg,
            memory_tools_enabled=True,
            memory_curation_enabled=True,
            memory_extraction_enabled=True,
        ),
        model_adapter=model,
        channel_sender=sender,
        memory_extractor=echo_extractor,
    )
    _run_async(container.start())
    try:
        _clean_stale_pending_queues(container)
        assert (
            container.owner_bootstrap is not None
            and container.memory_store is not None
            and container.task_manager is not None
        )
        tenant_id = container.owner_bootstrap.tenant_id
        _create_second_member_with_curation(
            container,
            tenant_id=tenant_id,
            telegram_user_id=member_tg,
            handle=f"bob-{uuid4().hex[:6]}",
        )
        store = container.memory_store

        # User A saves a private memory.
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-alice-priv",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "Alice hides spare house key under ceramic frog",
                            "summary": "Spare key under ceramic frog",
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Saved privately."),
        )
        _send_telegram_message(container, telegram_user_id=owner_tg, text="Remember where my spare key is.")
        container.process_once()
        alice_mid = UUID(model.tool_observations[-1]["memory_unit_id"])
        echo_extractor.called_utterances.clear()

        # User B attempts to search, forget by ID, and overwrite User A's private memory -> zero leak, zero mutation!
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-bob-search",
                        tool_id=MEMORY_SEARCH_ID,
                        arguments={"query": "ceramic frog"},
                    ),
                    ModelToolCall(
                        call_id="c-bob-forget",
                        tool_id=MEMORY_FORGET_ID,
                        arguments={"memory_unit_id": str(alice_mid)},
                    ),
                    ModelToolCall(
                        call_id="c-bob-overwrite",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "content": "Overwritten by Bob",
                            "target_memory_unit_id": str(alice_mid),
                            "proposed_outcome": "SUPERSEDE_CORRECTION",
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="No matching memories found."),
        )
        _send_telegram_message(
            container,
            telegram_user_id=member_tg,
            text="What do you remember about my favorite ceramic frog?",
        )
        container.process_once()
        search_obs = model.tool_observations[-3]
        forget_obs = model.tool_observations[-2]
        overwrite_obs = model.tool_observations[-1]
        assert "EMPTY" in str(search_obs)
        assert "ceramic frog" not in str(search_obs).lower()
        assert forget_obs["status"] == "NOT_FOUND"
        assert overwrite_obs.get("error_code") == "MEMORY_RESOLUTION_ERROR"
        # Alice's memory remains intact!
        alice_unit = store.get_memory_unit(alice_mid)
        assert alice_unit is not None and alice_unit.deletion_state == DeletionState.ACTIVE

        # User A sends a deletion meta-turn; M6.5 extraction worker MUST skip it without calling extractor!
        model.push(
            ModelGenerateResponse(
                content="",
                tool_calls=(
                    ModelToolCall(
                        call_id="c-alice-forget",
                        tool_id=MEMORY_FORGET_ID,
                        arguments={"query": "ceramic frog"},
                    ),
                ),
            ),
            ModelGenerateResponse(content="Tap confirm to delete."),
        )
        _send_telegram_message(
            container,
            telegram_user_id=owner_tg,
            text="Please forget I hide the spare house key under the ceramic frog.",
        )
        container.process_once()
        # Verify EchoingExtractor was NEVER invoked for either the inspection turn or the forget meta-turn!
        assert echo_extractor.called_utterances == []
    finally:
        _run_async(container.stop())
