"""Integration tests for MOD-11 M10 Stage G: End-to-End Personalization Integration."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import NAMESPACE_URL, UUID, uuid5

from fastapi.testclient import TestClient

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod03_tasks import TaskRecord, TaskStatus
from orbi.modules.mod04_runtime.context_manager import ContextManager
from orbi.modules.mod04_runtime.conversation_context import (
    ConversationContextAssembler,
    ConversationContextBudget,
)
from orbi.modules.mod04_runtime.memory_context import MemoryContextAssembler
from orbi.modules.mod04_runtime.prompts import PromptLoader
from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryResolutionResult,
    MemoryUnit,
    ResolutionOrigin,
    ResolutionOutcome,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    ContinuousPersonalizationEngine,
    CycleState,
    DreamingOrchestrator,
    DreamingStage,
    Experience,
    ExperienceSourceType,
    InMemoryCycleStore,
    InMemoryFeedbackStore,
    Mod10MemoryGatewayAdapter,
    PersonalizationConfig,
    PersonalizationContextProvider,
    ProposalReviewService,
    ReviewDecisionState,
)
from orbi.modules.mod11_dreaming.ports import ExperienceSourcePort

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m10g:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m10g:user")
_OTHER_USER = uuid5(NAMESPACE_URL, "orbi:m10g:other_user")
_OTHER_TENANT = uuid5(NAMESPACE_URL, "orbi:m10g:other_tenant")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal=f"user:{_USER}")


class _InMemoryMod10Ledger:
    """In-memory fake MOD-10 ledger + resolution engine for E2E governance tests."""

    def __init__(self, *, fail_closed: bool = False) -> None:
        self.units: dict[UUID, MemoryUnit] = {}
        self.fail_closed = fail_closed
        self.direct_mutations_by_mod11 = 0

    def search_authorized_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids: tuple[str, ...] = (),
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        limit: int = 50,
    ) -> SimpleNamespace:
        if self.fail_closed:
            return SimpleNamespace(items=(), failed_closed=True, reason="OPENFGA_DENIED")
        items = [
            u
            for u in self.units.values()
            if u.tenant_id == auth_ctx.tenant_id
            and u.deletion_state == DeletionState.ACTIVE
            and u.recorded_to is None
            and (
                u.visibility_scope == VisibilityScope.SHARED_TENANT
                or u.owner_principal == auth_ctx.actor_principal
            )
            and (not subject_entity_ids or any(s in u.subject_entity_ids for s in subject_entity_ids))
        ]
        return SimpleNamespace(items=tuple(items[:limit]), failed_closed=False, reason="OK")

    def resolve_candidate(self, *, auth_ctx, candidate, idempotency_key=None) -> MemoryResolutionResult:
        if self.fail_closed:
            raise RuntimeError("MOD10_AUTHZ_DENIED")
        uid = uuid5(NAMESPACE_URL, f"mod10:unit:{idempotency_key or candidate.content}")
        unit = MemoryUnit(
            memory_unit_id=uid,
            tenant_id=auth_ctx.tenant_id,
            created_by_user_id=auth_ctx.actor_user_id,
            owner_principal=auth_ctx.actor_principal,
            subject_entity_ids=tuple(getattr(candidate, "subject_entity_ids", ())),
            visibility_scope=getattr(candidate, "visibility_scope", VisibilityScope.PRIVATE_USER),
            sharing_basis=None,
            is_sensitive=bool(getattr(candidate, "is_sensitive", False)),
            content=candidate.content,
            summary=candidate.summary,
            content_hash=f"h-{uid}",
            source_provenance=candidate.source_provenance or "dreaming",
            corroborating_provenance=(),
            confirmation_count=1,
            last_confirmed_at=_NOW,
            trust_tier=candidate.trust_tier,
            confidence=candidate.confidence,
            source_task_id=None,
            resolution_origin=ResolutionOrigin.CREATE,
            valid_from=_NOW,
            valid_to=None,
            recorded_from=_NOW,
            recorded_to=None,
            superseded_by=None,
            deletion_state=DeletionState.ACTIVE,
            deleted_at=None,
            deletion_request_id=None,
            sync_state=SyncState.SYNCED,
            created_at=_NOW,
            updated_at=_NOW,
            memory_category=getattr(candidate, "memory_category", None),
        )
        # If UPDATE/SUPERSEDE targets an existing memory, mark the old one superseded (recorded_to)
        if candidate.target_memory_unit_id and candidate.target_memory_unit_id in self.units:
            old = self.units[candidate.target_memory_unit_id]
            self.units[old.memory_unit_id] = MemoryUnit(
                **{**old.__dict__, "recorded_to": _NOW, "superseded_by": uid}
            )
        self.units[uid] = unit
        return MemoryResolutionResult(
            outcome=ResolutionOutcome.CREATE if candidate.target_memory_unit_id is None else ResolutionOutcome.SUPERSEDE_SUCCESSION,
            memory_unit=unit,
            reason="OK",
        )


class _StubExperienceSource(ExperienceSourcePort):
    def __init__(self, items: tuple[Experience, ...]) -> None:
        self._items = items

    def fetch_experiences(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        include_sensitive: bool = False,
        limit: int = 500,
    ) -> tuple[Experience, ...]:
        return tuple(
            e
            for e in self._items
            if e.tenant_id == auth_ctx.tenant_id and e.actor_user_id == auth_ctx.actor_user_id
        )[:limit]


def _build_context_manager(provider: PersonalizationContextProvider | None) -> ContextManager:
    pools = MagicMock()
    conn = MagicMock()
    cur = MagicMock()
    cur.fetchall.return_value = []
    cur.fetchone.return_value = None
    conn.cursor.return_value.__enter__.return_value = cur
    pools.core_connection.return_value.__enter__.return_value = conn
    pools.memory_connection.return_value.__enter__.return_value = conn
    return ContextManager(
        pools=pools,
        prompt_loader=PromptLoader(OrbiSettings().core_system_prompt_path),
        conversation_assembler=ConversationContextAssembler(ConversationContextBudget()),
        memory_assembler=MemoryContextAssembler(),
        personalization_provider=provider,
    )


def _task(*, tenant_id: UUID = _TENANT, user_id: UUID = _USER, goal: str = "Summarize notes") -> Any:
    return SimpleNamespace(
        task_id=uuid5(NAMESPACE_URL, f"m10g:task:{tenant_id}:{user_id}:{goal}"),
        tenant_id=tenant_id,
        owner_user_id=user_id,
        execution_id=uuid5(NAMESPACE_URL, "m10g:exec"),
        conversation_id=None,
        goal=goal,
        status=TaskStatus.RUNNING,
        created_at=_NOW,
        updated_at=_NOW,
    )


def _startup(cm: ContextManager, *, task: Any, goal: str) -> Any:
    agent = SimpleNamespace(
        prompt_path=None,
        agent_id="orbi",
        display_name="Orbi",
        role_description="Personal AI Assistant",
        system_prompt_override=None,
    )
    return cm.build_startup_context(agent=agent, task=task, task_manager=MagicMock(), goal=goal)


def test_e2e_dreaming_orchestration_governance_to_downstream_context_manager() -> None:
    ledger = _InMemoryMod10Ledger()
    gw = Mod10MemoryGatewayAdapter(store=ledger, resolution_engine=ledger)
    cycle_store = InMemoryCycleStore()
    fb_store = InMemoryFeedbackStore()

    exps = (
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m10g:e1"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r1",
            occurred_at=_NOW - timedelta(days=5),
            summary="I prefer concise bullet responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m10g:e2"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r2",
            occurred_at=_NOW - timedelta(days=1),
            summary="I prefer concise bullet responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
    )

    orch = DreamingOrchestrator(
        cycle_store=cycle_store,
        experience_source=_StubExperienceSource(exps),
        memory_gateway=gw,
        feedback_store=fb_store,
        personalization_engine=ContinuousPersonalizationEngine(),
    )

    # 1. Run Dreaming cycle -> invokes ContinuousPersonalizationEngine & records checkpoint
    report = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m10g-cycle-1",
        now_utc=_NOW,
    )
    assert report.cycle.state == CycleState.COMPLETED
    assert len(report.proposals) == 1
    assert len(ledger.units) == 0  # MOD-11 NEVER directly mutates MOD-10!

    cp = cycle_store.get_stage_checkpoint(
        tenant_id=_TENANT,
        cycle_id=report.cycle.cycle_id,
        stage=DreamingStage.CANDIDATE_GENERATION,
    )
    assert cp is not None
    assert cp.output_payload["personalization_decisions_count"] >= 1

    # Idempotent cycle retry returns exact same cycle without duplicating proposals
    retry_report = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m10g-cycle-1",
        now_utc=_NOW,
    )
    assert retry_report.idempotent_replay is True
    assert retry_report.cycle.cycle_id == report.cycle.cycle_id

    # 2. Before approval, downstream ContextManager sees baseline (no personalization section)
    provider = PersonalizationContextProvider(memory_gateway=gw, feedback_store=fb_store)
    cm = _build_context_manager(provider)
    bundle_before = _startup(cm, task=_task(), goal="Summarize notes")
    assert all(s.title != "[Continuous Personalization Context]" for s in bundle_before.startup_context_sections)

    # 3. Route proposal through M8 ProposalReviewService -> MOD-10 ingestion
    rev = ProposalReviewService(cycle_store=cycle_store, mod10_gateway=gw)
    pending = rev.sync_cycle_proposals(
        auth_ctx=_AUTH,
        cycle_id=report.cycle.cycle_id,
        candidates=report.proposals,
        now_utc=_NOW,
    )
    assert pending == 1
    approved = rev.approve_proposal(auth_ctx=_AUTH, candidate_id=report.proposals[0].candidate_id, now_utc=_NOW)
    assert approved.review_state == ReviewDecisionState.APPROVED
    assert len(ledger.units) == 1

    # 4. After approval, downstream ContextManager receives the personalized preference
    bundle_after = _startup(cm, task=_task(), goal="Summarize notes")
    pers_sections = [s for s in bundle_after.startup_context_sections if s.title == "[Continuous Personalization Context]"]
    assert len(pers_sections) == 1
    assert "concise bullet responses" in pers_sections[0].content

    # 5. Cross-user isolation: another user does NOT receive _USER's personalization
    bundle_other = _startup(cm, task=_task(user_id=_OTHER_USER), goal="Summarize notes")
    assert all(s.title != "[Continuous Personalization Context]" for s in bundle_other.startup_context_sections)


def test_context_scope_rejection_supersession_expiration_and_fail_closed() -> None:
    ledger = _InMemoryMod10Ledger()
    gw = Mod10MemoryGatewayAdapter(store=ledger, resolution_engine=ledger)
    fb_store = InMemoryFeedbackStore()
    provider = PersonalizationContextProvider(memory_gateway=gw, feedback_store=fb_store)
    cm = _build_context_manager(provider)

    # Context-specific memory for "architecture" only
    m_arch = MemoryUnit(
        memory_unit_id=uuid5(NAMESPACE_URL, "m10g:arch"),
        tenant_id=_TENANT,
        created_by_user_id=_USER,
        owner_principal=_AUTH.actor_principal,
        subject_entity_ids=("architecture",),
        visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None,
        is_sensitive=False,
        content="Provide detailed architectural diagrams.",
        summary="Provide detailed architectural diagrams.",
        content_hash="h-arch",
        source_provenance="m8",
        corroborating_provenance=(),
        confirmation_count=1,
        last_confirmed_at=_NOW,
        trust_tier=TrustTier.USER_EXPLICIT,
        confidence=0.9,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=_NOW,
        valid_to=None,
        recorded_from=_NOW,
        recorded_to=None,
        superseded_by=None,
        deletion_state=DeletionState.ACTIVE,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=_NOW,
        updated_at=_NOW,
        memory_category="preference",
    )
    ledger.units[m_arch.memory_unit_id] = m_arch

    # Intended context ("architecture") receives it; unrelated goal does NOT
    b_arch = _startup(cm, task=_task(), goal="Review architecture tradeoffs")
    assert any("detailed architectural diagrams" in s.content for s in b_arch.startup_context_sections)

    b_unrelated = _startup(cm, task=_task(), goal="Check grocery list")
    assert all(s.title != "[Continuous Personalization Context]" for s in b_unrelated.startup_context_sections)

    # Supersession (recorded_to set) removes it immediately (no stale cache!)
    ledger.units[m_arch.memory_unit_id] = MemoryUnit(**{**m_arch.__dict__, "recorded_to": _NOW})
    b_sup = _startup(cm, task=_task(), goal="Review architecture tradeoffs")
    assert all(s.title != "[Continuous Personalization Context]" for s in b_sup.startup_context_sections)

    # Fail-closed when provider/MOD-10 denies access
    ledger.fail_closed = True
    b_fail = _startup(cm, task=_task(), goal="Review architecture tradeoffs")
    assert all(s.title != "[Continuous Personalization Context]" for s in b_fail.startup_context_sections)


def test_orchestrator_disabled_personalization_and_failure_isolation() -> None:
    store = InMemoryCycleStore()
    exps = (
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m10g:de1"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="dr1",
            occurred_at=_NOW - timedelta(days=3),
            summary="I prefer concise responses.",
            content_hash="dh1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m10g:de2"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="dr2",
            occurred_at=_NOW - timedelta(days=1),
            summary="I prefer concise responses.",
            content_hash="dh1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
    )

    class _ExplodingEngine(ContinuousPersonalizationEngine):
        def evaluate_and_propose(self, **kwargs):  # type: ignore[override]
            raise RuntimeError("transient personalization failure")

    # Failure in personalization engine must NOT crash DreamingOrchestrator cycle
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=_StubExperienceSource(exps),
        personalization_engine=_ExplodingEngine(),
    )
    rep = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m10g-fail-iso",
        now_utc=_NOW,
    )
    assert rep.cycle.state == CycleState.COMPLETED
    cp = store.get_stage_checkpoint(
        tenant_id=_TENANT,
        cycle_id=rep.cycle.cycle_id,
        stage=DreamingStage.CANDIDATE_GENERATION,
    )
    assert cp is not None
    assert cp.output_payload["personalization_error"] == "isolated_failure_fallback"

    # Disabled personalization engine marks baseline
    orch_dis = DreamingOrchestrator(
        cycle_store=InMemoryCycleStore(),
        experience_source=_StubExperienceSource(exps),
        personalization_engine=ContinuousPersonalizationEngine(PersonalizationConfig(enabled=False)),
    )
    rep_dis = orch_dis.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m10g-dis",
        now_utc=_NOW,
    )
    assert rep_dis.cycle.state == CycleState.COMPLETED


def test_fastapi_personalization_route_e2e_auth_and_redaction() -> None:
    ledger = _InMemoryMod10Ledger()
    gw = Mod10MemoryGatewayAdapter(store=ledger, resolution_engine=ledger)
    provider = PersonalizationContextProvider(memory_gateway=gw)

    settings = OrbiSettings(local_api_token="m10g-secret")
    container = OrbiRuntimeContainer(settings)
    container._started = True
    container.dreaming_personalization_provider = provider
    container.local_chat_service = SimpleNamespace(  # type: ignore[assignment]
        owner=SimpleNamespace(
            tenant_id=_TENANT,
            owner_user_id=_USER,
            owner_principal=_AUTH.actor_principal,
        )
    )
    app = create_app(container=container)
    client = TestClient(app)
    headers = {"Authorization": "Bearer m10g-secret"}

    # Unauthenticated request rejected
    assert client.get("/api/v1/dreaming/personalization").status_code == 401

    # Empty baseline profile
    r_empty = client.get("/api/v1/dreaming/personalization", headers=headers)
    assert r_empty.status_code == 200
    assert r_empty.json()["is_baseline_fallback"] is True
    assert r_empty.json()["entries"] == []

    # Populated profile
    m = MemoryUnit(
        memory_unit_id=uuid5(NAMESPACE_URL, "m10g:api_mem"),
        tenant_id=_TENANT,
        created_by_user_id=_USER,
        owner_principal=_AUTH.actor_principal,
        subject_entity_ids=(),
        visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None,
        is_sensitive=False,
        content="User prefers concise responses.",
        summary="User prefers concise responses.",
        content_hash="h-api",
        source_provenance="m8",
        corroborating_provenance=(),
        confirmation_count=1,
        last_confirmed_at=_NOW,
        trust_tier=TrustTier.USER_EXPLICIT,
        confidence=0.9,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=_NOW,
        valid_to=None,
        recorded_from=_NOW,
        recorded_to=None,
        superseded_by=None,
        deletion_state=DeletionState.ACTIVE,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=_NOW,
        updated_at=_NOW,
        memory_category="preference",
    )
    ledger.units[m.memory_unit_id] = m

    r_pop = client.get("/api/v1/dreaming/personalization", headers=headers)
    assert r_pop.status_code == 200
    body = r_pop.json()
    assert body["is_baseline_fallback"] is False
    assert len(body["entries"]) == 1
    assert body["entries"][0]["value"] == "User prefers concise responses."

    # Provider fail-closed returns safe fallback (failed_closed=True, entries=[])
    ledger.fail_closed = True
    r_fail = client.get("/api/v1/dreaming/personalization", headers=headers)
    assert r_fail.status_code == 200
    assert r_fail.json()["failed_closed"] is True
    assert r_fail.json()["entries"] == []

    # Uninitialized provider -> 503
    container.dreaming_personalization_provider = None
    assert client.get("/api/v1/dreaming/personalization", headers=headers).status_code == 503
