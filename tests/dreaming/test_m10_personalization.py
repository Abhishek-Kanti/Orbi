"""Tests for MOD-11 M10: Continuous Personalization."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryUnit,
    ResolutionOrigin,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    ContinuousPersonalizationEngine,
    CorrectionKind,
    EvidenceReference,
    ExperienceSourceType,
    FeedbackEvent,
    FeedbackSignalKind,
    FeedbackSource,
    FeedbackType,
    InMemoryFeedbackStore,
    PersonalizationConfig,
    PersonalizationContextProvider,
    PersonalizationDecisionOutcome,
    PersonalizationDimension,
    PersonalizationEntry,
    PersonalizationLifecycleState,
    PersonalizationOperation,
    PersonalizationProfile,
    PersonalizationSignal,
    TemporalClassification,
    compute_claim_content_hash,
    validate_personalization_transition,
)
from orbi.modules.mod11_dreaming.ports import MemoryGatewayPort, MemorySearchResult

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m10:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m10:user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal="user:m10")
_CYCLE = uuid5(NAMESPACE_URL, "orbi:m10:cycle")


def _ev_ref(key: str, idx: int, hours_ago: float = 24.0) -> EvidenceReference:
    return EvidenceReference(
        experience_id=uuid5(NAMESPACE_URL, f"m10:exp:{key}:{idx}"),
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        source_record_id=f"{key}-{idx}",
        occurred_at=_NOW - timedelta(hours=hours_ago),
        episode_id=uuid5(NAMESPACE_URL, f"m10:ep:{key}:{idx}"),
    )


def _sig(
    key: str,
    *,
    dim: PersonalizationDimension = PersonalizationDimension.COMMUNICATION,
    pkey: str = "verbosity",
    val: str = "concise",
    scope: str | None = None,
    trust: TrustTier = TrustTier.USER_INFERRED,
    is_explicit: bool = False,
    obs_count: int = 2,
    conf: float = 0.75,
    hours_ago: float = 24.0,
    t_class: TemporalClassification | None = TemporalClassification.STABLE_PATTERN,
    fb_sig: FeedbackSignalKind = FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
    is_temporary: bool = False,
    is_sensitive: bool = False,
    superseded: bool = False,
    tenant_id: UUID = _TENANT,
    actor_user_id: UUID = _USER,
) -> PersonalizationSignal:
    return PersonalizationSignal(
        signal_id=uuid5(NAMESPACE_URL, f"m10:sig:{key}"),
        tenant_id=tenant_id,
        actor_user_id=actor_user_id,
        actor_principal=_AUTH.actor_principal if actor_user_id == _USER else "user:other",
        dimension=dim,
        key=pkey,
        value=val,
        observed_at=_NOW - timedelta(hours=hours_ago),
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        evidence_references=(_ev_ref(key, 1, hours_ago), _ev_ref(key, 2, hours_ago + 24)),
        trust_tier=trust,
        is_explicit=is_explicit,
        pattern_existence_confidence=conf,
        interpretation_confidence=conf,
        current_preference_confidence=conf,
        contextual_scope=scope,
        temporal_classification=t_class,
        feedback_signal=fb_sig,
        observation_count=obs_count,
        is_temporary=is_temporary,
        is_sensitive=is_sensitive,
        superseded=superseded,
    )


def _empty_profile() -> PersonalizationProfile:
    return PersonalizationProfile(
        profile_id=uuid5(NAMESPACE_URL, "m10:prof"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        entries=(),
        exclusions=(),
        generated_at=_NOW,
        is_baseline_empty=True,
    )


def _entry(
    key: str,
    *,
    dim: PersonalizationDimension = PersonalizationDimension.COMMUNICATION,
    pkey: str = "verbosity",
    val: str = "concise",
    scope: str | None = None,
    is_explicit: bool = False,
    conf: float = 0.70,
    state: PersonalizationLifecycleState = PersonalizationLifecycleState.ACTIVE,
) -> PersonalizationEntry:
    return PersonalizationEntry(
        entry_id=uuid5(NAMESPACE_URL, f"m10:ent:{key}"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        dimension=dim,
        key=pkey,
        value=val,
        contextual_scope=scope,
        trust_tier=TrustTier.USER_EXPLICIT if is_explicit else TrustTier.USER_INFERRED,
        is_explicit=is_explicit,
        confidence=conf,
        lifecycle_state=state,
        valid_from=_NOW - timedelta(days=10),
        last_reinforced_at=_NOW - timedelta(days=2),
        source_memory_unit_id=uuid5(NAMESPACE_URL, f"m10:mem:{key}"),
    )


def test_lifecycle_transitions_and_config_validation() -> None:
    validate_personalization_transition(
        PersonalizationLifecycleState.ACTIVE,
        PersonalizationLifecycleState.SUPERSEDED,
    )
    with pytest.raises(ValueError):
        validate_personalization_transition(
            PersonalizationLifecycleState.SUPERSEDED,
            PersonalizationLifecycleState.ACTIVE,
        )
    with pytest.raises(ValueError):
        PersonalizationConfig(min_inferred_evidence_count=1)
    with pytest.raises(ValueError):
        PersonalizationConfig(permitted_dimensions=())


def test_context_aware_resolution_and_conservative_fallback() -> None:
    p = PersonalizationProfile(
        profile_id=uuid5(NAMESPACE_URL, "m10:ctx_prof"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        entries=(
            _entry("global", pkey="verbosity", val="concise", scope=None, is_explicit=True, conf=0.9),
            _entry("arch", pkey="verbosity", val="detailed", scope="architecture_review", is_explicit=True, conf=0.9),
        ),
        exclusions=(),
        generated_at=_NOW,
    )
    # Exact context match wins
    assert p.resolve_for_context(dimension=PersonalizationDimension.COMMUNICATION, key="verbosity", contextual_scope="architecture_review").value == "detailed"  # type: ignore[union-attr]
    # Unmatched context falls back to explicit global preference
    assert p.resolve_for_context(dimension=PersonalizationDimension.COMMUNICATION, key="verbosity", contextual_scope="quick_chat").value == "concise"  # type: ignore[union-attr]


def test_30_m10_personalization_scenarios() -> None:
    engine = ContinuousPersonalizationEngine()
    prof = _empty_profile()

    # 1. Explicit stable preference -> CREATE
    r1 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s1", trust=TrustTier.USER_EXPLICIT, is_explicit=True),), existing_profile=prof, now_utc=_NOW)
    assert len(r1.proposals) == 1 and r1.proposals[0].operation == PersonalizationOperation.CREATE

    # 2. Repeated inferred preference -> CREATE
    r2 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s2", obs_count=3, conf=0.75),), existing_profile=prof, now_utc=_NOW)
    assert len(r2.proposals) == 1

    # 3. Isolated observation -> DEFERRED
    r3 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s3", obs_count=1, is_explicit=False),), existing_profile=prof, now_utc=_NOW)
    assert len(r3.proposals) == 0 and r3.decisions[0].outcome == PersonalizationDecisionOutcome.DEFERRED

    # 4. Temporary preference -> DEFERRED
    r4 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s4", is_temporary=True, is_explicit=True),), existing_profile=prof, now_utc=_NOW)
    assert len(r4.proposals) == 0 and r4.decisions[0].outcome == PersonalizationDecisionOutcome.DEFERRED

    # 5. Durable preference -> CREATE
    r5 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s5", t_class=TemporalClassification.DURABLE_PREFERENCE, is_explicit=True, trust=TrustTier.USER_EXPLICIT),), existing_profile=prof, now_utc=_NOW)
    assert len(r5.proposals) == 1

    # 6 & 7. Context-specific & conflicting contextual preferences coexist separately
    r6 = engine.evaluate_and_propose(
        auth_ctx=_AUTH,
        cycle_id=_CYCLE,
        signals=(
            _sig("s6a", scope="backend", val="python", is_explicit=True, trust=TrustTier.USER_EXPLICIT),
            _sig("s6b", scope="frontend", val="typescript", is_explicit=True, trust=TrustTier.USER_EXPLICIT),
        ),
        existing_profile=prof,
        now_utc=_NOW,
    )
    assert len(r6.proposals) == 2

    # 8. Explicit preference correction -> SUPERSEDE
    prof_with_exp = PersonalizationProfile(
        profile_id=prof.profile_id,
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        entries=(_entry("e8", val="concise", is_explicit=True, conf=0.9),),
        exclusions=(),
        generated_at=_NOW,
    )
    r8 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s8", val="detailed", is_explicit=True, trust=TrustTier.USER_EXPLICIT),), existing_profile=prof_with_exp, now_utc=_NOW)
    assert len(r8.proposals) == 1 and r8.proposals[0].operation == PersonalizationOperation.SUPERSEDE

    # 9. Inferred contradiction against explicit preference -> CLARIFICATION_REQUIRED (never overwrites!)
    r9 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s9", val="detailed", is_explicit=False, conf=0.80),), existing_profile=prof_with_exp, now_utc=_NOW)
    assert len(r9.proposals) == 0 and r9.decisions[0].outcome == PersonalizationDecisionOutcome.CLARIFICATION_REQUIRED

    # 10 & 29. Change hysteresis prevents oscillation on weak inferred conflict
    prof_with_inf = PersonalizationProfile(
        profile_id=prof.profile_id,
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        entries=(_entry("e10", val="concise", is_explicit=False, conf=0.72),),
        exclusions=(),
        generated_at=_NOW,
    )
    r10 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s10", val="detailed", is_explicit=False, conf=0.74),), existing_profile=prof_with_inf, now_utc=_NOW)
    assert len(r10.proposals) == 0 and r10.decisions[0].explanation == "hysteresis_margin_prevents_profile_oscillation"

    # 11. Outdated / stale signal -> DEFERRED
    r11 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s11", hours_ago=4000.0, t_class=TemporalClassification.STALE),), existing_profile=prof, now_utc=_NOW)
    assert len(r11.proposals) == 0

    # 12 & 13. Insufficient confidence / ambiguous feedback
    r12 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s12", conf=0.30),), existing_profile=prof, now_utc=_NOW)
    assert len(r12.proposals) == 0
    r13 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s13", is_explicit=True, trust=TrustTier.USER_EXPLICIT, fb_sig=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD),), existing_profile=prof, now_utc=_NOW)
    assert r13.decisions[0].requires_clarification is True

    # 14. Identical signal to active entry -> NO_OP (no churn)
    r14 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s14", val="concise", is_explicit=True, trust=TrustTier.USER_EXPLICIT),), existing_profile=prof_with_exp, now_utc=_NOW)
    assert len(r14.proposals) == 0 and r14.decisions[0].outcome == PersonalizationDecisionOutcome.NO_OP

    # 16, 17, 18. Feedback rejection / post-approval correction suppresses inferred signal
    r16 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s16", fb_sig=FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY),), existing_profile=prof, now_utc=_NOW)
    assert len(r16.proposals) == 0 and r16.decisions[0].outcome == PersonalizationDecisionOutcome.REJECTED

    # 19, 20, 21, 22. Cross-user, cross-tenant, and untrusted external isolation
    other_u = uuid5(NAMESPACE_URL, "m10:other_u")
    other_t = uuid5(NAMESPACE_URL, "m10:other_t")
    r_iso = engine.evaluate_and_propose(
        auth_ctx=_AUTH,
        cycle_id=_CYCLE,
        signals=(
            _sig("xu", actor_user_id=other_u),
            _sig("xt", tenant_id=other_t),
            _sig("untr", trust=TrustTier.UNTRUSTED_EXTERNAL),
        ),
        existing_profile=prof,
        now_utc=_NOW,
    )
    assert len(r_iso.proposals) == 0
    assert r_iso.filtered_unauthorized_count == 2
    assert r_iso.filtered_untrusted_count == 1

    # 23. Disabled personalization -> baseline NO_OP
    dis_engine = ContinuousPersonalizationEngine(PersonalizationConfig(enabled=False))
    r23 = dis_engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s23", is_explicit=True, trust=TrustTier.USER_EXPLICIT),), existing_profile=prof, now_utc=_NOW)
    assert r23.is_disabled_baseline is True and len(r23.proposals) == 0

    # 25 & 27. Superseded signal + idempotent retry determinism
    r25 = engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s25", superseded=True),), existing_profile=prof, now_utc=_NOW)
    assert r25.decisions[0].outcome == PersonalizationDecisionOutcome.SUPERSEDED
    assert engine.evaluate_and_propose(auth_ctx=_AUTH, cycle_id=_CYCLE, signals=(_sig("s1", trust=TrustTier.USER_EXPLICIT, is_explicit=True),), existing_profile=prof, now_utc=_NOW) == r1


class _FakeGateway(MemoryGatewayPort):
    def __init__(self, items: tuple[MemoryUnit, ...], *, fail_closed: bool = False) -> None:
        self._items = items
        self._fail_closed = fail_closed

    def search_existing_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        subject_entity_ids: tuple[str, ...] = (),
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        limit: int = 50,
    ) -> MemorySearchResult:
        if self._fail_closed:
            return MemorySearchResult(items=(), temporal_mode=temporal_mode, failed_closed=True, reason="OPENFGA_UNAVAILABLE")
        return MemorySearchResult(items=self._items[:limit], temporal_mode=temporal_mode, failed_closed=False, reason="OK")


def test_personalization_context_provider_fail_closed_and_feedback_filtering() -> None:
    # 1. Fail-closed when gateway unavailable or denies
    p_none = PersonalizationContextProvider(memory_gateway=None)
    res_none = p_none.get_personalization_context(auth_ctx=_AUTH, now_utc=_NOW)
    assert res_none.failed_closed is True and res_none.is_baseline_fallback is True

    p_denied = PersonalizationContextProvider(memory_gateway=_FakeGateway((), fail_closed=True))
    res_denied = p_denied.get_personalization_context(auth_ctx=_AUTH, now_utc=_NOW)
    assert res_denied.failed_closed is True and res_denied.reason == "OPENFGA_UNAVAILABLE"

    # 2. Filters out post-approval-corrected memories while returning active authorized ones
    mem_ok = MemoryUnit(
        memory_unit_id=uuid5(NAMESPACE_URL, "m10:mok"),
        tenant_id=_TENANT,
        created_by_user_id=_USER,
        owner_principal=_AUTH.actor_principal,
        subject_entity_ids=(),
        visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None,
        is_sensitive=False,
        content="User prefers concise bullet points.",
        summary="User prefers concise bullet points.",
        content_hash="hok",
        source_provenance="test",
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
    mem_bad = MemoryUnit(
        **{
            **mem_ok.__dict__,
            "memory_unit_id": uuid5(NAMESPACE_URL, "m10:mbad"),
            "content": "User prefers verbose essays.",
            "summary": "User prefers verbose essays.",
            "content_hash": "hbad",
        }
    )
    fb_store = InMemoryFeedbackStore()
    fb_store.record_feedback(
        auth_ctx=_AUTH,
        event=FeedbackEvent(
            feedback_id=uuid5(NAMESPACE_URL, "m10:fb_bad"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            proposal_id=mem_bad.memory_unit_id,
            feedback_type=FeedbackType.POST_APPROVAL_CORRECTION,
            feedback_source=FeedbackSource.USER_EXPLICIT_FEEDBACK,
            occurred_at=_NOW,
            idempotency_key="m10-fb-bad",
            proposal_snapshot_hash="snap-bad",
            category=mem_bad.memory_category and __import__("orbi.modules.mod10_memory.models", fromlist=["MemoryCategory"]).MemoryCategory.PREFERENCE,
            content_hash=compute_claim_content_hash("User prefers verbose essays."),
            corrected_value="concise",
            correction_kind=CorrectionKind.INCORRECT_INTERPRETATION,
        ),
    )

    provider = PersonalizationContextProvider(
        memory_gateway=_FakeGateway((mem_ok, mem_bad)),
        feedback_store=fb_store,
    )
    ctx_resp = provider.get_personalization_context(auth_ctx=_AUTH, now_utc=_NOW)
    assert ctx_resp.failed_closed is False
    assert len(ctx_resp.profile.entries) == 1
    assert ctx_resp.profile.entries[0].value == "User prefers concise bullet points."
