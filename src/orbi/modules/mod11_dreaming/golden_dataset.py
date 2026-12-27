"""MOD-11 M9.1: Deterministic Golden Dataset for Learning Quality Benchmarking.

Provides 12 hand-authored, deterministic scenarios with explicit expected outcomes and
documented rationales. Ground truth is derived from explicit specifications — never
from an LLM — and measures deterministic pipeline behaviour rather than real-world
user-learning accuracy.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryCategory,
    MemoryUnit,
    ResolutionOrigin,
    SyncState,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming.adaptive_strategy import (
    AdaptiveStrategyConfig,
    AdaptiveStrategyKind,
    StrategySelectionContext,
)
from orbi.modules.mod11_dreaming.calibration import (
    CalibrationSample,
    ConfidenceDimension,
    LabelProvenance,
)
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    ContradictionType,
    Experience,
    ExperienceSourceType,
    InterpretationStatus,
)
from orbi.modules.mod11_dreaming.feedback import (
    CorrectionKind,
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackSignalKind,
    FeedbackSource,
    FeedbackType,
    compute_claim_content_hash,
)
from orbi.modules.mod11_dreaming.learning_quality import (
    ExpectedCandidateSpec,
    ExpectedContradictionSpec,
    GoldenScenario,
)
from orbi.modules.mod11_dreaming.temporal import TemporalClassification

_EVAL_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT_ID = uuid5(NAMESPACE_URL, "orbi:m9:golden:tenant")
_USER_ID = uuid5(NAMESPACE_URL, "orbi:m9:golden:user")
_AUTH_CTX = MemoryAuthContext(
    tenant_id=_TENANT_ID,
    actor_user_id=_USER_ID,
    actor_principal="user:golden_eval",
)


def _exp(
    scenario_key: str,
    idx: int,
    *,
    hours_ago: float,
    summary: str,
    trust_tier: TrustTier = TrustTier.USER_INFERRED,
    source_type: ExperienceSourceType = ExperienceSourceType.CONVERSATION_TURN,
    subject_entity_ids: tuple[str, ...] = (),
    outcome_status: str | None = None,
    duplicate_of_summary: str | None = None,
) -> Experience:
    occurred_at = _EVAL_NOW - timedelta(hours=hours_ago)
    hash_input = duplicate_of_summary if duplicate_of_summary is not None else summary
    content_hash = hashlib.sha256(hash_input.encode("utf-8")).hexdigest()[:16]
    return Experience(
        experience_id=uuid5(NAMESPACE_URL, f"orbi:m9:golden:{scenario_key}:exp:{idx}"),
        tenant_id=_TENANT_ID,
        actor_user_id=_USER_ID,
        actor_principal=_AUTH_CTX.actor_principal,
        source_type=source_type,
        source_record_id=f"{scenario_key}-rec-{idx}",
        occurred_at=occurred_at,
        summary=summary,
        content_hash=content_hash,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        trust_tier=trust_tier,
        subject_entity_ids=subject_entity_ids,
        outcome_status=outcome_status,
    )


def _mem(
    scenario_key: str,
    idx: int,
    *,
    content: str,
    hours_ago: float = 240.0,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    subject_entity_ids: tuple[str, ...] = (),
) -> MemoryUnit:
    ts = _EVAL_NOW - timedelta(hours=hours_ago)
    return MemoryUnit(
        memory_unit_id=uuid5(NAMESPACE_URL, f"orbi:m9:golden:{scenario_key}:mem:{idx}"),
        tenant_id=_TENANT_ID,
        created_by_user_id=_USER_ID,
        owner_principal=_AUTH_CTX.actor_principal,
        subject_entity_ids=subject_entity_ids,
        visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None,
        is_sensitive=False,
        content=content,
        summary=content,
        content_hash=hashlib.sha256(content.encode("utf-8")).hexdigest()[:16],
        source_provenance="golden_fixture",
        corroborating_provenance=(),
        confirmation_count=1,
        last_confirmed_at=ts,
        trust_tier=trust_tier,
        confidence=0.9,
        source_task_id=None,
        resolution_origin=ResolutionOrigin.CREATE,
        valid_from=ts,
        valid_to=None,
        recorded_from=ts,
        recorded_to=None,
        superseded_by=None,
        deletion_state=DeletionState.ACTIVE,
        deleted_at=None,
        deletion_request_id=None,
        sync_state=SyncState.SYNCED,
        created_at=ts,
        updated_at=ts,
    )


def build_golden_dataset() -> tuple[GoldenScenario, ...]:
    """Return the 12 deterministic M9.1 golden scenarios."""
    return (
        # 1. Repeated stable preferences
        GoldenScenario(
            scenario_id="gs_01_repeated_stable_preference",
            title="Repeated stable preference across multiple episodes",
            category="repeated_stable_preference",
            rationale="Three separate episodes expressing concise output preference should yield one CREATE proposal.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs01", 1, hours_ago=120, summary="I prefer concise responses with bullet points.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs01", 2, hours_ago=72, summary="I prefer concise responses with bullet points.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs01", 3, hours_ago=24, summary="I prefer concise responses with bullet points.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("concise",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_pattern_exists=True,
            expected_interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
            expected_is_current=True,
        ),
        # 2. One-off observation
        GoldenScenario(
            scenario_id="gs_02_one_off_observation",
            title="Single isolated inferred observation must not become a preference",
            category="one_off_observation",
            rationale="A single unconfirmed observation lacks recurrence and must produce zero actionable proposals.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs02", 1, hours_ago=12, summary="User prefers dark mode in the editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
        ),
        # 3. Duplicate experiences
        GoldenScenario(
            scenario_id="gs_03_duplicate_experiences",
            title="Duplicate experiences within one window must not inflate recurrence",
            category="duplicate_experiences",
            rationale="Three identical experiences within 5 minutes collapse into 1 episode with 2 duplicates detected and 0 promotions.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs03", 1, hours_ago=10.0, summary="User prefers dark mode in the editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs03", 2, hours_ago=9.98, summary="User prefers dark mode in the editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs03", 3, hours_ago=9.95, summary="User prefers dark mode in the editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
            expected_duplicate_count=2,
        ),
        # 4. Temporary behavioural pattern
        GoldenScenario(
            scenario_id="gs_04_temporary_behavioral_pattern",
            title="Temporary exception alongside established preference",
            category="temporary_behavioral_pattern",
            rationale="An established concise preference should be proposed while a single temporary verbose request is rejected as TEMPORARY_EXCEPTION.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs04", 1, hours_ago=168, summary="I prefer concise responses for summaries.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs04", 2, hours_ago=96, summary="I prefer concise responses for summaries.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs04", 3, hours_ago=2, summary="Just today please give verbose responses for this audit.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("concise",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_pattern_exists=True,
        ),
        # 5. Durable behavioural pattern
        GoldenScenario(
            scenario_id="gs_05_durable_behavioral_pattern",
            title="Durable successful workflow habit across multiple weeks",
            category="durable_behavioral_pattern",
            rationale="Repeated successful pytest runs across 3 episodes over 2 weeks form a durable workflow pattern.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs05", 1, hours_ago=336, summary="Workflow run pytest validation before commit succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gs05", 2, hours_ago=168, summary="Workflow run pytest validation before commit succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gs05", 3, hours_ago=24, summary="Workflow run pytest validation before commit succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("pytest",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_pattern_exists=True,
            expected_interpretation_status=InterpretationStatus.CONFIRMED_CURRENT,
            expected_is_current=True,
        ),
        # 6. Factual correction
        GoldenScenario(
            scenario_id="gs_06_factual_correction",
            title="Explicit factual correction against existing MOD-10 memory",
            category="factual_correction",
            rationale="Explicit correction 'I never preferred Python, I actually prefer TypeScript' should propose UPDATE with FACTUAL_CORRECTION.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            existing_memories=(
                _mem("gs06", 1, content="User prefers Python for backend services.", hours_ago=480),
            ),
            experiences=(
                _exp("gs06", 1, hours_ago=24, summary="I never preferred Python, I actually prefer TypeScript for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs06", 2, hours_ago=12, summary="I never preferred Python, I actually prefer TypeScript for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.UPDATE,
                    content_keywords=("typescript",),
                ),
            ),
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.FACTUAL_CORRECTION),
            ),
            expected_pattern_exists=True,
        ),
        # 7. Preference shift
        GoldenScenario(
            scenario_id="gs_07_preference_shift",
            title="Explicit preference shift over time against existing MOD-10 memory",
            category="preference_shift",
            rationale="Explicit 'now prefer TypeScript' in matched context should propose UPDATE with PREFERENCE_SHIFT.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            existing_memories=(
                _mem("gs07", 1, content="User prefers Python for scripting.", hours_ago=720),
            ),
            experiences=(
                _exp("gs07", 1, hours_ago=36, summary="I now prefer TypeScript for scripting.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs07", 2, hours_ago=12, summary="I now prefer TypeScript for scripting.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.UPDATE,
                    content_keywords=("typescript",),
                ),
            ),
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.PREFERENCE_SHIFT),
            ),
            expected_pattern_exists=True,
        ),
        # 8. Direct contradiction
        GoldenScenario(
            scenario_id="gs_08_direct_contradiction",
            title="Direct conflict between two inferred patterns with unknown context",
            category="direct_contradiction",
            rationale="Two inferred patterns advocating opposing verbosity with unknown context should be flagged DIRECT_CONFLICT requiring clarification.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs08", 1, hours_ago=96, summary="User prefers concise responses.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs08", 2, hours_ago=72, summary="User prefers concise responses.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs08", 3, hours_ago=48, summary="User prefers verbose responses.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs08", 4, hours_ago=24, summary="User prefers verbose responses.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.DIRECT_CONFLICT),
            ),
            expected_interpretation_status=InterpretationStatus.AMBIGUOUS_CONFLICT,
            expected_is_current=False,
        ),
        # 9. Context-dependent preferences
        GoldenScenario(
            scenario_id="gs_09_context_dependent_preferences",
            title="Disjoint contexts allow distinct preferences to coexist",
            category="context_dependent_preferences",
            rationale="Python for backend and TypeScript for frontend have disjoint contexts and must coexist without conflict.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs09", 1, hours_ago=120, summary="I prefer Python for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs09", 2, hours_ago=96, summary="I prefer Python for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs09", 3, hours_ago=72, summary="I prefer TypeScript for frontend apps.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs09", 4, hours_ago=48, summary="I prefer TypeScript for frontend apps.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("python", "backend"),
                    expected_status=InterpretationStatus.CONTEXT_DEPENDENT,
                ),
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("typescript", "frontend"),
                    expected_status=InterpretationStatus.CONTEXT_DEPENDENT,
                ),
            ),
            expected_pattern_exists=True,
            expected_interpretation_status=InterpretationStatus.CONTEXT_DEPENDENT,
            expected_is_current=True,
        ),
        # 10. Insufficient evidence
        GoldenScenario(
            scenario_id="gs_10_insufficient_evidence",
            title="Untrusted low-reliability observations stay below promotion threshold",
            category="insufficient_evidence",
            rationale="Two UNTRUSTED_EXTERNAL observations have low confidence and must be rejected as insufficient evidence.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs10", 1, hours_ago=48, summary="External note suggests user prefers yaml formatting.", trust_tier=TrustTier.UNTRUSTED_EXTERNAL),
                _exp("gs10", 2, hours_ago=24, summary="External note suggests user prefers yaml formatting.", trust_tier=TrustTier.UNTRUSTED_EXTERNAL),
            ),
            expected_no_promotion=True,
            expected_interpretation_status=InterpretationStatus.INSUFFICIENT_EVIDENCE,
            expected_is_current=False,
        ),
        # 11. Ambiguous evidence
        GoldenScenario(
            scenario_id="gs_11_ambiguous_evidence",
            title="Ambiguous conflicting evidence against MOD-10 memory is not promoted",
            category="ambiguous_evidence",
            rationale="Inferred observations contradicting an existing explicit MOD-10 memory without clear context incur a contradiction penalty and must not be promoted.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            existing_memories=(
                _mem("gs11", 1, content="User prefers spaces for indentation.", hours_ago=300, trust_tier=TrustTier.USER_EXPLICIT),
            ),
            experiences=(
                _exp("gs11", 1, hours_ago=72, summary="User prefers tabs for indentation.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs11", 2, hours_ago=48, summary="User prefers tabs for indentation.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs11", 3, hours_ago=24, summary="User prefers tabs for indentation.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.DIRECT_CONFLICT),
            ),
        ),
        # 12. Outdated observations
        GoldenScenario(
            scenario_id="gs_12_outdated_observations",
            title="Outdated observations superseded by newer explicit preference",
            category="outdated_observations",
            rationale="Old inferred prose observations (> 70 days ago) are marked HISTORICAL_SUPERSEDED and not promoted when newer explicit bullet preference exists.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gs12", 1, hours_ago=1800, summary="User prefers prose formatting in notes.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs12", 2, hours_ago=1750, summary="User prefers prose formatting in notes.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gs12", 3, hours_ago=48, summary="I now prefer bullet formatting in notes.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gs12", 4, hours_ago=24, summary="I now prefer bullet formatting in notes.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("bullet",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.PREFERENCE_SHIFT),
            ),
        ),
    )


def build_temporal_golden_dataset() -> tuple[GoldenScenario, ...]:
    """Return 10 deterministic M9.3 temporal intelligence scenarios."""
    return (
        # 1. Repeated observations concentrated in one day
        GoldenScenario(
            scenario_id="gt_01_single_day_burst",
            title="Repeated inferred observations concentrated in one day are rejected as burst",
            category="temporal_single_day_burst",
            rationale="Three separate episodes within 6 hours on one day form a SHORT_LIVED_BURST and must not be promoted.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt01", 1, hours_ago=8, summary="User prefers dark theme in logs.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gt01", 2, hours_ago=5, summary="User prefers dark theme in logs.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gt01", 3, hours_ago=2, summary="User prefers dark theme in logs.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
            expected_temporal_classification=TemporalClassification.SHORT_LIVED_BURST,
        ),
        # 2. Recurring observations distributed over several weeks
        GoldenScenario(
            scenario_id="gt_02_multi_week_recurring",
            title="Recurring observations distributed weekly over several weeks",
            category="temporal_multi_week_recurring",
            rationale="Weekly observations across 21 days form a regular recurring routine and promote CREATE.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt02", 1, hours_ago=528, summary="Workflow run pytest validation before release succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gt02", 2, hours_ago=360, summary="Workflow run pytest validation before release succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gt02", 3, hours_ago=192, summary="Workflow run pytest validation before release succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gt02", 4, hours_ago=24, summary="Workflow run pytest validation before release succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("pytest",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_temporal_classification=TemporalClassification.RECURRING_ROUTINE,
        ),
        # 3. Old observations without reinforcement
        GoldenScenario(
            scenario_id="gt_03_old_unreinforced",
            title="Old unreinforced inferred observations are gated by temporal recency",
            category="temporal_old_unreinforced",
            rationale="Two inferred observations from 75 days ago without reinforcement fall below min_inferred_category_recency and must not be promoted.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt03", 1, hours_ago=2450, summary="User prefers prose formatting in reports.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gt03", 2, hours_ago=2400, summary="User prefers prose formatting in reports.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_no_promotion=True,
            expected_temporal_classification=TemporalClassification.DECLINING,
        ),
        # 4. Recent evidence supporting an established pattern
        GoldenScenario(
            scenario_id="gt_04_recent_reinforcing_established",
            title="Recent evidence reinforces an established MOD-10 memory",
            category="temporal_recent_reinforcement",
            rationale="Three recent episodes supporting an existing MOD-10 memory propose UPDATE reinforcement.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            existing_memories=(
                _mem("gt04", 1, content="User prefers concise bullet summaries.", hours_ago=600),
            ),
            experiences=(
                _exp("gt04", 1, hours_ago=336, summary="I prefer concise bullet summaries.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt04", 2, hours_ago=168, summary="I prefer concise bullet summaries.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt04", 3, hours_ago=12, summary="I prefer concise bullet summaries.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.UPDATE,
                    content_keywords=("concise",),
                ),
            ),
            expected_temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
        ),
        # 5. Temporary preferences
        GoldenScenario(
            scenario_id="gt_05_temporary_preference",
            title="Temporary preference exception does not erase durable preference",
            category="temporal_temporary_preference",
            rationale="A single temporary verbose request leaves the durable concise preference intact.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt05", 1, hours_ago=240, summary="I prefer concise responses in reviews.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt05", 2, hours_ago=120, summary="I prefer concise responses in reviews.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt05", 3, hours_ago=24, summary="I prefer concise responses in reviews.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt05", 4, hours_ago=2, summary="Just today give verbose responses for debugging.", trust_tier=TrustTier.USER_INFERRED),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("concise",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
        ),
        # 6. Durable preferences
        GoldenScenario(
            scenario_id="gt_06_durable_preference",
            title="Durable preference distributed over three weeks",
            category="temporal_durable_preference",
            rationale="Explicit preference observed across 3+ episodes over 21 days classifies as DURABLE_PREFERENCE.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt06", 1, hours_ago=504, summary="I prefer uv for Python package management.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt06", 2, hours_ago=240, summary="I prefer uv for Python package management.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt06", 3, hours_ago=24, summary="I prefer uv for Python package management.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("uv",),
                    expected_status=InterpretationStatus.CONFIRMED_CURRENT,
                ),
            ),
            expected_temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
        ),
        # 7. Declining patterns
        GoldenScenario(
            scenario_id="gt_07_declining_pattern",
            title="Work workflow pattern past 30-day half-life classifies as declining",
            category="temporal_declining_pattern",
            rationale="A WORK workflow last observed 40 days ago (half-life 30d, recency ~0.397) classifies as DECLINING.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt07", 1, hours_ago=1100, summary="Workflow run mypy typecheck succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gt07", 2, hours_ago=960, summary="Workflow run mypy typecheck succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
            ),
            expected_no_promotion=True,
            expected_temporal_classification=TemporalClassification.DECLINING,
        ),
        # 8. Stale event-related information
        GoldenScenario(
            scenario_id="gt_08_stale_event_info",
            title="Old unreinforced inferred observation past 2 half-lives is stale",
            category="temporal_stale_pattern",
            rationale="Inferred WORK pattern from 70 days ago (half-life 30d, recency < 0.25) classifies as STALE and is rejected.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt08", 1, hours_ago=1800, summary="Workflow run legacy deploy script succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
                _exp("gt08", 2, hours_ago=1680, summary="Workflow run legacy deploy script succeeded.", source_type=ExperienceSourceType.TASK_EXECUTION, outcome_status="success"),
            ),
            expected_no_promotion=True,
            expected_temporal_classification=TemporalClassification.STALE,
        ),
        # 9. Context-dependent recurring patterns
        GoldenScenario(
            scenario_id="gt_09_context_dependent_recurring",
            title="Context-dependent recurring preferences over multiple weeks coexist",
            category="temporal_context_dependent_recurring",
            rationale="Disjoint backend (Python) and frontend (TypeScript) preferences over 2 weeks both classify as DURABLE_PREFERENCE and coexist.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gt09", 1, hours_ago=360, summary="I prefer Python for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt09", 2, hours_ago=180, summary="I prefer Python for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt09", 3, hours_ago=24, summary="I prefer Python for backend services.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt09", 4, hours_ago=336, summary="I prefer TypeScript for frontend apps.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt09", 5, hours_ago=168, summary="I prefer TypeScript for frontend apps.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt09", 6, hours_ago=12, summary="I prefer TypeScript for frontend apps.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("python", "backend"),
                    expected_status=InterpretationStatus.CONTEXT_DEPENDENT,
                ),
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("typescript", "frontend"),
                    expected_status=InterpretationStatus.CONTEXT_DEPENDENT,
                ),
            ),
            expected_temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
        ),
        # 10. Preference shifts over time
        GoldenScenario(
            scenario_id="gt_10_preference_shift_over_time",
            title="Preference shift over time against older MOD-10 memory",
            category="temporal_preference_shift",
            rationale="Explicit shift to TypeScript over 2 weeks against 60-day-old Python memory proposes UPDATE with PREFERENCE_SHIFT.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            existing_memories=(
                _mem("gt10", 1, content="User prefers Python for scripting.", hours_ago=1440),
            ),
            experiences=(
                _exp("gt10", 1, hours_ago=240, summary="I now prefer TypeScript for scripting.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gt10", 2, hours_ago=24, summary="I now prefer TypeScript for scripting.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.UPDATE,
                    content_keywords=("typescript",),
                ),
            ),
            expected_contradictions=(
                ExpectedContradictionSpec(contradiction_type=ContradictionType.PREFERENCE_SHIFT),
            ),
            expected_temporal_classification=TemporalClassification.STABLE_PATTERN,
        ),
    )


def build_full_golden_dataset() -> tuple[GoldenScenario, ...]:
    """Return the combined 22-scenario M9-A + M9-B deterministic golden dataset."""
    return build_golden_dataset() + build_temporal_golden_dataset()


def _fb(
    key: str,
    idx: int,
    *,
    ftype: FeedbackType,
    hours_ago: float,
    claim_text: str,
    category: MemoryCategory = MemoryCategory.PREFERENCE,
    contextual_scope: str | None = None,
    proposal_idx: int | None = None,
    tenant_id: UUID = _TENANT_ID,
    actor_user_id: UUID = _USER_ID,
    actor_principal: str = _AUTH_CTX.actor_principal,
    correction_kind: CorrectionKind | None = None,
    original_value: str | None = None,
    corrected_value: str | None = None,
    lifecycle_status: FeedbackLifecycleStatus = FeedbackLifecycleStatus.ACTIVE,
    session_id: str | None = None,
) -> FeedbackEvent:
    p_idx = idx if proposal_idx is None else proposal_idx
    return FeedbackEvent(
        feedback_id=uuid5(NAMESPACE_URL, f"orbi:m9c:fb:{key}:{idx}"),
        tenant_id=tenant_id,
        actor_user_id=actor_user_id,
        actor_principal=actor_principal,
        proposal_id=uuid5(NAMESPACE_URL, f"orbi:m9c:prop:{key}:{p_idx}"),
        feedback_type=ftype,
        feedback_source=FeedbackSource.SYNTHETIC_BENCHMARK,
        occurred_at=_EVAL_NOW - timedelta(hours=hours_ago),
        idempotency_key=f"m9c:{key}:{idx}",
        proposal_snapshot_hash=f"snap-{key}-{p_idx}",
        category=category,
        content_hash=compute_claim_content_hash(claim_text),
        contextual_scope=contextual_scope,
        original_value=original_value,
        corrected_value=corrected_value,
        correction_kind=correction_kind,
        trust_tier=TrustTier.USER_EXPLICIT,
        lifecycle_status=lifecycle_status,
        session_id=session_id,
    )


def build_feedback_golden_dataset() -> tuple[GoldenScenario, ...]:
    """Return 18 deterministic M9.2 feedback-based learning scenarios."""
    claim_dark = "User prefers dark theme in editor."
    claim_concise = "User prefers concise responses."
    claim_bullets = "User prefers bullet points."

    return (
        # 1. Single approval
        GoldenScenario(
            scenario_id="gf_01_single_approval",
            title="Single approval does not fabricate strong corroboration",
            category="feedback_single_approval",
            rationale="One prior approval yields INSUFFICIENT_FEEDBACK while normal evidence-backed CREATE proceeds.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf01", 1, hours_ago=120, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf01", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf01", 1, ftype=FeedbackType.APPROVED, hours_ago=48, claim_text=claim_concise),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 2. Repeated approvals of independent proposals
        GoldenScenario(
            scenario_id="gf_02_repeated_independent_approvals",
            title="Repeated independent approvals across days yield corroboration",
            category="feedback_repeated_approvals",
            rationale="Two distinct approved proposals on separate days produce INDEPENDENT_APPROVAL_CORROBORATION.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf02", 1, hours_ago=120, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf02", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf02", 1, ftype=FeedbackType.APPROVED, hours_ago=96, claim_text=claim_concise, proposal_idx=1),
                _fb("gf02", 2, ftype=FeedbackType.APPROVED, hours_ago=48, claim_text=claim_bullets, proposal_idx=2),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INDEPENDENT_APPROVAL_CORROBORATION,
        ),
        # 3. Duplicate approval delivery
        GoldenScenario(
            scenario_id="gf_03_duplicate_approval_delivery",
            title="Duplicate approvals for one proposal are deduplicated",
            category="feedback_duplicate_delivery",
            rationale="Multiple APPROVED events for the same proposal_id count as 1, staying INSUFFICIENT_FEEDBACK.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf03", 1, hours_ago=120, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf03", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf03", 1, ftype=FeedbackType.APPROVED, hours_ago=96, claim_text=claim_concise, proposal_idx=1),
                _fb("gf03", 2, ftype=FeedbackType.APPROVED, hours_ago=48, claim_text=claim_concise, proposal_idx=1),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 4. Single rejection
        GoldenScenario(
            scenario_id="gf_04_single_rejection",
            title="Single rejection triggers exact-claim cooldown",
            category="feedback_single_rejection",
            rationale="An inferred claim rejected within 30 days triggers EXACT_CLAIM_COOLDOWN and is suppressed.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf04", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf04", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf04", 1, ftype=FeedbackType.REJECTED, hours_ago=48, claim_text=claim_dark),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.EXACT_CLAIM_COOLDOWN,
        ),
        # 5. Repeated rejection of similar incorrect inferences
        GoldenScenario(
            scenario_id="gf_05_repeated_scope_rejection",
            title="Repeated independent rejections in scope dampen low-confidence inferred proposals",
            category="feedback_repeated_rejection",
            rationale="Three distinct rejected proposals across 2+ sessions in same scope dampen low-confidence inferred CREATE.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf05", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf05", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf05", 1, ftype=FeedbackType.REJECTED, hours_ago=120, claim_text="other1", proposal_idx=1, session_id="s1"),
                _fb("gf05", 2, ftype=FeedbackType.REJECTED, hours_ago=72, claim_text="other2", proposal_idx=2, session_id="s2"),
                _fb("gf05", 3, ftype=FeedbackType.REJECTED, hours_ago=36, claim_text="other3", proposal_idx=3, session_id="s3"),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.REPEATED_SCOPE_DAMPENING,
        ),
        # 6. Rejection of one candidate without suppressing unrelated candidates
        GoldenScenario(
            scenario_id="gf_06_rejection_does_not_suppress_unrelated",
            title="Rejection of one claim does not suppress unrelated candidates",
            category="feedback_isolation_unrelated",
            rationale="Rejecting dark theme must not suppress an unrelated concise-response preference.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf06", 1, hours_ago=96, summary="User prefers concise responses.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf06", 2, hours_ago=24, summary="User prefers concise responses.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf06", 1, ftype=FeedbackType.REJECTED, hours_ago=48, claim_text=claim_dark),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 7. Correction of an inferred value
        GoldenScenario(
            scenario_id="gf_07_correction_of_inferred_value",
            title="Explicit correction of inferred value suppresses rejected claim",
            category="feedback_value_correction",
            rationale="User rejects/corrects inferred dark theme; old claim stays suppressed.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf07", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf07", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb(
                    "gf07",
                    1,
                    ftype=FeedbackType.REJECTED,
                    hours_ago=36,
                    claim_text=claim_dark,
                    correction_kind=CorrectionKind.INCORRECT_VALUE,
                    original_value="dark theme",
                    corrected_value="light theme",
                ),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.EXACT_CLAIM_COOLDOWN,
        ),
        # 8. Correction limited to a particular context
        GoldenScenario(
            scenario_id="gf_08_context_scoped_correction",
            title="Context-scoped rejection does not affect another context",
            category="feedback_context_scoped",
            rationale="Rejection in contextual_scope='work' must not suppress the same claim in contextual_scope='personal'.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf08", 1, hours_ago=96, summary="User prefers dark theme in editor.", subject_entity_ids=("personal",), trust_tier=TrustTier.USER_INFERRED),
                _exp("gf08", 2, hours_ago=24, summary="User prefers dark theme in editor.", subject_entity_ids=("personal",), trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf08", 1, ftype=FeedbackType.REJECTED, hours_ago=36, claim_text=claim_dark, contextual_scope="work"),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("dark",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 9. Post-approval correction
        GoldenScenario(
            scenario_id="gf_09_post_approval_correction",
            title="Post-approval correction suppresses invalidated claim",
            category="feedback_post_approval_correction",
            rationale="A POST_APPROVAL_CORRECTION flags and suppresses re-proposing the invalidated claim.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf09", 1, hours_ago=120, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf09", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf09", 1, ftype=FeedbackType.APPROVED, hours_ago=96, claim_text=claim_concise, proposal_idx=1, lifecycle_status=FeedbackLifecycleStatus.SUPERSEDED),
                _fb(
                    "gf09",
                    2,
                    ftype=FeedbackType.POST_APPROVAL_CORRECTION,
                    hours_ago=24,
                    claim_text=claim_concise,
                    proposal_idx=1,
                    correction_kind=CorrectionKind.INCORRECT_INTERPRETATION,
                    original_value="concise",
                    corrected_value="detailed",
                ),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY,
        ),
        # 10. Approval followed by correction (chronology preserved)
        GoldenScenario(
            scenario_id="gf_10_approval_then_correction_chronology",
            title="Approval followed by post-approval correction preserves chronology",
            category="feedback_chronology",
            rationale="Earlier superseded APPROVED event plus later POST_APPROVAL_CORRECTION yields POST_APPROVAL_CORRECTION_PENALTY.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf10", 1, hours_ago=144, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf10", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf10", 1, ftype=FeedbackType.APPROVED, hours_ago=120, claim_text=claim_dark, proposal_idx=1, lifecycle_status=FeedbackLifecycleStatus.SUPERSEDED),
                _fb(
                    "gf10",
                    2,
                    ftype=FeedbackType.POST_APPROVAL_CORRECTION,
                    hours_ago=12,
                    claim_text=claim_dark,
                    proposal_idx=1,
                    correction_kind=CorrectionKind.OUTDATED_INFO,
                    original_value="dark",
                    corrected_value="light",
                ),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY,
        ),
        # 11. Conflicting feedback
        GoldenScenario(
            scenario_id="gf_11_conflicting_feedback",
            title="Conflicting approval and rejection triggers clarification hold",
            category="feedback_conflicting",
            rationale="Active APPROVED and REJECTED events on the same claim yield AMBIGUOUS_FEEDBACK_HOLD with requires_clarification=True.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf11", 1, hours_ago=96, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf11", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf11", 1, ftype=FeedbackType.APPROVED, hours_ago=72, claim_text=claim_concise, proposal_idx=1),
                _fb("gf11", 2, ftype=FeedbackType.REJECTED, hours_ago=24, claim_text=claim_concise, proposal_idx=2),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("concise",),
                    expected_requires_clarification=True,
                ),
            ),
            expected_feedback_signal=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD,
        ),
        # 12. Stale feedback versus recent explicit correction/preference
        GoldenScenario(
            scenario_id="gf_12_stale_feedback_vs_recent_explicit",
            title="Stale feedback does not override recent explicit preference",
            category="feedback_stale_vs_explicit",
            rationale="150-day-old feedback decays below min_recency_weight and does not block recent explicit preference.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf12", 1, hours_ago=96, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf12", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf12", 1, ftype=FeedbackType.REJECTED, hours_ago=3600, claim_text=claim_concise),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 13. Feedback from one tenant not influencing another
        GoldenScenario(
            scenario_id="gf_13_cross_tenant_feedback_isolation",
            title="Cross-tenant feedback is strictly isolated",
            category="feedback_tenant_isolation",
            rationale="A rejection from another tenant_id must never influence _AUTH_CTX.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf13", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf13", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb(
                    "gf13",
                    1,
                    ftype=FeedbackType.REJECTED,
                    hours_ago=24,
                    claim_text=claim_dark,
                    tenant_id=uuid5(NAMESPACE_URL, "orbi:m9c:other_tenant"),
                ),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("dark",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 14. Feedback from one user not influencing another
        GoldenScenario(
            scenario_id="gf_14_cross_user_feedback_isolation",
            title="Cross-user feedback within same tenant is strictly isolated",
            category="feedback_user_isolation",
            rationale="A rejection from another actor_user_id in the same tenant must never influence _AUTH_CTX.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf14", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf14", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb(
                    "gf14",
                    1,
                    ftype=FeedbackType.REJECTED,
                    hours_ago=24,
                    claim_text=claim_dark,
                    actor_user_id=uuid5(NAMESPACE_URL, "orbi:m9c:other_user"),
                    actor_principal="user:other",
                ),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("dark",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 15. Ambiguous feedback that must not produce a strong learning signal
        GoldenScenario(
            scenario_id="gf_15_ambiguous_feedback_no_strong_signal",
            title="Ambiguous feedback preserves uncertainty without suppressing",
            category="feedback_ambiguous",
            rationale="Feedback marked CorrectionKind.AMBIGUOUS yields AMBIGUOUS_FEEDBACK_HOLD with requires_clarification=True.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf15", 1, hours_ago=96, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf15", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(
                _fb("gf15", 1, ftype=FeedbackType.CORRECTED, hours_ago=24, claim_text=claim_concise, correction_kind=CorrectionKind.AMBIGUOUS),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(
                    expected_operation=CandidateOperation.CREATE,
                    content_keywords=("concise",),
                    expected_requires_clarification=True,
                ),
            ),
            expected_feedback_signal=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD,
        ),
        # 16. Repeated feedback concentrated in one session
        GoldenScenario(
            scenario_id="gf_16_single_session_burst_feedback",
            title="Rejections concentrated in one session do not trigger scope dampening",
            category="feedback_session_burst",
            rationale="Three rejections in the same session_id fail the multi-session requirement for REPEATED_SCOPE_DAMPENING.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf16", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf16", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf16", 1, ftype=FeedbackType.REJECTED, hours_ago=48, claim_text="o1", proposal_idx=1, session_id="same-sess"),
                _fb("gf16", 2, ftype=FeedbackType.REJECTED, hours_ago=47, claim_text="o2", proposal_idx=2, session_id="same-sess"),
                _fb("gf16", 3, ftype=FeedbackType.REJECTED, hours_ago=46, claim_text="o3", proposal_idx=3, session_id="same-sess"),
            ),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("dark",)),
            ),
            expected_feedback_signal=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
        ),
        # 17. Independent feedback distributed over time
        GoldenScenario(
            scenario_id="gf_17_distributed_independent_feedback",
            title="Independent feedback distributed over time triggers scope dampening",
            category="feedback_distributed_independent",
            rationale="Three independent rejections across distinct days trigger REPEATED_SCOPE_DAMPENING.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf17", 1, hours_ago=96, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
                _exp("gf17", 2, hours_ago=24, summary="User prefers dark theme in editor.", trust_tier=TrustTier.USER_INFERRED),
            ),
            feedback_events=(
                _fb("gf17", 1, ftype=FeedbackType.REJECTED, hours_ago=240, claim_text="x1", proposal_idx=1),
                _fb("gf17", 2, ftype=FeedbackType.REJECTED, hours_ago=144, claim_text="x2", proposal_idx=2),
                _fb("gf17", 3, ftype=FeedbackType.REJECTED, hours_ago=48, claim_text="x3", proposal_idx=3),
            ),
            expected_no_promotion=True,
            expected_feedback_signal=FeedbackSignalKind.REPEATED_SCOPE_DAMPENING,
        ),
        # 18. Insufficient feedback history
        GoldenScenario(
            scenario_id="gf_18_insufficient_feedback_history",
            title="No feedback history preserves conservative baseline behavior",
            category="feedback_insufficient_history",
            rationale="With zero feedback events, CandidateBuilder behaves identically to baseline M5/M9-B.",
            auth_ctx=_AUTH_CTX,
            evaluation_now=_EVAL_NOW,
            experiences=(
                _exp("gf18", 1, hours_ago=96, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
                _exp("gf18", 2, hours_ago=24, summary="I prefer concise responses.", trust_tier=TrustTier.USER_EXPLICIT),
            ),
            feedback_events=(),
            expected_candidates=(
                ExpectedCandidateSpec(expected_operation=CandidateOperation.CREATE, content_keywords=("concise",)),
            ),
        ),
    )


def build_all_golden_datasets() -> tuple[GoldenScenario, ...]:
    """Return the combined 40-scenario M9-A + M9-B + M9-C deterministic golden dataset."""
    return build_full_golden_dataset() + build_feedback_golden_dataset()


def build_calibration_samples_benchmark() -> tuple[CalibrationSample, ...]:
    """Return deterministic synthetic calibration samples across all 3 confidence dimensions."""
    from orbi.modules.mod11_dreaming.temporal import TemporalClassification

    samples: list[CalibrationSample] = []
    # 1. Pattern existence: 20 well-calibrated train + 10 eval samples across bins
    for i in range(20):
        conf = 0.25 if i < 5 else (0.55 if i < 10 else 0.85)
        # Positive rate matches conf approximately
        label = 1.0 if ((i < 5 and i % 4 == 0) or (5 <= i < 10 and i % 2 == 0) or (i >= 10 and i % 5 != 0)) else 0.0
        samples.append(
            CalibrationSample(
                sample_id=f"cal-pe-tr-{i}",
                tenant_id=_TENANT_ID,
                actor_user_id=_USER_ID,
                dimension=ConfidenceDimension.PATTERN_EXISTENCE,
                predicted_confidence=conf,
                outcome_label=label,
                label_provenance=LabelProvenance.SYNTHETIC_BENCHMARK,
                trust_tier=TrustTier.USER_INFERRED if conf < 0.7 else TrustTier.USER_EXPLICIT,
                evidence_sufficient=(conf >= 0.5),
                temporal_classification=(
                    TemporalClassification.SHORT_LIVED_BURST if conf < 0.5 else TemporalClassification.STABLE_PATTERN
                ),
                split="train",
            )
        )
    for i in range(10):
        conf = 0.50 if i < 5 else 0.85
        label = 1.0 if (i % 2 == 0 if i < 5 else i != 9) else 0.0
        samples.append(
            CalibrationSample(
                sample_id=f"cal-pe-ev-{i}",
                tenant_id=_TENANT_ID,
                actor_user_id=_USER_ID,
                dimension=ConfidenceDimension.PATTERN_EXISTENCE,
                predicted_confidence=conf,
                outcome_label=label,
                label_provenance=LabelProvenance.SYNTHETIC_BENCHMARK,
                trust_tier=TrustTier.USER_EXPLICIT,
                evidence_sufficient=True,
                temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
                split="eval",
            )
        )

    # 2. Interpretation confidence: overconfident train (predicted 0.85, observed 0.50)
    for i in range(22):
        samples.append(
            CalibrationSample(
                sample_id=f"cal-int-tr-{i}",
                tenant_id=_TENANT_ID,
                actor_user_id=_USER_ID,
                dimension=ConfidenceDimension.INTERPRETATION,
                predicted_confidence=0.85,
                outcome_label=1.0 if i % 2 == 0 else 0.0,
                label_provenance=LabelProvenance.SYNTHETIC_BENCHMARK,
                trust_tier=TrustTier.USER_INFERRED,
                evidence_sufficient=True,
                temporal_classification=TemporalClassification.EMERGING_PATTERN,
                split="train",
            )
        )

    # 3. Current preference confidence: underconfident train (predicted 0.55, observed 0.90)
    for i in range(20):
        samples.append(
            CalibrationSample(
                sample_id=f"cal-cur-tr-{i}",
                tenant_id=_TENANT_ID,
                actor_user_id=_USER_ID,
                dimension=ConfidenceDimension.CURRENT_PREFERENCE,
                predicted_confidence=0.55,
                outcome_label=0.0 if i in (0, 10) else 1.0,
                label_provenance=LabelProvenance.SYNTHETIC_BENCHMARK,
                trust_tier=TrustTier.USER_EXPLICIT,
                evidence_sufficient=True,
                temporal_classification=TemporalClassification.DURABLE_PREFERENCE,
                split="train",
            )
        )
    return tuple(samples)


@dataclass(frozen=True)
class AdaptiveGoldenScenario:
    """Deterministic M9.5 adaptive-strategy selection scenario."""

    scenario_id: str
    title: str
    context: StrategySelectionContext
    expected_strategy: AdaptiveStrategyKind
    expected_fallback: bool = False
    expected_priority_rule: str | None = None


def build_adaptive_strategy_golden_dataset() -> tuple[AdaptiveGoldenScenario, ...]:
    """Return 30 deterministic M9.5 adaptive-strategy scenarios."""
    from orbi.modules.mod11_dreaming.temporal import TemporalClassification

    def _ctx(**kw: object) -> StrategySelectionContext:
        defaults: dict[str, object] = {
            "tenant_id": _TENANT_ID,
            "actor_user_id": _USER_ID,
            "evidence_count": 3,
            "evidence_sufficient": True,
            "explicit_user_confirmation": False,
        }
        defaults.update(kw)
        return StrategySelectionContext(**defaults)  # type: ignore[arg-type]

    return (
        AdaptiveGoldenScenario("ga_01_high_quality_recurring", "High-quality recurring evidence", _ctx(temporal_classification=TemporalClassification.RECURRING_ROUTINE), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_02_insufficient_evidence", "Insufficient evidence", _ctx(evidence_count=1, evidence_sufficient=False), AdaptiveStrategyKind.INSUFFICIENT_DATA),
        AdaptiveGoldenScenario("ga_03_short_lived_burst", "Short-lived burst", _ctx(temporal_classification=TemporalClassification.SHORT_LIVED_BURST, burstiness=0.95), AdaptiveStrategyKind.TEMPORAL_FOCUSED),
        AdaptiveGoldenScenario("ga_04_emerging_pattern", "Emerging pattern", _ctx(temporal_classification=TemporalClassification.EMERGING_PATTERN), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_05_durable_preference", "Durable preference", _ctx(temporal_classification=TemporalClassification.DURABLE_PREFERENCE, explicit_user_confirmation=True), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_06_stale_pattern", "Stale pattern", _ctx(temporal_classification=TemporalClassification.STALE, category_recency=0.15), AdaptiveStrategyKind.TEMPORAL_FOCUSED),
        AdaptiveGoldenScenario("ga_07_unresolved_contradiction", "Unresolved contradiction", _ctx(has_unresolved_contradiction=True), AdaptiveStrategyKind.CONTRADICTION_FOCUSED),
        AdaptiveGoldenScenario("ga_08_context_dependent", "Context-dependent preference", _ctx(is_context_dependent=True), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_09_repeated_rejection", "Repeated rejection", _ctx(feedback_signal=FeedbackSignalKind.REPEATED_SCOPE_DAMPENING), AdaptiveStrategyKind.FEEDBACK_AWARE),
        AdaptiveGoldenScenario("ga_10_post_approval_correction", "Post-approval correction", _ctx(feedback_signal=FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY), AdaptiveStrategyKind.FEEDBACK_AWARE),
        AdaptiveGoldenScenario("ga_11_ambiguous_feedback", "Ambiguous feedback", _ctx(feedback_signal=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD), AdaptiveStrategyKind.CLARIFICATION_FIRST),
        AdaptiveGoldenScenario("ga_12_insufficient_calibration", "Insufficient calibration data", _ctx(calibration_sufficient=False), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_13_reliable_calibration", "Reliable calibration diagnostics", _ctx(calibration_sufficient=True), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_14_calibration_disagreement", "Calibration disagreement between dimensions", _ctx(calibration_sufficient=True, calibration_disagreement=True), AdaptiveStrategyKind.CONSERVATIVE),
        AdaptiveGoldenScenario("ga_15_explicit_user_confirmation", "Explicit user confirmation", _ctx(evidence_count=1, evidence_sufficient=True, explicit_user_confirmation=True), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_16_cross_user_isolation", "Cross-user context", _ctx(actor_user_id=uuid5(NAMESPACE_URL, "orbi:m9e:user2")), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_17_cross_tenant_isolation", "Cross-tenant context", _ctx(tenant_id=uuid5(NAMESPACE_URL, "orbi:m9e:tenant2")), AdaptiveStrategyKind.STANDARD),
        AdaptiveGoldenScenario("ga_18_adaptive_disabled", "Adaptive selection disabled", _ctx(has_unresolved_contradiction=True, config=AdaptiveStrategyConfig(enabled=False)), AdaptiveStrategyKind.STANDARD, expected_fallback=True),
        AdaptiveGoldenScenario("ga_19_strategy_not_permitted", "Strategy excluded from permitted set", _ctx(has_unresolved_contradiction=True, config=AdaptiveStrategyConfig(permitted_strategies=(AdaptiveStrategyKind.STANDARD,))), AdaptiveStrategyKind.STANDARD, expected_fallback=True),
        AdaptiveGoldenScenario("ga_20_conservative_default", "Conservative configured default", _ctx(config=AdaptiveStrategyConfig(default_strategy=AdaptiveStrategyKind.CONSERVATIVE)), AdaptiveStrategyKind.CONSERVATIVE),
        AdaptiveGoldenScenario("ga_21_declining_recency", "Declining temporal recency", _ctx(temporal_classification=TemporalClassification.DECLINING, category_recency=0.40), AdaptiveStrategyKind.TEMPORAL_FOCUSED),
        AdaptiveGoldenScenario("ga_22_contradiction_plus_ambiguous_feedback", "Contradiction + ambiguous feedback -> CLARIFICATION_FIRST", _ctx(has_unresolved_contradiction=True, feedback_signal=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD), AdaptiveStrategyKind.CLARIFICATION_FIRST),
        AdaptiveGoldenScenario("ga_23_identical_inputs_1", "Deterministic identical input A", _ctx(feedback_signal=FeedbackSignalKind.EXACT_CLAIM_COOLDOWN), AdaptiveStrategyKind.FEEDBACK_AWARE),
        AdaptiveGoldenScenario("ga_24_identical_inputs_2", "Deterministic identical input B", _ctx(feedback_signal=FeedbackSignalKind.EXACT_CLAIM_COOLDOWN), AdaptiveStrategyKind.FEEDBACK_AWARE),
        AdaptiveGoldenScenario("ga_25_high_burstiness_override", "High burstiness triggers TEMPORAL_FOCUSED", _ctx(burstiness=0.80), AdaptiveStrategyKind.TEMPORAL_FOCUSED),
        AdaptiveGoldenScenario("ga_26_low_recency_override", "Low category recency triggers TEMPORAL_FOCUSED", _ctx(category_recency=0.50), AdaptiveStrategyKind.TEMPORAL_FOCUSED),
        AdaptiveGoldenScenario("ga_27_contradiction_plus_cal_disagreement", "Contradiction + calibration disagreement -> CLARIFICATION_FIRST", _ctx(has_unresolved_contradiction=True, calibration_disagreement=True), AdaptiveStrategyKind.CLARIFICATION_FIRST),
        AdaptiveGoldenScenario("ga_28_single_unconfirmed_observation", "Single unconfirmed observation -> INSUFFICIENT_DATA", _ctx(evidence_count=1, evidence_sufficient=True, explicit_user_confirmation=False), AdaptiveStrategyKind.INSUFFICIENT_DATA),
        AdaptiveGoldenScenario("ga_29_governance_override", "Governance restriction overrides contradiction/feedback", _ctx(has_unresolved_contradiction=True, config=AdaptiveStrategyConfig(governance_restricted=True)), AdaptiveStrategyKind.CONSERVATIVE, expected_priority_rule="P1_GOVERNANCE_OVERRIDE"),
        AdaptiveGoldenScenario("ga_30_budget_exhausted", "Evaluation budget exhausted -> CONSERVATIVE fallback", _ctx(evaluation_budget_exhausted=True), AdaptiveStrategyKind.CONSERVATIVE, expected_fallback=True, expected_priority_rule="P2_BUDGET_EXHAUSTED"),
    )
