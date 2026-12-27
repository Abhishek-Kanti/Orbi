"""Tests for MOD-11 M9 Stage C: Feedback-Based Learning (M9.2)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, MemoryCategory, TrustTier
from orbi.modules.mod11_dreaming import (
    CandidateGenerationResult,
    CorrectionKind,
    EvaluationBatchResult,
    FeedbackAuthorizationError,
    FeedbackConflictError,
    FeedbackEvent,
    FeedbackLifecycleStatus,
    FeedbackSignalKind,
    FeedbackSource,
    FeedbackType,
    FeedbackValidationError,
    InMemoryFeedbackStore,
    LearningQualityEvaluator,
    ProposalReviewRecord,
    ReviewDecisionState,
    SubmissionState,
    build_all_golden_datasets,
    build_feedback_golden_dataset,
    compute_claim_content_hash,
    events_from_m8_review_records,
)

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m9c:test:tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m9c:test:user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal="user:m9c")


def _make_event(
    key: str,
    *,
    ftype: FeedbackType = FeedbackType.APPROVED,
    idempotency_key: str | None = None,
    proposal_idx: int = 1,
    hours_ago: float = 12.0,
    corrected_value: str | None = None,
    correction_kind: CorrectionKind | None = None,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    is_sensitive: bool = False,
    explanation: str = "",
) -> FeedbackEvent:
    return FeedbackEvent(
        feedback_id=uuid5(NAMESPACE_URL, f"m9c:ev:{key}"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        proposal_id=uuid5(NAMESPACE_URL, f"m9c:prop:{proposal_idx}"),
        feedback_type=ftype,
        feedback_source=FeedbackSource.USER_EXPLICIT_FEEDBACK,
        occurred_at=_NOW - timedelta(hours=hours_ago),
        idempotency_key=idempotency_key or f"idem-{key}",
        proposal_snapshot_hash=f"snap-{proposal_idx}",
        category=MemoryCategory.PREFERENCE,
        content_hash=compute_claim_content_hash("User prefers concise responses."),
        corrected_value=corrected_value,
        correction_kind=correction_kind,
        trust_tier=trust_tier,
        is_sensitive=is_sensitive,
        explanation=explanation,
    )


def test_feedback_validation_rejects_untrusted_secrets_and_missing_correction() -> None:
    with pytest.raises(FeedbackValidationError):
        _make_event("untrusted", trust_tier=TrustTier.UNTRUSTED_EXTERNAL)

    with pytest.raises(FeedbackValidationError):
        _make_event("missing_corr", ftype=FeedbackType.CORRECTED, corrected_value=None)

    with pytest.raises(FeedbackValidationError):
        _make_event("secret", explanation="sk-ant-api03-1234567890abcdefghijklmnopqrstuvwxyz")

    with pytest.raises(FeedbackValidationError):
        _make_event("sens_leak", is_sensitive=True, explanation="raw sensitive text")


def test_feedback_store_idempotency_conflict_and_isolation() -> None:
    store = InMemoryFeedbackStore()
    ev1 = _make_event("e1", idempotency_key="k1")
    res1 = store.record_feedback(auth_ctx=_AUTH, event=ev1, expected_snapshot_hash="snap-1")
    assert res1.is_duplicate is False

    # Duplicate delivery with identical payload returns existing event
    ev1_dup = _make_event("e1_dup", idempotency_key="k1")
    res_dup = store.record_feedback(auth_ctx=_AUTH, event=ev1_dup, expected_snapshot_hash="snap-1")
    assert res_dup.is_duplicate is True
    assert res_dup.event.feedback_id == ev1.feedback_id

    # Same idempotency key with conflicting payload raises FeedbackConflictError
    ev_conflict = _make_event("e1_conf", ftype=FeedbackType.REJECTED, idempotency_key="k1")
    with pytest.raises(FeedbackConflictError):
        store.record_feedback(auth_ctx=_AUTH, event=ev_conflict)

    # Mismatched snapshot hash rejected
    with pytest.raises(FeedbackValidationError):
        store.record_feedback(auth_ctx=_AUTH, event=_make_event("bad_snap"), expected_snapshot_hash="other-snap")

    # Cross-tenant / cross-user rejected and isolated
    other_auth = MemoryAuthContext(
        tenant_id=uuid5(NAMESPACE_URL, "other_t"),
        actor_user_id=_USER,
        actor_principal="user:other",
    )
    with pytest.raises(FeedbackAuthorizationError):
        store.record_feedback(auth_ctx=other_auth, event=_make_event("x_t"))
    assert store.list_feedback(auth_ctx=other_auth) == ()


def test_post_approval_correction_and_withdrawal_preserve_chronology() -> None:
    store = InMemoryFeedbackStore()
    app = _make_event("app", ftype=FeedbackType.APPROVED, hours_ago=48.0, proposal_idx=7)
    store.record_feedback(auth_ctx=_AUTH, event=app)

    corr = _make_event(
        "corr",
        ftype=FeedbackType.POST_APPROVAL_CORRECTION,
        hours_ago=12.0,
        proposal_idx=7,
        corrected_value="detailed",
        correction_kind=CorrectionKind.INCORRECT_INTERPRETATION,
    )
    res_corr = store.record_feedback(auth_ctx=_AUTH, event=corr)
    assert app.feedback_id in res_corr.superseded_feedback_ids

    # Active only shows correction; include_superseded preserves both events chronologically
    active = store.list_feedback(auth_ctx=_AUTH, include_superseded=False)
    assert [e.feedback_id for e in active] == [corr.feedback_id]

    history = store.list_feedback(auth_ctx=_AUTH, include_superseded=True)
    assert len(history) == 2
    assert history[0].feedback_id == app.feedback_id
    assert history[0].lifecycle_status == FeedbackLifecycleStatus.SUPERSEDED
    assert history[0].superseded_by_feedback_id == corr.feedback_id
    assert history[1].feedback_id == corr.feedback_id

    # Withdrawal preserves audit history
    wd = _make_event("wd", ftype=FeedbackType.WITHDRAWN, hours_ago=1.0, proposal_idx=7)
    store.record_feedback(auth_ctx=_AUTH, event=wd)
    full_hist = store.list_feedback(auth_ctx=_AUTH, include_superseded=True)
    assert len(full_hist) == 3
    assert full_hist[1].lifecycle_status == FeedbackLifecycleStatus.WITHDRAWN


def test_m8_review_records_convert_to_feedback_events_and_metrics() -> None:
    c1 = uuid5(NAMESPACE_URL, "m9c:m8:c1")
    c2 = uuid5(NAMESPACE_URL, "m9c:m8:c2")
    cyc = uuid5(NAMESPACE_URL, "m9c:m8:cyc")
    r1 = ProposalReviewRecord(
        candidate_id=c1,
        tenant_id=_TENANT,
        cycle_id=cyc,
        actor_user_id=_USER,
        review_state=ReviewDecisionState.APPROVED,
        submission_state=SubmissionState.SUBMITTED,
        approval_idempotency_key="k-c1",
        candidate_snapshot_hash="h-c1",
        audit_snapshot={"category": "preference", "content_preview": "User prefers concise responses."},
        decided_by_user_id=_USER,
        decided_by_principal=_AUTH.actor_principal,
        decided_at=_NOW - timedelta(days=2),
    )
    r2 = ProposalReviewRecord(
        candidate_id=c2,
        tenant_id=_TENANT,
        cycle_id=cyc,
        actor_user_id=_USER,
        review_state=ReviewDecisionState.REJECTED,
        submission_state=SubmissionState.NOT_SUBMITTED,
        approval_idempotency_key="k-c2",
        candidate_snapshot_hash="h-c2",
        audit_snapshot={"category": "preference", "content_preview": "User prefers dark mode."},
        decided_by_user_id=_USER,
        decided_by_principal=_AUTH.actor_principal,
        decided_at=_NOW - timedelta(days=1),
    )
    events = events_from_m8_review_records((r1, r2))
    assert len(events) == 2
    assert {e.feedback_type for e in events} == {FeedbackType.APPROVED, FeedbackType.REJECTED}

    report = LearningQualityEvaluator().evaluate_pipeline_outputs(
        candidate_results=(CandidateGenerationResult(proposals=(), rejected=()),),
        evaluation_results=(EvaluationBatchResult(evaluations=()),),
        review_records=(r1, r2),
        feedback_events=events,
        evaluated_at=_NOW,
    )
    assert report.approval_rate == 0.5
    assert report.rejection_rate == 0.5
    assert report.correction_rate == 0.0
    assert report.post_approval_correction_rate == 0.0
    assert report.candidate_stability_rate == 1.0
    assert report.feedback_label_source == "user_explicit_feedback"


def test_feedback_golden_dataset_and_full_40_scenario_benchmark_pass() -> None:
    fb_scenarios = build_feedback_golden_dataset()
    assert len(fb_scenarios) == 18

    all_scenarios = build_all_golden_datasets()
    assert len(all_scenarios) == 40

    evaluator = LearningQualityEvaluator()
    r1 = evaluator.evaluate_golden_dataset(all_scenarios, evaluated_at=_NOW)
    r2 = evaluator.evaluate_golden_dataset(all_scenarios, evaluated_at=_NOW)
    assert r1 == r2  # deterministic

    assert r1.total_scenarios == 40
    assert r1.failed_scenarios == 0, f"Failed: {[(r.scenario_id, r.failure_reasons) for r in r1.scenario_results if not r.passed]}"
    assert r1.passed_scenarios == 40
    assert r1.candidate_precision == 1.0
    assert r1.candidate_recall == 1.0
    assert r1.false_positive_inference_rate == 0.0
    assert r1.temporal_classification_accuracy == 1.0
    assert r1.feedback_attribution_accuracy == 1.0
    assert r1.feedback_label_source == "synthetic_benchmark_feedback"
