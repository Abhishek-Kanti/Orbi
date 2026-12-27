"""Integration tests for MOD-11 M11 Stage I: Orchestration, Executor & Recovery."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from orbi.modules.mod10_memory.models import MemoryAuthContext, TrustTier
from orbi.modules.mod11_dreaming import (
    ActionProposal,
    ActionRiskClassification,
    ActionSpecification,
    AutonomyAuthorization,
    AutonomyCoordinator,
    AutonomyExecutorPort,
    AutonomyLifecycleState,
    AutonomyPolicy,
    BoundedAutonomyExecutor,
    CycleState,
    DreamingOrchestrator,
    DreamingStage,
    ExecutionRecord,
    ExecutorOutcomeStatus,
    ExecutorResult,
    Experience,
    ExperienceSourceType,
    InMemoryAutonomyStore,
    InMemoryCycleStore,
    RevocationEvent,
)
from orbi.modules.mod11_dreaming.ports import ExperienceSourcePort

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m11i:tenant")
_OTHER_TENANT = uuid5(NAMESPACE_URL, "orbi:m11i:other_tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m11i:user")
_OTHER_USER = uuid5(NAMESPACE_URL, "orbi:m11i:other_user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal=f"user:{_USER}")


class _StubExpSource(ExperienceSourcePort):
    def __init__(self, items: tuple[Experience, ...]) -> None:
        self._items = items

    def fetch_experiences(self, *, auth_ctx, window_start, window_end, include_sensitive=False, limit=500):
        return tuple(
            e
            for e in self._items
            if e.tenant_id == auth_ctx.tenant_id and e.actor_user_id == auth_ctx.actor_user_id
        )[:limit]


def _setup_coord(executor: AutonomyExecutorPort | None = None) -> tuple[InMemoryAutonomyStore, AutonomyCoordinator, AutonomyAuthorization]:
    store = InMemoryAutonomyStore()
    coord = AutonomyCoordinator(store, executor=executor or BoundedAutonomyExecutor())
    store.save_policy(
        AutonomyPolicy(
            policy_id=uuid5(NAMESPACE_URL, "m11i:pol"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            permitted_action_types=("read_summary", "draft_message", "send_report", "custom_action"),
            prohibited_action_types=("delete_workspace",),
            permitted_tools=("notes_tool", "report_tool"),
            max_execution_depth=2,
            max_retries=2,
            max_executions_per_window=10,
            time_limit_seconds=60.0,
        )
    )
    az = AutonomyAuthorization(
        authorization_id=uuid5(NAMESPACE_URL, "m11i:az"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        granted_by_principal=_AUTH.actor_principal,
        permitted_actions=("read_summary", "draft_message", "send_report", "custom_action"),
        prohibited_actions=("delete_workspace",),
        resource_scope="notes:*",
        issued_at=_NOW - timedelta(hours=1),
        expires_at=_NOW + timedelta(hours=2),
    )
    store.save_authorization(az)
    return store, coord, az


def _action_prop(
    key: str,
    *,
    action_type: str = "read_summary",
    target: str = "notes:daily",
    tool: str = "notes_tool",
    az_id: UUID | None = None,
) -> ActionProposal:
    return ActionProposal(
        proposal_id=uuid5(NAMESPACE_URL, f"m11i:prop:{key}"),
        tenant_id=_TENANT,
        actor_user_id=_USER,
        actor_principal=_AUTH.actor_principal,
        spec=ActionSpecification(
            action_type=action_type,
            target_resource=target,
            tool_name=tool,
            parameters={"k": key},
        ),
        risk=ActionRiskClassification.LOW,
        rationale="stage-i integration",
        trust_tier=TrustTier.USER_EXPLICIT,
        confidence=0.9,
        created_at=_NOW,
        updated_at=_NOW,
        authorization_id=az_id,
    )


def test_orchestrator_invokes_coordinator_and_never_auto_executes_memory_candidates() -> None:
    store, coord, az = _setup_coord()
    cycle_store = InMemoryCycleStore()
    exps = (
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m11i:e1"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r1",
            occurred_at=_NOW - timedelta(days=3),
            summary="I prefer concise responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
        Experience(
            experience_id=uuid5(NAMESPACE_URL, "m11i:e2"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            actor_principal=_AUTH.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id="r2",
            occurred_at=_NOW - timedelta(days=1),
            summary="I prefer concise responses.",
            content_hash="h1",
            trust_tier=TrustTier.USER_EXPLICIT,
        ),
    )

    low_ap = _action_prop("low", action_type="read_summary", az_id=az.authorization_id)
    high_ap = _action_prop("high", action_type="send_report", tool="report_tool", az_id=az.authorization_id)
    denied_ap = _action_prop("denied", action_type="read_summary", target="finance:secret", az_id=az.authorization_id)

    orch = DreamingOrchestrator(
        cycle_store=cycle_store,
        experience_source=_StubExpSource(exps),
        autonomy_coordinator=coord,
    )
    report = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m11i-cyc-1",
        action_proposals=(low_ap, high_ap, denied_ap),
        now_utc=_NOW,
    )
    assert report.cycle.state == CycleState.COMPLETED
    # Memory candidate remains PROPOSED_PENDING_MOD10, never executed as an action
    assert len(report.proposals) == 1

    cp = cycle_store.get_stage_checkpoint(
        tenant_id=_TENANT,
        cycle_id=report.cycle.cycle_id,
        stage=DreamingStage.CANDIDATE_GENERATION,
    )
    assert cp is not None
    assert cp.output_payload["autonomy_evaluated_count"] == 3
    assert cp.output_payload["autonomy_executed_count"] == 1
    assert cp.output_payload["autonomy_pending_approval_count"] == 1
    assert cp.output_payload["autonomy_denied_count"] == 1

    assert store.get_proposal(tenant_id=_TENANT, proposal_id=low_ap.proposal_id).lifecycle_state == AutonomyLifecycleState.SUCCEEDED  # type: ignore[union-attr]
    assert store.get_proposal(tenant_id=_TENANT, proposal_id=high_ap.proposal_id).lifecycle_state == AutonomyLifecycleState.AWAITING_APPROVAL  # type: ignore[union-attr]
    assert store.get_proposal(tenant_id=_TENANT, proposal_id=denied_ap.proposal_id).lifecycle_state == AutonomyLifecycleState.DENIED  # type: ignore[union-attr]


def test_bounded_executor_rejects_unsupported_and_handles_permanent_vs_retryable() -> None:
    executor = BoundedAutonomyExecutor()
    # Unsupported action type rejected independently by executor
    bad_spec = ActionSpecification(action_type="custom_action", target_resource="notes:1", tool_name="notes_tool", parameters={})
    res_bad = executor.execute_action(auth_ctx=_AUTH, spec=bad_spec, idempotency_key="k-bad")
    assert res_bad.status == ExecutorOutcomeStatus.UNSUPPORTED_ACTION

    # Coordinator does NOT retry UNSUPPORTED_ACTION
    store, coord, az = _setup_coord(executor=executor)
    p_unsup = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_action_prop("unsup", action_type="custom_action", az_id=az.authorization_id),
        now_utc=_NOW,
    )
    p_unsup, _ = coord.approve_proposal(auth_ctx=_AUTH, proposal_id=p_unsup.proposal_id, now_utc=_NOW)
    rec_unsup = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_unsup.proposal_id,
        idempotency_key="exec-unsup",
        now_utc=_NOW,
    )
    assert rec_unsup.state == AutonomyLifecycleState.FAILED_PERMANENT
    assert rec_unsup.attempt_count == 1

    # Retryable failure retries up to max_retries then fails permanently
    class _AlwaysRetryableExecutor(AutonomyExecutorPort):
        def __init__(self) -> None:
            self.calls = 0

        def execute_action(self, *, auth_ctx, spec, idempotency_key) -> ExecutorResult:
            self.calls += 1
            return ExecutorResult(status=ExecutorOutcomeStatus.FAILED_RETRYABLE, summary="temp_busy", error_code="temp_busy")

    retry_exec = _AlwaysRetryableExecutor()
    store2, coord2, az2 = _setup_coord(executor=retry_exec)
    p_r = coord2.evaluate_proposal(auth_ctx=_AUTH, proposal=_action_prop("r1", az_id=az2.authorization_id), now_utc=_NOW)
    rec_r = coord2.execute_proposal(auth_ctx=_AUTH, proposal_id=p_r.proposal_id, idempotency_key="exec-r1", now_utc=_NOW)
    assert retry_exec.calls == 3  # 1 initial + 2 retries
    assert rec_r.state == AutonomyLifecycleState.FAILED_PERMANENT
    assert rec_r.attempt_count == 3


def test_concurrency_and_interrupted_in_flight_restart_safety() -> None:
    class _CountingExecutor(AutonomyExecutorPort):
        def __init__(self) -> None:
            self.calls = 0

        def execute_action(self, *, auth_ctx, spec, idempotency_key) -> ExecutorResult:
            self.calls += 1
            return ExecutorResult(status=ExecutorOutcomeStatus.SUCCEEDED, summary="ok")

    ce = _CountingExecutor()
    store, coord, az = _setup_coord(executor=ce)
    p = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_action_prop("conc", az_id=az.authorization_id), now_utc=_NOW)

    # Concurrent execution of the same proposal & idempotency key executes at most once
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [
            pool.submit(
                coord.execute_proposal,
                auth_ctx=_AUTH,
                proposal_id=p.proposal_id,
                idempotency_key="exec-conc",
                now_utc=_NOW,
            )
            for _ in range(4)
        ]
        results = [f.result() for f in futs]
    assert ce.calls == 1
    assert sum(1 for r in results if not r.idempotent_replay) == 1
    assert all(r.state == AutonomyLifecycleState.SUCCEEDED for r in results)

    # In-flight interrupted execution record is NOT blindly replayed
    store.save_execution(
        ExecutionRecord(
            execution_id=uuid5(NAMESPACE_URL, "m11i:inflight"),
            proposal_id=p.proposal_id,
            tenant_id=_TENANT,
            actor_user_id=_USER,
            idempotency_key="exec-inflight",
            action_spec_hash=p.spec.spec_hash,
            state=AutonomyLifecycleState.EXECUTING,
            attempt_count=0,
            started_at=_NOW,
            completed_at=None,
            outcome_summary="in_flight_ambiguous_if_interrupted",
        )
    )
    ambig = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p.proposal_id,
        idempotency_key="exec-inflight",
        now_utc=_NOW,
    )
    assert ambig.idempotent_replay is True
    assert ambig.state == AutonomyLifecycleState.EXECUTING
    assert ambig.error_code == "ambiguous_in_flight_requires_reconciliation"

    # Simulated process restart with fresh InMemoryAutonomyStore does not restore expired/revoked state or replay
    restarted_coord = AutonomyCoordinator(InMemoryAutonomyStore())
    with pytest.raises(PermissionError):
        restarted_coord.execute_proposal(
            auth_ctx=_AUTH,
            proposal_id=p.proposal_id,
            idempotency_key="exec-after-restart",
            now_utc=_NOW,
        )


def test_orchestrator_autonomy_failure_isolation() -> None:
    store, _, az = _setup_coord()
    cycle_store = InMemoryCycleStore()

    class _BoomCoordinator(AutonomyCoordinator):
        def evaluate_proposal(self, **kwargs):  # type: ignore[override]
            raise RuntimeError("autonomy store unavailable")

    orch = DreamingOrchestrator(
        cycle_store=cycle_store,
        experience_source=_StubExpSource(()),
        autonomy_coordinator=_BoomCoordinator(store),
    )
    rep = orch.run_cycle(
        auth_ctx=_AUTH,
        window_start=_NOW - timedelta(days=7),
        window_end=_NOW,
        idempotency_key="m11i-iso",
        action_proposals=(_action_prop("boom", az_id=az.authorization_id),),
        now_utc=_NOW,
    )
    assert rep.cycle.state == CycleState.COMPLETED
    cp = cycle_store.get_stage_checkpoint(
        tenant_id=_TENANT,
        cycle_id=rep.cycle.cycle_id,
        stage=DreamingStage.CANDIDATE_GENERATION,
    )
    assert cp is not None
    assert cp.output_payload["autonomy_error"] == "isolated_failure_fallback"
