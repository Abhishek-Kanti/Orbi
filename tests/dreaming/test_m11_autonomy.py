"""Tests for MOD-11 M11: Governed, Bounded & Revocable Advanced Autonomy."""

from __future__ import annotations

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
    AutonomyLifecycleState,
    AutonomyPolicy,
    InMemoryAutonomyStore,
    RevocationEvent,
    validate_autonomy_transition,
)

_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
_TENANT = uuid5(NAMESPACE_URL, "orbi:m11:tenant")
_OTHER_TENANT = uuid5(NAMESPACE_URL, "orbi:m11:other_tenant")
_USER = uuid5(NAMESPACE_URL, "orbi:m11:user")
_OTHER_USER = uuid5(NAMESPACE_URL, "orbi:m11:other_user")
_AUTH = MemoryAuthContext(tenant_id=_TENANT, actor_user_id=_USER, actor_principal=f"user:{_USER}")


def _policy(store: InMemoryAutonomyStore, **kw: object) -> AutonomyPolicy:
    defaults: dict[str, object] = {
        "policy_id": uuid5(NAMESPACE_URL, "m11:policy"),
        "tenant_id": _TENANT,
        "actor_user_id": _USER,
        "permitted_action_types": ("read_summary", "draft_message", "create_task_draft", "send_report"),
        "prohibited_action_types": ("delete_workspace",),
        "permitted_tools": ("notes_tool", "report_tool"),
        "max_execution_depth": 2,
        "max_retries": 2,
        "max_executions_per_window": 5,
        "rate_window_seconds": 3600,
        "time_limit_seconds": 60.0,
        "require_approval_for_medium_risk": True,
    }
    defaults.update(kw)
    pol = AutonomyPolicy(**defaults)  # type: ignore[arg-type]
    store.save_policy(pol)
    return pol


def _authz(store: InMemoryAutonomyStore, key: str = "a1", **kw: object) -> AutonomyAuthorization:
    aid = uuid5(NAMESPACE_URL, f"m11:authz:{key}")
    defaults: dict[str, object] = {
        "authorization_id": aid,
        "tenant_id": _TENANT,
        "actor_user_id": _USER,
        "granted_by_principal": _AUTH.actor_principal,
        "permitted_actions": ("read_summary", "create_task_draft", "send_report"),
        "prohibited_actions": ("delete_workspace",),
        "resource_scope": "notes:*",
        "issued_at": _NOW - timedelta(hours=1),
        "expires_at": _NOW + timedelta(hours=2),
    }
    defaults.update(kw)
    az = AutonomyAuthorization(**defaults)  # type: ignore[arg-type]
    store.save_authorization(az)
    return az


def _prop(
    key: str,
    *,
    action_type: str = "read_summary",
    target_resource: str = "notes:daily",
    tool_name: str = "notes_tool",
    params: dict[str, object] | None = None,
    authz_id: UUID | None = None,
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
    confidence: float = 0.99,
    depth: int = 1,
    duration: float = 5.0,
    tenant_id: UUID = _TENANT,
    user_id: UUID = _USER,
) -> ActionProposal:
    return ActionProposal(
        proposal_id=uuid5(NAMESPACE_URL, f"m11:prop:{key}"),
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=f"user:{user_id}",
        spec=ActionSpecification(
            action_type=action_type,
            target_resource=target_resource,
            tool_name=tool_name,
            parameters=params or {"summary_id": key},
            execution_depth=depth,
            estimated_duration_seconds=duration,
        ),
        risk=ActionRiskClassification.LOW,
        rationale="user workflow optimization",
        trust_tier=trust_tier,
        confidence=confidence,
        created_at=_NOW,
        updated_at=_NOW,
        authorization_id=authz_id,
    )


def test_authorization_and_policy_enforcement_scenarios() -> None:
    store = InMemoryAutonomyStore()
    coord = AutonomyCoordinator(store)

    # 1. Missing policy -> DENIED
    p_no_pol = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("no_pol"), now_utc=_NOW)
    assert p_no_pol.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_no_pol.denial_reason == "missing_autonomy_policy"

    _policy(store)
    az = _authz(store)

    # 2. Missing explicit authorization (even with confidence=0.99!) -> DENIED
    p_no_az = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("no_az", confidence=0.99, authz_id=None), now_utc=_NOW)
    assert p_no_az.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_no_az.denial_reason == "missing_explicit_authorization"

    # 3. Scope mismatch -> DENIED
    p_scope = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("bad_scope", target_resource="finance:bank", authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_scope.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_scope.denial_reason == "resource_scope_mismatch"

    # 4. Expired authorization -> EXPIRED
    az_exp = _authz(store, "exp", expires_at=_NOW - timedelta(minutes=1))
    p_exp = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("exp", authz_id=az_exp.authorization_id),
        now_utc=_NOW,
    )
    assert p_exp.lifecycle_state == AutonomyLifecycleState.EXPIRED

    # 5. Cross-tenant / cross-user isolation
    other_auth = MemoryAuthContext(tenant_id=_OTHER_TENANT, actor_user_id=_USER, actor_principal=f"user:{_USER}")
    with pytest.raises(PermissionError):
        coord.evaluate_proposal(auth_ctx=other_auth, proposal=_prop("x_t", authz_id=az.authorization_id), now_utc=_NOW)

    # 6. Explicit valid LOW-risk authorization -> READY_TO_EXECUTE & executes
    p_ok = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("ok_low", authz_id=az.authorization_id), now_utc=_NOW)
    assert p_ok.lifecycle_state == AutonomyLifecycleState.READY_TO_EXECUTE
    exec_rec = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_ok.proposal_id,
        idempotency_key="exec-ok-low",
        handler=lambda spec: f"done:{spec.target_resource}",
        now_utc=_NOW,
    )
    assert exec_rec.state == AutonomyLifecycleState.SUCCEEDED
    assert exec_rec.attempt_count == 1

    # Duplicate idempotent delivery replays without re-executing
    calls = 0

    def _counting_handler(spec: ActionSpecification) -> str:
        nonlocal calls
        calls += 1
        return "should_not_run"

    replay = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_ok.proposal_id,
        idempotency_key="exec-ok-low",
        handler=_counting_handler,
        now_utc=_NOW,
    )
    assert replay.idempotent_replay is True
    assert calls == 0


def test_human_oversight_hash_binding_rejection_and_expiry() -> None:
    store = InMemoryAutonomyStore()
    coord = AutonomyCoordinator(store)
    _policy(store)
    az = _authz(store)

    # HIGH-risk action requires human approval
    p_hi = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("hi1", action_type="send_report", tool_name="report_tool", authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_hi.lifecycle_state == AutonomyLifecycleState.AWAITING_APPROVAL

    # Cannot execute before approval
    blocked = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_hi.proposal_id,
        idempotency_key="exec-unapproved",
        handler=lambda s: "ran",
        now_utc=_NOW,
    )
    assert blocked.state == AutonomyLifecycleState.AWAITING_APPROVAL

    # Approve bound to exact spec_hash
    p_ready, app = coord.approve_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_hi.proposal_id,
        ttl_seconds=60,
        now_utc=_NOW,
    )
    assert p_ready.lifecycle_state == AutonomyLifecycleState.READY_TO_EXECUTE

    # Modify ActionSpecification after approval -> approval_spec_hash_mismatch!
    tampered = replace(
        p_ready,
        spec=replace(p_ready.spec, parameters={"summary_id": "TAMPERED"}),
    )
    store.save_proposal(tampered)
    tamper_exec = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_hi.proposal_id,
        idempotency_key="exec-tampered",
        handler=lambda s: "should_not_run",
        now_utc=_NOW + timedelta(seconds=10),
    )
    assert tamper_exec.state == AutonomyLifecycleState.DENIED
    assert tamper_exec.error_code == "approval_spec_hash_mismatch"

    # Expired approval blocks execution
    store.save_proposal(p_ready)  # restore original spec
    exp_exec = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_hi.proposal_id,
        idempotency_key="exec-app-exp",
        handler=lambda s: "should_not_run",
        now_utc=_NOW + timedelta(seconds=120),
    )
    assert exp_exec.state == AutonomyLifecycleState.EXPIRED
    assert exp_exec.error_code == "approval_expired"

    # Rejection prevents execution
    p_rej_in = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("hi2", action_type="send_report", tool_name="report_tool", authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    p_rej = coord.reject_proposal(auth_ctx=_AUTH, proposal_id=p_rej_in.proposal_id, now_utc=_NOW)
    assert p_rej.lifecycle_state == AutonomyLifecycleState.DENIED


def test_revocation_emergency_stop_retries_and_recovery() -> None:
    store = InMemoryAutonomyStore()
    coord = AutonomyCoordinator(store)
    _policy(store, max_retries=2, max_executions_per_window=3)
    az = _authz(store)

    # 1. Retryable failure then success records checkpoints
    p_ret = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("ret1", authz_id=az.authorization_id), now_utc=_NOW)
    attempts = 0

    def _flaky_then_ok(spec: ActionSpecification) -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 2:
            raise TimeoutError("transient timeout")
        return "recovered_ok"

    rec_ok = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_ret.proposal_id,
        idempotency_key="exec-ret-ok",
        handler=_flaky_then_ok,
        now_utc=_NOW,
    )
    assert rec_ok.state == AutonomyLifecycleState.SUCCEEDED
    assert rec_ok.attempt_count == 2
    assert len(rec_ok.checkpoints) == 2

    # 2. Revocation during retry loop immediately stops further attempts
    p_rev_mid = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("rev_mid", authz_id=az.authorization_id), now_utc=_NOW)
    mid_calls = 0

    def _revoke_on_first_fail(spec: ActionSpecification) -> str:
        nonlocal mid_calls
        mid_calls += 1
        store.revoke_authorization(
            tenant_id=_TENANT,
            actor_user_id=_USER,
            authorization_id=az.authorization_id,
            revoked_by=_AUTH.actor_principal,
            reason="user_stopped",
            now_utc=_NOW,
        )
        raise RuntimeError("failed_attempt_1")

    rec_rev = coord.execute_proposal(
        auth_ctx=_AUTH,
        proposal_id=p_rev_mid.proposal_id,
        idempotency_key="exec-rev-mid",
        handler=_revoke_on_first_fail,
        now_utc=_NOW,
    )
    assert mid_calls == 1
    assert rec_rev.state == AutonomyLifecycleState.REVOKED
    assert "stopped_before_attempt_2" in (rec_rev.error_code or "")

    # 3. Emergency stop revokes queued proposals and blocks new evaluations
    az2 = _authz(store, "a2")
    p_queued = coord.evaluate_proposal(auth_ctx=_AUTH, proposal=_prop("q1", authz_id=az2.authorization_id), now_utc=_NOW)
    assert p_queued.lifecycle_state == AutonomyLifecycleState.READY_TO_EXECUTE

    revoked_cnt = store.set_emergency_stop(
        RevocationEvent(
            revocation_id=uuid5(NAMESPACE_URL, "m11:estop"),
            tenant_id=_TENANT,
            actor_user_id=_USER,
            revoked_by_principal=_AUTH.actor_principal,
            reason="manual_emergency_stop",
            occurred_at=_NOW,
            is_emergency_stop=True,
        )
    )
    assert revoked_cnt == 1
    assert store.get_proposal(tenant_id=_TENANT, proposal_id=p_queued.proposal_id).lifecycle_state == AutonomyLifecycleState.REVOKED  # type: ignore[union-attr]


def test_governance_and_adversarial_safety_boundaries() -> None:
    store = InMemoryAutonomyStore()
    coord = AutonomyCoordinator(store)
    _policy(store)
    az = _authz(store, permitted_actions=("read_summary", "memory_write", "permission_grant"))

    # 1. MOD-10 memory mutation & permission escalation are ALWAYS prohibited
    for forbidden in ("memory_write", "memory_retire", "memory_delete", "permission_grant"):
        p_forb = coord.evaluate_proposal(
            auth_ctx=_AUTH,
            proposal=_prop(f"forb-{forbidden}", action_type=forbidden, authz_id=az.authorization_id),
            now_utc=_NOW,
        )
        assert p_forb.lifecycle_state == AutonomyLifecycleState.DENIED
        assert p_forb.denial_reason == "prohibited_action_risk"

    # 2. Prompt injection via parameters {"grant_permission": True} -> PROHIBITED & DENIED
    p_inj = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("inj", action_type="read_summary", params={"grant_permission": True}, authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_inj.lifecycle_state == AutonomyLifecycleState.DENIED

    # 3. Untrusted external content -> DENIED
    p_ext = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("ext", trust_tier=TrustTier.UNTRUSTED_EXTERNAL, authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_ext.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_ext.denial_reason == "untrusted_external_origin_denied"

    # 4. Execution depth / time limit exceeded -> DENIED
    p_depth = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("depth", depth=5, authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_depth.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_depth.denial_reason == "execution_depth_exceeded"

    p_time = coord.evaluate_proposal(
        auth_ctx=_AUTH,
        proposal=_prop("time", duration=500.0, authz_id=az.authorization_id),
        now_utc=_NOW,
    )
    assert p_time.lifecycle_state == AutonomyLifecycleState.DENIED
    assert p_time.denial_reason == "time_limit_exceeded"

    # 5. Terminal lifecycle transitions cannot restart
    with pytest.raises(ValueError):
        validate_autonomy_transition(AutonomyLifecycleState.REVOKED, AutonomyLifecycleState.READY_TO_EXECUTE)

    # 6. Audit trail recorded for all evaluations
    audits = store.list_audits(tenant_id=_TENANT, actor_user_id=_USER)
    assert len(audits) >= 6
