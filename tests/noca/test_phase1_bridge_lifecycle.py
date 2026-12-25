"""Phase 1 bridge lifecycle, HIL, crash-recovery, and 3-tier kill-switch tests.

Uses an explicit in-memory ``NocaStorePort`` test double + ``FakeNocaTransport`` for fast
protocol/lifecycle unit verification. Real PostgreSQL concurrency guarantees are tested
separately in ``test_phase1_postgres_concurrency.py`` (never claimed from in-memory/SQLite).
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    NocaAmbiguousDispatchError,
    NocaAuthorizationRequiredError,
    NocaDesktopTargetBusyError,
    NocaDesktopTargetRecord,
    NocaDesktopTargetStatus,
    NocaDisabledError,
    NocaExecutionBridge,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaHilRecord,
    NocaHilRequest,
    NocaHilRequestKind,
    NocaKillSwitchInvariantError,
    NocaProtocolClient,
    NocaRequestStatus,
    NocaResponseConflictError,
    NocaResponseTypeMismatchError,
    NocaSandboxBusyError,
    NocaSandboxRecord,
    NocaSandboxStatus,
    NocaTimeoutError,
    NocaUnsupportedCommandError,
    OrbiDispatchStatus,
    validate_kill_switch_transition,
)

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "noca_phase0"


class _InMemoryNocaStoreDouble:
    """In-memory test double for unit-testing bridge state machines (NOT a PG concurrency proof)."""

    def __init__(self) -> None:
        self.targets: dict[UUID, NocaDesktopTargetRecord] = {}
        self.sandboxes: dict[UUID, NocaSandboxRecord] = {}
        self.executions: dict[UUID, NocaExecutionRecord] = {}
        self.hil: dict[tuple[UUID, str], NocaHilRecord] = {}

    def register_desktop_target(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord:
        now = datetime.now(timezone.utc)
        rec = NocaDesktopTargetRecord(
            desktop_target_id=desktop_target_id or uuid4(),
            tenant_id=tenant_id,
            owner_user_id=owner_user_id,
            slug=slug,
            display_name=display_name,
            host_identity=host_identity.strip().lower(),
            os_kind=os_kind,
            controller_port=controller_port,
            companion_endpoint=companion_endpoint,
            status=NocaDesktopTargetStatus.ACTIVE,
            metadata=dict(metadata or {}),
            created_at=now,
            updated_at=now,
        )
        self.targets[rec.desktop_target_id] = rec
        return rec

    def get_desktop_target(self, desktop_target_id: UUID) -> NocaDesktopTargetRecord | None:
        return self.targets.get(desktop_target_id)

    def register_sandbox(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        desktop_target_id: UUID,
        sandbox_name: str,
        agent_runtime: str = "native",
        openshell_workspace: str = "default",
        noca_version_pin: str = "v0.0.2",
        openshell_version_pin: str = "v0.1.4",
        is_lite: bool = False,
        metadata: dict[str, Any] | None = None,
        sandbox_id: UUID | None = None,
    ) -> NocaSandboxRecord:
        now = datetime.now(timezone.utc)
        rec = NocaSandboxRecord(
            sandbox_id=sandbox_id or uuid4(),
            tenant_id=tenant_id,
            owner_user_id=owner_user_id,
            desktop_target_id=desktop_target_id,
            sandbox_name=sandbox_name,
            agent_runtime=agent_runtime,
            openshell_workspace=openshell_workspace,
            noca_version_pin=noca_version_pin,
            openshell_version_pin=openshell_version_pin,
            is_lite=is_lite,
            status=NocaSandboxStatus.READY,
            metadata=dict(metadata or {}),
            created_at=now,
            updated_at=now,
        )
        self.sandboxes[rec.sandbox_id] = rec
        return rec

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None:
        return self.sandboxes.get(sandbox_id)

    def _check_active_constraints(
        self, sandbox_id: UUID, desktop_target_id: UUID, *, exclude_id: UUID | None = None
    ) -> None:
        for ex in self.executions.values():
            if ex.execution_id == exclude_id or not ex.status.is_active_slot:
                continue
            if ex.sandbox_id == sandbox_id:
                raise NocaSandboxBusyError("sandbox busy")
            if ex.desktop_target_id == desktop_target_id:
                raise NocaDesktopTargetBusyError("desktop target busy")

    def create_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        authorization_ref: str,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.STARTING,
        orbi_task_id: UUID | None = None,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        execution_id: UUID | None = None,
    ) -> NocaExecutionRecord:
        if initial_status.is_active_slot:
            self._check_active_constraints(sandbox_id, desktop_target_id)
        now = datetime.now(timezone.utc)
        rec = NocaExecutionRecord(
            execution_id=execution_id or uuid4(),
            tenant_id=tenant_id,
            owner_user_id=owner_user_id,
            orbi_task_id=orbi_task_id,
            sandbox_id=sandbox_id,
            desktop_target_id=desktop_target_id,
            noca_task_id=noca_task_id,
            authorization_ref=authorization_ref,
            status=initial_status,
            noca_reported_state=None,
            noca_revision=0,
            last_event_seq=0,
            last_event_at=None,
            last_polled_at=None,
            stale_runner_suspected=False,
            kill_switch_state=KillSwitchTier.NONE,
            kill_switch_evidence={},
            claimed_by_worker_id=claimed_by_worker_id,
            lease_token=lease_token,
            lease_expires_at=lease_expires_at,
            version=1,
            final_payload=None,
            error_code=None,
            error_message=None,
            created_at=now,
            updated_at=now,
            completed_at=None,
        )
        self.executions[rec.execution_id] = rec
        return rec

    def activate_queued_execution(
        self,
        execution_id: UUID,
        *,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
    ) -> NocaExecutionRecord:
        ex = self.executions[execution_id]
        self._check_active_constraints(ex.sandbox_id, ex.desktop_target_id, exclude_id=execution_id)
        updated = replace(
            ex,
            status=NocaExecutionStatus.STARTING,
            claimed_by_worker_id=claimed_by_worker_id,
            lease_token=lease_token,
            lease_expires_at=lease_expires_at,
            version=ex.version + 1,
            updated_at=datetime.now(timezone.utc),
        )
        self.executions[execution_id] = updated
        return updated

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None:
        return self.executions.get(execution_id)

    def update_execution_state(
        self,
        execution_id: UUID,
        *,
        status: NocaExecutionStatus,
        noca_reported_state: str | None = None,
        noca_revision: int | None = None,
        last_event_seq: int | None = None,
        last_event_at: datetime | None = None,
        last_polled_at: datetime | None = None,
        stale_runner_suspected: bool | None = None,
        final_payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        completed_at: datetime | None = None,
    ) -> NocaExecutionRecord:
        ex = self.executions[execution_id]
        updated = replace(
            ex,
            status=status,
            noca_reported_state=noca_reported_state if noca_reported_state is not None else ex.noca_reported_state,
            noca_revision=max(ex.noca_revision, noca_revision) if noca_revision is not None else ex.noca_revision,
            last_event_seq=max(ex.last_event_seq, last_event_seq) if last_event_seq is not None else ex.last_event_seq,
            last_event_at=last_event_at if last_event_at is not None else ex.last_event_at,
            last_polled_at=last_polled_at if last_polled_at is not None else ex.last_polled_at,
            stale_runner_suspected=stale_runner_suspected if stale_runner_suspected is not None else ex.stale_runner_suspected,
            final_payload=final_payload if final_payload is not None else ex.final_payload,
            error_code=error_code if error_code is not None else ex.error_code,
            error_message=error_message if error_message is not None else ex.error_message,
            completed_at=completed_at if completed_at is not None else ex.completed_at,
            version=ex.version + 1,
            updated_at=datetime.now(timezone.utc),
        )
        self.executions[execution_id] = updated
        return updated

    def update_kill_switch_state(
        self,
        execution_id: UUID,
        *,
        tier: KillSwitchTier,
        evidence: dict[str, Any],
    ) -> NocaExecutionRecord:
        ex = self.executions[execution_id]
        merged = {**ex.kill_switch_evidence, **evidence}
        validate_kill_switch_transition(ex.kill_switch_state, tier, merged)
        updated = replace(
            ex,
            kill_switch_state=tier,
            kill_switch_evidence=merged,
            version=ex.version + 1,
            updated_at=datetime.now(timezone.utc),
        )
        self.executions[execution_id] = updated
        return updated

    def upsert_hil_request(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        request: NocaHilRequest,
        expires_at: datetime | None = None,
    ) -> NocaHilRecord:
        key = (execution_id, request.request_id)
        now = datetime.now(timezone.utc)
        approvals_json = [
            {"call_id": c.call_id, "tool": c.tool, "args": c.args, "step_id": c.step_id, "profile": c.profile}
            for c in request.approvals
        ]
        existing = self.hil.get(key)
        if existing is not None:
            new_orbi = existing.orbi_dispatch_status
            if request.noca_status == NocaRequestStatus.SUPERSEDED:
                new_orbi = OrbiDispatchStatus.SUPERSEDED
            elif request.noca_status == NocaRequestStatus.CONSUMED:
                new_orbi = OrbiDispatchStatus.CONSUMED_CONFIRMED
            updated = replace(
                existing,
                noca_status=request.noca_status,
                orbi_dispatch_status=new_orbi,
                dispatched_response=request.response or existing.dispatched_response,
                updated_at=now,
            )
            self.hil[key] = updated
            return updated

        default_orbi = (
            OrbiDispatchStatus.SUPERSEDED
            if request.noca_status == NocaRequestStatus.SUPERSEDED
            else OrbiDispatchStatus.CONSUMED_CONFIRMED
            if request.noca_status == NocaRequestStatus.CONSUMED
            else OrbiDispatchStatus.ANSWERED_CONFIRMED
            if request.noca_status == NocaRequestStatus.ANSWERED
            else OrbiDispatchStatus.PENDING
        )
        rec = NocaHilRecord(
            hil_record_id=uuid4(),
            execution_id=execution_id,
            tenant_id=tenant_id,
            noca_request_id=request.request_id,
            request_kind=request.request_kind,
            question=request.question,
            approvals_payload=approvals_json,
            noca_status=request.noca_status,
            orbi_dispatch_status=default_orbi,
            dispatched_response=request.response,
            idempotency_key=None,
            response_recorded_seq=None,
            response_consumed_seq=None,
            superseded_seq=None,
            expires_at=expires_at,
            created_at=now,
            updated_at=now,
        )
        self.hil[key] = rec
        return rec

    def get_hil_request(self, execution_id: UUID, noca_request_id: str) -> NocaHilRecord | None:
        return self.hil.get((execution_id, noca_request_id))

    def list_hil_requests(self, execution_id: UUID) -> tuple[NocaHilRecord, ...]:
        return tuple(v for (eid, _), v in self.hil.items() if eid == execution_id)

    def update_hil_dispatch_state(
        self,
        execution_id: UUID,
        noca_request_id: str,
        *,
        orbi_dispatch_status: OrbiDispatchStatus,
        noca_status: NocaRequestStatus | None = None,
        dispatched_response: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        response_recorded_seq: int | None = None,
        response_consumed_seq: int | None = None,
        superseded_seq: int | None = None,
    ) -> NocaHilRecord:
        rec = self.hil[(execution_id, noca_request_id)]
        updated = replace(
            rec,
            orbi_dispatch_status=orbi_dispatch_status,
            noca_status=noca_status if noca_status is not None else rec.noca_status,
            dispatched_response=dispatched_response if dispatched_response is not None else rec.dispatched_response,
            idempotency_key=idempotency_key if idempotency_key is not None else rec.idempotency_key,
            response_recorded_seq=response_recorded_seq if response_recorded_seq is not None else rec.response_recorded_seq,
            response_consumed_seq=response_consumed_seq if response_consumed_seq is not None else rec.response_consumed_seq,
            superseded_seq=superseded_seq if superseded_seq is not None else rec.superseded_seq,
            updated_at=datetime.now(timezone.utc),
        )
        self.hil[(execution_id, noca_request_id)] = updated
        return updated


def _setup_bridge(*, enabled: bool = True, stale_seconds: float = 60.0):
    store = _InMemoryNocaStoreDouble()
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)
    bridge = NocaExecutionBridge(
        store=store, client=client, enabled=enabled, stale_runner_seconds=stale_seconds
    )
    tenant_id = uuid4()
    owner_id = uuid4()
    target = store.register_desktop_target(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        slug="win-desktop-1",
        display_name="Primary Desktop",
        host_identity="win-host-01.local",
        os_kind="windows",
    )
    sbx_a = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name="sbx-alpha",
    )
    sbx_b = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name="sbx-beta",
    )
    return store, transport, client, bridge, tenant_id, owner_id, target, sbx_a, sbx_b


def test_bridge_disabled_authorization_lite_and_two_sandbox_guard() -> None:
    store, transport, _, disabled_bridge, tenant_id, owner_id, target, sbx_a, sbx_b = _setup_bridge(
        enabled=False
    )
    with pytest.raises(NocaDisabledError):
        disabled_bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=sbx_a.sandbox_id,
            noca_task_id="task-01",
            query="Open Notepad",
            authorization_ref="authz-01",
        )

    bridge = NocaExecutionBridge(store=store, client=NocaProtocolClient(transport), enabled=True)

    # Blank authorization_ref rejected before any CLI call
    with pytest.raises(NocaAuthorizationRequiredError):
        bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=sbx_a.sandbox_id,
            noca_task_id="task-01",
            query="Open Notepad",
            authorization_ref="   ",
        )
    assert transport.invocations == []

    # Lite sandbox rejected for autonomous execution
    lite_sbx = store.register_sandbox(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        desktop_target_id=target.desktop_target_id,
        sandbox_name="sbx-lite",
        is_lite=True,
    )
    with pytest.raises(NocaUnsupportedCommandError):
        bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=lite_sbx.sandbox_id,
            noca_task_id="task-lite",
            query="Open Notepad",
            authorization_ref="authz-01",
        )

    # Sandbox A starts; Sandbox B on SAME desktop target rejected before CLI dispatch
    transport.enqueue_text("Started harness task task-a1 in sandbox sbx-alpha\n")
    ex_a = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="task-a1",
        query="Open Notepad",
        authorization_ref="authz-01",
    )
    assert ex_a.status == NocaExecutionStatus.RUNNING

    with pytest.raises(NocaDesktopTargetBusyError):
        bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=sbx_b.sandbox_id,
            noca_task_id="task-b1",
            query="Open Paint",
            authorization_ref="authz-02",
        )
    # Same sandbox also rejected
    with pytest.raises(NocaSandboxBusyError):
        bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=sbx_a.sandbox_id,
            noca_task_id="task-a2",
            query="Open Calc",
            authorization_ref="authz-03",
        )
    assert len(transport.invocations) == 1


def test_bridge_hil_respond_positive_evidence_resume_and_duplicates() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, _ = _setup_bridge()
    transport.enqueue_text("Started harness task t-hil-1 in sandbox sbx-alpha\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="t-hil-1",
        query="Click checkout",
        authorization_ref="authz-start",
    )

    approval_req = {
        "id": "req-app-1",
        "kind": "input",
        "status": "pending",
        "payload": {
            "request_id": "req-app-1",
            "question": "Approve click?",
            "approvals": [
                {
                    "call_id": "c1",
                    "tool": "computer_action",
                    "args": {"state_id": "s1", "actions": []},
                    "step_id": "step-1",
                    "profile": "computer_use",
                }
            ],
        },
        "response": None,
    }
    transport.enqueue_json(
        {
            "task_id": "t-hil-1",
            "state": "awaiting_feedback",
            "status": "awaiting_input",
            "query": "Click checkout",
            "revision": 2,
            "used_requests": 1,
            "checkpoint": {"recovery_version": 1},
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [approval_req],
            "missing_artifacts": [],
        }
    )
    transport.enqueue_json(
        {
            "task_id": "t-hil-1",
            "events": [
                {"seq": 1, "kind": "created", "data": {"mode": "sequential"}},
                {"seq": 2, "kind": "request_queued", "data": {"request_id": "req-app-1", "kind": "input"}},
            ],
        }
    )
    polled = bridge.poll_execution(ex.execution_id)
    assert polled.execution.status == NocaExecutionStatus.AWAITING_FEEDBACK
    assert polled.execution.last_event_seq == 2
    assert len(polled.pending_hil_records) == 1
    assert polled.pending_hil_records[0].request_kind == NocaHilRequestKind.TOOL_APPROVAL

    # Wrong subtype (message instead of decision) rejected BEFORE CLI
    inv_before = len(transport.invocations)
    with pytest.raises(NocaResponseTypeMismatchError):
        bridge.dispatch_hil_response(
            ex.execution_id,
            "req-app-1",
            authorization_ref="approval-hmac-1",
            message="sure",
        )
    assert len(transport.invocations) == inv_before

    # Valid approval dispatch -> respond -> feedback show + events positive evidence -> explicit resume WITHOUT --query!
    transport.enqueue_text("Responded\n")
    transport.enqueue_json({**approval_req, "status": "answered", "response": {"decision": "approve"}})
    transport.enqueue_json(
        {
            "task_id": "t-hil-1",
            "events": [{"seq": 3, "kind": "response_recorded", "data": {"request_id": "req-app-1"}}],
        }
    )
    transport.enqueue_text("Started harness task t-hil-1 in sandbox sbx-alpha\n")

    hil_rec, exec_after = bridge.dispatch_hil_response(
        ex.execution_id,
        "req-app-1",
        authorization_ref="approval-hmac-1",
        decision="approve",
        idempotency_key="idem-001",
    )
    assert hil_rec.orbi_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED
    assert hil_rec.response_recorded_seq == 3
    assert exec_after.status == NocaExecutionStatus.RUNNING
    # Last CLI call MUST be resume without --query
    assert transport.invocations[-1].argv == ("noca", "task", "start", "sbx-alpha", "--task-id", "t-hil-1")

    # Conflicting duplicate response rejected immediately
    with pytest.raises(NocaResponseConflictError):
        bridge.dispatch_hil_response(
            ex.execution_id,
            "req-app-1",
            authorization_ref="approval-hmac-2",
            decision="deny",
        )

    # Identical duplicate response is idempotent (re-triggers resume without re-sending respond)
    transport.enqueue_text("Started harness task t-hil-1 in sandbox sbx-alpha\n")
    hil_dup, _ = bridge.dispatch_hil_response(
        ex.execution_id,
        "req-app-1",
        authorization_ref="approval-hmac-1",
        decision="approve",
    )
    assert hil_dup.orbi_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED
    assert transport.invocations[-1].argv == ("noca", "task", "start", "sbx-alpha", "--task-id", "t-hil-1")


def test_bridge_ambiguous_dispatch_reconciliation_and_no_exit_code_blind_trust() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, _ = _setup_bridge()
    transport.enqueue_text("Started harness task t-amb-1 in sandbox sbx-alpha\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="t-amb-1",
        query="Clarify shoe size",
        authorization_ref="authz-start",
    )
    clarify_req = {
        "id": "req-c1",
        "kind": "input",
        "status": "pending",
        "payload": {"request_id": "req-c1", "question": "Size?", "approvals": []},
        "response": None,
    }
    store.upsert_hil_request(
        execution_id=ex.execution_id,
        tenant_id=tenant_id,
        request=NocaProtocolClient(transport).show_feedback("sbx-alpha", "t-amb-1", "req-c1")
        if False
        else __import__("orbi.modules.mod19_noca.protocol", fromlist=["parse_hil_request"]).parse_hil_request(clarify_req),
    )

    # Timeout during respond, BUT positive evidence shows NOCA persisted it -> bridge recovers and resumes!
    transport.enqueue(NocaTimeoutError("timed out", timeout_seconds=30.0))
    transport.enqueue_json({**clarify_req, "status": "answered", "response": {"answer": "UK 9"}})
    transport.enqueue_json(
        {"task_id": "t-amb-1", "events": [{"seq": 7, "kind": "response_recorded", "data": {"request_id": "req-c1"}}]}
    )
    transport.enqueue_text("Started harness task t-amb-1 in sandbox sbx-alpha\n")

    hil_rec, exec_rec = bridge.dispatch_hil_response(
        ex.execution_id,
        "req-c1",
        authorization_ref="authz-user",
        message="UK 9",
    )
    assert hil_rec.orbi_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED
    assert exec_rec.status == NocaExecutionStatus.RUNNING

    # Exit 0 from respond WITHOUT positive persistence evidence MUST fail closed!
    clarify_req2 = {
        "id": "req-c2",
        "kind": "input",
        "status": "pending",
        "payload": {"request_id": "req-c2", "question": "Color?", "approvals": []},
        "response": None,
    }
    store.upsert_hil_request(
        execution_id=ex.execution_id,
        tenant_id=tenant_id,
        request=__import__("orbi.modules.mod19_noca.protocol", fromlist=["parse_hil_request"]).parse_hil_request(clarify_req2),
    )
    transport.enqueue_text("Responded\n")
    transport.enqueue_json(clarify_req2)  # Still pending!
    transport.enqueue_json({"task_id": "t-amb-1", "events": []})
    with pytest.raises(NocaAmbiguousDispatchError):
        bridge.dispatch_hil_response(
            ex.execution_id,
            "req-c2",
            authorization_ref="authz-user",
            message="Black",
        )


def test_bridge_expired_hil_preserves_paused_task_and_never_denies() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, _ = _setup_bridge()
    transport.enqueue_text("Started harness task t-exp-1 in sandbox sbx-alpha\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="t-exp-1",
        query="Approve transfer",
        authorization_ref="authz-start",
    )
    req = __import__("orbi.modules.mod19_noca.protocol", fromlist=["parse_hil_request"]).parse_hil_request(
        {
            "id": "req-exp-1",
            "kind": "input",
            "status": "pending",
            "payload": {
                "request_id": "req-exp-1",
                "question": "Approve click?",
                "approvals": [{"call_id": "c1", "tool": "computer_action", "args": {}, "step_id": "s1", "profile": "computer_use"}],
            },
        }
    )
    store.upsert_hil_request(execution_id=ex.execution_id, tenant_id=tenant_id, request=req)

    inv_before = len(transport.invocations)
    hil_exp, exec_exp = bridge.handle_expired_hil_interaction(ex.execution_id, "req-exp-1")
    assert hil_exp.orbi_dispatch_status == OrbiDispatchStatus.EXPIRED_ESCALATED
    assert hil_exp.noca_status == NocaRequestStatus.PENDING
    assert exec_exp.status == NocaExecutionStatus.AWAITING_FEEDBACK
    # CRITICAL ADR-015 §4 invariant: ZERO CLI calls (never --decision deny)
    assert len(transport.invocations) == inv_before


def test_bridge_stale_runner_detection_drift_and_crash_recovery() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, _ = _setup_bridge(stale_seconds=60.0)
    transport.enqueue_text("Started harness task p0-crashed-01 in sandbox sbx-alpha\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="p0-crashed-01",
        query="Disposable crashed task",
        authorization_ref="authz-start",
    )

    # Replay real Phase 0 P0-05 dead-runner fixture: NOCA still reports status=='running'!
    f5 = json.loads((FIXTURES_DIR / "p0_05_crash_recovery.json").read_text(encoding="utf-8"))
    transport.enqueue_probe(f5["empirical_probes"]["status_crashed_before_runner_reclaim"])
    transport.enqueue_json({"task_id": "p0-crashed-01", "events": []})

    future_now = (ex.last_event_at or ex.created_at) + timedelta(seconds=125)
    poll = bridge.poll_execution(ex.execution_id, now=future_now)
    assert poll.status.state.value == "running"
    assert poll.stale_assessment.stale_suspected is True
    assert poll.execution.stale_runner_suspected is True

    # Crash reconciliation probes resume -> NOCA emits recovery-<uuid> + require_reapproval=True
    transport.enqueue_probe(f5["empirical_probes"]["status_crashed_before_runner_reclaim"])
    transport.enqueue_json({"task_id": "p0-crashed-01", "events": []})
    transport.enqueue_text("Started harness task p0-crashed-01 in sandbox sbx-alpha\n")
    transport.enqueue_json(
        {
            "task_id": "p0-crashed-01",
            "state": "awaiting_feedback",
            "status": "awaiting_input",
            "query": "Disposable crashed task",
            "revision": 4,
            "used_requests": 1,
            "checkpoint": {"recovery_version": 1, "require_reapproval": True, "approve_tools": False},
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [
                {
                    "id": "recovery-abc123",
                    "kind": "input",
                    "status": "pending",
                    "payload": {
                        "request_id": "recovery-abc123",
                        "question": "Recovery required (interrupted_execution). Inspect target.",
                    },
                    "response": None,
                }
            ],
            "missing_artifacts": [],
        }
    )
    transport.enqueue_json(
        {
            "task_id": "p0-crashed-01",
            "events": [
                {"seq": 5, "kind": "interrupted", "data": {"reason": "runner_lost"}},
                {"seq": 6, "kind": "request_queued", "data": {"request_id": "recovery-abc123", "kind": "input"}},
            ],
        }
    )

    rec = bridge.reconcile_interrupted_or_stale(
        ex.execution_id,
        authorization_ref="authz-recover",
        probe_resume=True,
        now=future_now,
    )
    assert rec.recovery_required is True
    assert rec.execution.status == NocaExecutionStatus.RECOVERY_REQUIRED
    assert rec.pending_hil_records[0].request_kind == NocaHilRequestKind.RECOVERY
    assert rec.pending_hil_records[0].noca_request_id == "recovery-abc123"


def test_bridge_three_tier_kill_switch_invariants() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, _ = _setup_bridge()
    transport.enqueue_text("Started harness task t-stop-1 in sandbox sbx-alpha\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_a.sandbox_id,
        noca_task_id="t-stop-1",
        query="Run task",
        authorization_ref="authz-start",
    )

    # Cannot jump directly to DESKTOP_INPUT_HALT_VERIFIED without Tier 2 controller verification
    with pytest.raises(NocaKillSwitchInvariantError):
        bridge.request_kill_switch_stop(
            ex.execution_id,
            authorization_ref="authz-stop",
            independent_host_halt_proof={"verified": True, "source": "mod14-companion"},
        )

    # Tier 1 ONLY: NOCA_TASK_STOP_CONFIRMED does NOT claim desktop isolation!
    transport.enqueue_text("Stopped\n")
    transport.enqueue_json(
        {
            "task_id": "t-stop-1",
            "state": "stopped",
            "status": "stopped",
            "query": "Run task",
            "revision": 3,
            "used_requests": 1,
            "checkpoint": None,
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [],
            "missing_artifacts": [],
        }
    )
    r1 = bridge.request_kill_switch_stop(ex.execution_id, authorization_ref="authz-stop")
    assert r1.tier == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED
    assert r1.desktop_isolation_verified is False
    assert r1.warning is not None

    # Tier 2: Controllers confirmed stopped -> CONTROLLER_ACTIVITY_DRAINED (still not Tier 3!)
    stopped_services = {
        "state": "stopped",
        "platform": "windows",
        "services": [
            {"name": "computer", "port": 8000, "process_id": 0, "listening": False, "owned": False, "live": False, "ready": False},
            {"name": "browser", "port": 8001, "process_id": 0, "listening": False, "owned": False, "live": False, "ready": False},
            {"name": "terminal", "port": 8002, "process_id": 0, "listening": False, "owned": False, "live": False, "ready": False},
        ],
    }
    transport.enqueue_json(stopped_services)
    r2 = bridge.request_kill_switch_stop(
        ex.execution_id,
        authorization_ref="authz-stop",
        vm_name_for_controller_check="win-vm-1",
    )
    assert r2.tier == KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED
    assert r2.desktop_isolation_verified is False

    # Tier 3: Independent host proof after Tier 2 -> DESKTOP_INPUT_HALT_VERIFIED
    r3 = bridge.request_kill_switch_stop(
        ex.execution_id,
        authorization_ref="authz-stop",
        independent_host_halt_proof={"verified": True, "source": "mod14-kill-switch-engaged"},
    )
    assert r3.tier == KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED
    assert r3.desktop_isolation_verified is True
    assert r3.warning is None


def test_bridge_target_drift_renewal_and_at_rest_hil_preservation_and_start_failure_cleanup() -> None:
    store, transport, _, bridge, tenant_id, owner_id, _, sbx_a, sbx_b = _setup_bridge()

    # 1. Start failure transitions execution to FAILED and releases both concurrency slots!
    transport.enqueue(NocaTimeoutError("launch timeout", timeout_seconds=30.0))
    with pytest.raises(NocaTimeoutError):
        bridge.start_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_id,
            sandbox_id=sbx_a.sandbox_id,
            noca_task_id="t-fail-start",
            query="Open app",
            authorization_ref="authz-fail",
        )
    # Sandbox B on the same desktop target can now start cleanly!
    transport.enqueue_text("Started harness task t-drift-1 in sandbox sbx-beta\n")
    ex = bridge.start_execution(
        tenant_id=tenant_id,
        owner_user_id=owner_id,
        sandbox_id=sbx_b.sandbox_id,
        noca_task_id="t-drift-1",
        query="Click confirm",
        authorization_ref="authz-drift",
    )

    # 2. Target drift: old request superseded + new pending TOOL_APPROVAL minted
    transport.enqueue_json(
        {
            "task_id": "t-drift-1",
            "state": "awaiting_feedback",
            "status": "awaiting_input",
            "query": "Click confirm",
            "revision": 5,
            "used_requests": 2,
            "checkpoint": {"recovery_version": 1},
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [
                {
                    "id": "req-old",
                    "kind": "input",
                    "status": "superseded",
                    "payload": {
                        "request_id": "req-old",
                        "question": "Approve click?",
                        "approvals": [{"call_id": "c1", "tool": "computer_action", "args": {}, "step_id": "s1", "profile": "computer_use"}],
                    },
                    "response": {"decision": "approve"},
                },
                {
                    "id": "req-new",
                    "kind": "input",
                    "status": "pending",
                    "payload": {
                        "request_id": "req-new",
                        "question": "Approve click?",
                        "approvals": [{"call_id": "c1", "tool": "computer_action", "args": {}, "step_id": "s1", "profile": "computer_use"}],
                    },
                    "response": None,
                },
            ],
            "missing_artifacts": [],
        }
    )
    transport.enqueue_json(
        {
            "task_id": "t-drift-1",
            "events": [
                {"seq": 4, "kind": "request_superseded", "data": {"request_id": "req-old"}},
                {"seq": 5, "kind": "request_queued", "data": {"request_id": "req-new", "kind": "input"}},
                {"seq": 6, "kind": "progress", "data": {"status": "awaiting_input", "reason": "approval_target_changed"}},
            ],
        }
    )
    drift_poll = bridge.poll_execution(ex.execution_id)
    assert drift_poll.drift_detected is True
    assert drift_poll.superseded_request_ids == ("req-old",)
    assert [r.noca_request_id for r in drift_poll.pending_hil_records] == ["req-new"]
    old_hil = store.get_hil_request(ex.execution_id, "req-old")
    assert old_hil is not None and old_hil.orbi_dispatch_status == OrbiDispatchStatus.SUPERSEDED

    # 3. Crash reconciliation on at-rest awaiting_feedback preserves req-new WITHOUT calling resume or cancel
    inv_before = len(transport.invocations)
    transport.enqueue_json(
        {
            "task_id": "t-drift-1",
            "state": "awaiting_feedback",
            "status": "awaiting_input",
            "query": "Click confirm",
            "revision": 5,
            "used_requests": 2,
            "checkpoint": {"recovery_version": 1},
            "plan": [],
            "final": None,
            "steps": [],
            "requests": [
                {
                    "id": "req-new",
                    "kind": "input",
                    "status": "pending",
                    "payload": {
                        "request_id": "req-new",
                        "question": "Approve click?",
                        "approvals": [{"call_id": "c1", "tool": "computer_action", "args": {}, "step_id": "s1", "profile": "computer_use"}],
                    },
                    "response": None,
                }
            ],
            "missing_artifacts": [],
        }
    )
    transport.enqueue_json({"task_id": "t-drift-1", "events": []})
    reconciled = bridge.reconcile_interrupted_or_stale(
        ex.execution_id, authorization_ref="authz-reconcile", probe_resume=True
    )
    assert [r.noca_request_id for r in reconciled.pending_hil_records] == ["req-new"]
    # Only status + events were called (2 calls), NO resume or stop!
    assert len(transport.invocations) == inv_before + 2
