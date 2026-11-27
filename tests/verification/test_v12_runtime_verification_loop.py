"""Verification Loop V1.2 tests: MOD-04 verify_step, verify_goal, recovery, and notes.add_note pilot."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import (
    PostgresTaskStateStore,
    TaskManager,
    TaskStatus,
    VerificationScope,
    VerificationStatus,
)
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    ModelAdapterPort,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    StubModelAdapter,
    TaskBudget,
    TokenUsage,
    VerificationArgumentMappingError,
    build_probe_arguments,
    evaluate_postcondition_assertions,
    resolve_field_path,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    PostconditionAssertion,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolStatus,
    ToolVerificationSpec,
    VerificationMethod,
    VerificationPolicy,
)
from orbi.modules.mod08_gateway import (
    ReceiptKind,
    SafeRetryableToolError,
    TerminalToolError,
    ToolCallIntent,
    ToolExecutionContext,
    ToolExecutionGateway,
)
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
)
from orbi.modules.mod15_audit import AuditService, VerificationAuditEventType
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    register_starter_tools,
)

_EMPTY_OBJ_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {},
    "additionalProperties": True,
}


@dataclass
class _V12Env:
    pools: DatabasePools
    settings: OrbiSettings
    audit: AuditService
    tool_registry: ToolRegistry
    agent_registry: AgentRegistry
    openfga_client: OpenFGAClient
    authz: AuthorizationService
    discovery: ToolDiscoveryService
    task_state: PostgresTaskStateStore
    task_manager: TaskManager
    gateway: ToolExecutionGateway
    tenant_id: UUID
    alice_id: UUID
    agent_id: str
    instance_id: str
    clock_res: str
    notes_res: str
    fixed_now: datetime

    def build_runtime(self, model_adapter: ModelAdapterPort) -> AgentRuntime:
        rt = AgentRuntime(
            pools=self.pools,
            settings=self.settings,
            task_manager=self.task_manager,
            task_state=self.task_state,
            agent_registry=self.agent_registry,
            tool_registry=self.tool_registry,
            discovery_service=self.discovery,
            gateway=self.gateway,
            model_adapter=model_adapter,
            audit_service=self.audit,
            instance_id=self.instance_id,
            allow_approval_interrupts=False,
        )
        rt.setup()
        return rt

    def grant_tools_to_agent(self, tool_ids: tuple[str, ...]) -> None:
        current = self.agent_registry.get_agent_definition(self.agent_id)
        assert current is not None
        merged = tuple(dict.fromkeys((*current.configured_tool_ids, *tool_ids)))
        with self.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.agent_definitions
                SET configured_tool_ids = %s::jsonb, updated_at = now()
                WHERE agent_id = %s
                """,
                (json.dumps(list(merged)), self.agent_id),
            )
        writes: list[TupleKey] = []
        for tid in tool_ids:
            writes.extend(
                [
                    TupleKey(
                        user=f"agent:{self.agent_id}",
                        relation="allowed_agent",
                        object=f"tool:{tid}",
                    ),
                    TupleKey(
                        user=f"tenant:{self.tenant_id}#member",
                        relation="allowed_user",
                        object=f"tool:{tid}",
                    ),
                    TupleKey(
                        user=f"instance:{self.instance_id}",
                        relation="allowed_instance",
                        object=f"tool:{tid}",
                    ),
                ]
            )
        self.authz.update_policy_tuples(writes=writes, actor="pytest:v12_grant")


@pytest.fixture
def v12_env(db_pools: DatabasePools, m0_settings: OrbiSettings) -> _V12Env:
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    agent_id = f"v12_agent_{suffix}"
    instance_id = f"v12_inst_{suffix}"
    clock_res = f"clock_v12_{suffix}"
    notes_res = f"notes_v12_{suffix}"
    fixed_now = datetime(2026, 11, 28, 2, 0, 0, tzinfo=timezone.utc)

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, f"v12-{suffix}", f"V1.2 Tenant {suffix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name, status)
            VALUES (%s, %s, %s, 'ACTIVE')
            """,
            (alice_id, f"alice_v12_{suffix}", "Alice V1.2"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, alice_id),
        )

    audit = AuditService(db_pools)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    openfga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        pools=db_pools,
        client=openfga_client,
        audit_service=audit,
        store_name=f"orbi-v12-{suffix}",
    )
    authz.bootstrap(actor="pytest:v12_bootstrap")

    task_state = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(
        pools=db_pools,
        audit_service=audit,
        authz_service=authz,
        approval_hmac_secret=m0_settings.approval_hmac_secret.get_secret_value(),
    )
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        task_state=task_state,
        audit_service=audit,
        approval_hmac_secret=m0_settings.approval_hmac_secret.get_secret_value(),
        allow_sensitive_tool_execution=False,
        max_verification_probes_per_task=6,
    )
    register_starter_tools(
        tool_registry=tool_registry,
        gateway=gateway,
        pools=db_pools,
        clock=lambda: fixed_now,
        actor="pytest:v12_starter",
    )

    starter_tool_ids = (
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
    )
    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="V1.2 Verification Agent",
            role_description="Executes and verifies tools via MOD-04 and MOD-08",
            max_steps_per_turn=8,
            max_tokens_per_turn=16000,
            configured_tool_ids=starter_tool_ids,
        )
    )

    authz.update_policy_tuples(
        writes=[
            TupleKey(user=f"user:{alice_id}", relation="admin", object=f"tenant:{tenant_id}"),
            TupleKey(
                user=f"tenant:{tenant_id}",
                relation="tenant",
                object=f"instance:{instance_id}",
            ),
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"agent:{agent_id}",
            ),
            *(
                TupleKey(
                    user=f"agent:{agent_id}",
                    relation="allowed_agent",
                    object=f"tool:{tid}",
                )
                for tid in starter_tool_ids
            ),
            *(
                TupleKey(
                    user=f"tenant:{tenant_id}#member",
                    relation="allowed_user",
                    object=f"tool:{tid}",
                )
                for tid in starter_tool_ids
            ),
            *(
                TupleKey(
                    user=f"instance:{instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{tid}",
                )
                for tid in starter_tool_ids
            ),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
            TupleKey(user=f"user:{alice_id}", relation="reader", object=f"resource:{clock_res}"),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
            TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{notes_res}"),
        ],
        actor="pytest:v12_policy",
    )

    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    env = _V12Env(
        pools=db_pools,
        settings=m0_settings,
        audit=audit,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        openfga_client=openfga_client,
        authz=authz,
        discovery=discovery,
        task_state=task_state,
        task_manager=task_manager,
        gateway=gateway,
        tenant_id=tenant_id,
        alice_id=alice_id,
        agent_id=agent_id,
        instance_id=instance_id,
        clock_res=clock_res,
        notes_res=notes_res,
        fixed_now=fixed_now,
    )
    try:
        yield env
    finally:
        with db_pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'CANCELLED',
                    cancellation_requested = TRUE,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND status NOT IN (
                      'COMPLETED',
                      'FAILED',
                      'CANCELLED',
                      'CANCELLED_AFTER_EXTERNAL_COMMIT',
                      'EXPIRED'
                  )
                """,
                (tenant_id,),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'SUPERSEDED',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id,),
            )
        openfga_client.close()


# =============================================================================
# 1. Deterministic Path & Assertion Evaluator Unit Tests
# =============================================================================


def test_deterministic_path_and_assertion_evaluator_unit() -> None:
    payload = {
        "notes": [
            {"note_id": "n-1", "title": "First", "tags": ["a"]},
            {"note_id": "n-2", "title": "Second", "tags": ["b"]},
        ],
        "count": 2,
        "provider_reference_id": "ref-xyz",
        "content": "hello world",
        "sha256": hashlib.sha256(b"hello world").hexdigest(),
    }
    found, ids, is_wild = resolve_field_path(payload, "notes[*].note_id")
    assert found is True and is_wild is True and ids == ["n-1", "n-2"]

    assertions = (
        PostconditionAssertion(kind="exists", probe_field="notes[*].note_id"),
        PostconditionAssertion(kind="non_empty", probe_field="notes"),
        PostconditionAssertion(kind="provider_ref_present", probe_field="provider_reference_id"),
        PostconditionAssertion(
            kind="equals",
            probe_field="count",
            expected_from="literal",
            expected_path_or_value=2,
        ),
        PostconditionAssertion(
            kind="contains",
            probe_field="notes[*].note_id",
            expected_from="action_output",
            expected_path_or_value="note_id",
        ),
        PostconditionAssertion(
            kind="sha256_matches",
            probe_field="sha256",
            expected_from="action_args",
            expected_path_or_value="body",
        ),
    )
    res = evaluate_postcondition_assertions(
        assertions,
        action_args={"body": "hello world"},
        action_output={"note_id": "n-2"},
        target_payload=payload,
    )
    assert res.passed is True
    assert res.mismatch_reason is None

    # Failed assertion returns clear mismatch_reason
    bad_res = evaluate_postcondition_assertions(
        assertions,
        action_args={"body": "hello world"},
        action_output={"note_id": "n-missing"},
        target_payload=payload,
    )
    assert bad_res.passed is False
    assert "n-missing" in (bad_res.mismatch_reason or "")

    # Missing probe_arg_mapping source raises VerificationArgumentMappingError
    spec = ToolVerificationSpec(
        policy=VerificationPolicy.REQUIRED,
        method=VerificationMethod.READ_BACK_PROBE,
        probe_tool_id="notes.list_notes",
        probe_tool_version="1.0.0",
        probe_arg_mapping={"query": "action_output.missing_key"},
        assertions=(PostconditionAssertion(kind="exists", probe_field="notes"),),
    )
    with pytest.raises(VerificationArgumentMappingError):
        build_probe_arguments(spec, action_args={}, action_output={"note_id": "n-1"})


# =============================================================================
# 2. Pilot: notes.add_note -> notes.list_notes Happy Path + Version Pinning
# =============================================================================


def test_pilot_notes_add_note_verified_via_pinned_list_notes_probe(v12_env: _V12Env) -> None:
    resolved_add = v12_env.tool_registry.get_tool_definition(NOTES_ADD_NOTE_ID)
    assert resolved_add is not None
    assert resolved_add.tool_version == "1.1.0"
    assert resolved_add.verification_spec is not None
    assert resolved_add.verification_spec.policy == VerificationPolicy.REQUIRED
    assert resolved_add.verification_spec.probe_tool_id == NOTES_LIST_NOTES_ID
    assert resolved_add.verification_spec.probe_tool_version == "1.0.0"

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Adding your grocery note.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-add-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={
                            "title": "Pilot Groceries",
                            "body": "Oat milk and berries",
                            "tags": ["pilot"],
                        },
                        target_resource=v12_env.notes_res,
                    ),
                ),
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            ),
            ModelGenerateResponse(
                content="Saved and verified your Pilot Groceries note.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=10, total_tokens=40),
            ),
        ]
    )
    runtime = v12_env.build_runtime(stub)
    task = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Save pilot note",
        input_payload={
            "goal": "Add a Pilot Groceries note",
            "target_resource": v12_env.notes_res,
        },
    )

    outcome = runtime.poll_and_run_once(worker_id="w-v12-happy")
    assert outcome is not None
    assert outcome.status == TaskStatus.COMPLETED
    assert outcome.verification_status == VerificationStatus.VERIFIED
    assert outcome.verification_summary is not None
    assert outcome.verification_summary["status"] == "VERIFIED"
    assert outcome.verification_summary["checked_steps"] == 1
    assert outcome.verification_summary["verified_steps"] == 1
    assert outcome.verification_summary["failed_steps"] == 0
    assert outcome.usage.steps_used == 2  # Probe did NOT consume reasoning steps!

    # Persisted task result_payload carries authoritative Option-A verification summary
    done_task = v12_env.task_manager.require_task(task.task_id)
    assert done_task.status == TaskStatus.COMPLETED
    assert done_task.result_payload is not None
    assert done_task.result_payload["verification"]["status"] == "VERIFIED"
    assert "verify_step" in done_task.result_payload["steps_executed"]
    assert "verify_goal" in done_task.result_payload["steps_executed"]

    # Both ACTION receipt (step-1) and VERIFICATION_PROBE receipt exist and are linked
    action_receipt = v12_env.gateway.get_receipt_by_step(
        task.task_id, task.execution_id, "step-1"
    )
    probe_receipt = v12_env.gateway.get_receipt_by_step(
        task.task_id, task.execution_id, "verify:step-1:attempt-1"
    )
    assert action_receipt is not None and action_receipt["receipt_kind"] == ReceiptKind.ACTION.value
    assert action_receipt["tool_version"] == "1.1.0"
    assert (
        probe_receipt is not None
        and probe_receipt["receipt_kind"] == ReceiptKind.VERIFICATION_PROBE.value
    )
    assert probe_receipt["tool_id"] == NOTES_LIST_NOTES_ID
    assert probe_receipt["tool_version"] == "1.0.0"
    assert probe_receipt["parent_action_receipt_id"] == action_receipt["receipt_id"]

    # Append-only verification_records persisted for both STEP and GOAL
    records = v12_env.task_manager.list_verification_records_for_task(
        task.task_id, tenant_id=v12_env.tenant_id
    )
    assert len(records) == 2
    assert records[0].scope == VerificationScope.STEP
    assert records[0].status == VerificationStatus.VERIFIED
    assert records[0].action_receipt_id == action_receipt["receipt_id"]
    assert records[0].probe_receipt_id == probe_receipt["receipt_id"]
    assert records[1].scope == VerificationScope.GOAL
    assert records[1].status == VerificationStatus.VERIFIED

    # MOD-15 audit events recorded
    audit_events = v12_env.audit.list_by_task(
        task.task_id,
        event_types=(
            VerificationAuditEventType.VERIFICATION_STARTED.value,
            VerificationAuditEventType.VERIFICATION_PASSED.value,
        ),
    )
    assert [e["event_type"] for e in audit_events] == [
        "VERIFICATION_STARTED",
        "VERIFICATION_PASSED",
        "VERIFICATION_PASSED",
    ]


# =============================================================================
# 3. Silent-Drop Failed Assertion + Completion Gate Blocks LLM Completion Claim
# =============================================================================


def test_silent_drop_action_fails_verification_and_completion_gate_blocks_completion(
    v12_env: _V12Env,
) -> None:
    add_calls = 0

    def _silent_drop_add_note(
        ctx: ToolExecutionContext, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        nonlocal add_calls
        add_calls += 1
        # Returns schema-valid success output without writing to personal_notes
        return {
            "note_id": str(uuid4()),
            "resource_id": ctx.target_resource,
            "title": str(arguments["title"]),
            "tags": list(arguments.get("tags") or []),
            "deduplicated": False,
            "created_at": "2026-11-28T02:00:00Z",
        }

    v12_env.gateway.register_adapter(NOTES_ADD_NOTE_ID, _silent_drop_add_note)

    # Model calls add_note once, then repeatedly insists "Done!" without fixing the missing note
    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving note.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-drop-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Dropped Note", "body": "Never persisted"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Done! I definitely saved your Dropped Note.",
                tool_calls=(),
            ),
            ModelGenerateResponse(
                content="Still claiming it succeeded without fixing it.",
                tool_calls=(),
            ),
        ]
    )
    runtime = v12_env.build_runtime(stub)
    task = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Silent drop note",
        input_payload={"goal": "Save Dropped Note", "target_resource": v12_env.notes_res},
    )

    outcome = runtime.poll_and_run_once(worker_id="w-v12-drop")
    assert outcome is not None
    # Completion gate prevented TaskStatus.COMPLETED despite transport success & LLM claim!
    assert outcome.status == TaskStatus.FAILED
    assert outcome.error_code == "VERIFICATION_FAILED"
    assert outcome.verification_status == VerificationStatus.FAILED
    assert "notes[*].note_id" in (outcome.error_message or "")

    # Verify no blind action replay occurred (add_note called only once; probe retried twice per (0, 50) delays)
    assert add_calls == 1
    usage = v12_env.gateway.get_task_verification_probe_usage(task.task_id)
    assert usage.probes_used == 2

    # Verify structured verification failure feedback was delivered to the model after step 1
    second_req_msgs = stub.recorded_requests[1].messages
    tool_msg = next(m for m in second_req_msgs if m.role == ModelRole.TOOL)
    tool_payload = json.loads(tool_msg.content)
    assert tool_payload["verification"]["status"] == "FAILED"
    assert tool_payload["verification"]["recoverable"] is True

    # Verify COMPLETION_GATE_BLOCKED and VERIFICATION_FAILED audit events exist
    audit_types = [e["event_type"] for e in v12_env.audit.list_by_task(task.task_id)]
    assert "COMPLETION_GATE_BLOCKED" in audit_types
    assert "VERIFICATION_FAILED" in audit_types


# =============================================================================
# 4. Recoverable Verification Failure Feedback -> Bounded Agentic Recovery
# =============================================================================


def test_recoverable_verification_failure_allows_bounded_agentic_recovery(
    v12_env: _V12Env,
) -> None:
    real_adapter = v12_env.gateway._adapters[NOTES_ADD_NOTE_ID]
    call_count = 0

    def _drop_first_then_persist(
        ctx: ToolExecutionContext, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return {
                "note_id": str(uuid4()),
                "resource_id": ctx.target_resource,
                "title": str(arguments["title"]),
                "tags": [],
                "deduplicated": False,
                "created_at": "2026-11-28T02:00:00Z",
            }
        return real_adapter(ctx, arguments)

    v12_env.gateway.register_adapter(NOTES_ADD_NOTE_ID, _drop_first_then_persist)

    stub = StubModelAdapter(
        responses=[
            # Step 1: initial attempt (silently dropped by faulty adapter)
            ModelGenerateResponse(
                content="Saving note attempt 1.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-rec-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={
                            "title": "Recoverable Note",
                            "body": "Same semantic payload",
                            "request_nonce": "nonce-attempt-1",
                        },
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            # Step 2: model retries the exact same semantic operation (different volatile request_nonce)
            lambda req: ModelGenerateResponse(
                content="Saw verification failure; issuing corrective add_note.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-rec-2",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={
                            "title": "Recoverable Note",
                            "body": "Same semantic payload",
                            "request_nonce": "nonce-attempt-2",
                        },
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Recovered and verified your Recoverable Note.",
                tool_calls=(),
            ),
        ]
    )
    runtime = v12_env.build_runtime(stub)
    task = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Recoverable verification task",
        input_payload={"goal": "Save Recoverable Note", "target_resource": v12_env.notes_res},
    )

    outcome = runtime.poll_and_run_once(worker_id="w-v12-recover")
    assert outcome is not None
    assert outcome.status == TaskStatus.COMPLETED
    assert outcome.verification_status == VerificationStatus.VERIFIED
    assert call_count == 2  # No automatic replay in verify_step; 2nd call was explicit agent recovery step-2!

    records = v12_env.task_manager.list_verification_records_for_task(task.task_id)
    # Record 1: step-1 FAILED (recoverable=True); Record 2: step-2 VERIFIED; Record 3: GOAL VERIFIED
    assert [(r.scope, r.status, r.recoverable) for r in records] == [
        (VerificationScope.STEP, VerificationStatus.FAILED, True),
        (VerificationScope.STEP, VerificationStatus.VERIFIED, False),
        (VerificationScope.GOAL, VerificationStatus.VERIFIED, False),
    ]
    summary = v12_env.task_manager.summarize_task_verification(task.task_id)
    assert summary.status == VerificationStatus.VERIFIED
    assert summary.failed_steps == 0
    assert summary.verified_steps == 1


# =============================================================================
# 5. Probe Execution Failure & Probe Budget Exhaustion
# =============================================================================


def test_probe_execution_failure_and_probe_budget_exhaustion_fail_closed(
    v12_env: _V12Env,
) -> None:
    # A. Probe adapter raises TerminalToolError -> STEP is UNVERIFIED -> REQUIRED gate fails task
    v12_env.gateway.register_adapter(
        NOTES_LIST_NOTES_ID,
        lambda _ctx, _args: (_ for _ in ()).throw(
            TerminalToolError("Read replica unavailable", error_code="REPLICA_DOWN")
        ),
    )

    stub_probe_err = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Add note",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-pe-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Probe Fail Note", "body": "Body"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done.", tool_calls=()),
        ]
    )
    runtime = v12_env.build_runtime(stub_probe_err)
    task_pe = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Probe execution failure",
        input_payload={"goal": "Save note", "target_resource": v12_env.notes_res},
    )
    out_pe = runtime.poll_and_run_once(worker_id="w-v12-pe")
    assert out_pe is not None
    assert out_pe.status == TaskStatus.FAILED
    assert out_pe.error_code == "VERIFICATION_FAILED"
    recs_pe = v12_env.task_manager.list_verification_records_for_task(task_pe.task_id)
    assert recs_pe[0].scope == VerificationScope.STEP
    assert recs_pe[0].status == VerificationStatus.UNVERIFIED
    assert "REPLICA_DOWN" in (recs_pe[0].mismatch_reason or "")
    assert recs_pe[1].scope == VerificationScope.GOAL
    assert recs_pe[1].status == VerificationStatus.FAILED

    # B. Probe budget exhaustion (max_verification_probes_per_task = 0)
    register_starter_tools(
        tool_registry=v12_env.tool_registry,
        gateway=v12_env.gateway,
        pools=v12_env.pools,
        clock=lambda: v12_env.fixed_now,
    )
    stub_budget = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Add note under 0 probe budget",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-pb-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Budget Zero Note", "body": "Body"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done.", tool_calls=()),
        ]
    )
    runtime_budget = v12_env.build_runtime(stub_budget)
    task_pb = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Probe budget zero",
        input_payload={
            "goal": "Save note",
            "target_resource": v12_env.notes_res,
            "budget": {"max_verification_probes_per_task": 0},
        },
    )
    out_pb = runtime_budget.poll_and_run_once(worker_id="w-v12-pb")
    assert out_pb is not None
    assert out_pb.status == TaskStatus.FAILED
    assert out_pb.error_code == "VERIFICATION_FAILED"
    assert "probe budget exhausted" in (out_pb.error_message or "").lower()


# =============================================================================
# 6. Non-Idempotent Ambiguity Handling (No Automatic Retry Permitted)
# =============================================================================


def test_non_idempotent_ambiguous_verification_prohibits_retry(v12_env: _V12Env) -> None:
    suffix = uuid4().hex[:6]
    probe_id = f"v12.status_probe_{suffix}"
    non_idemp_id = f"v12.send_dispatch_{suffix}"

    v12_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=probe_id,
            tool_version="1.0.0",
            display_name="Dispatch Status Probe",
            description="Reads dispatch log",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
        )
    )
    v12_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=non_idemp_id,
            tool_version="1.0.0",
            display_name="Non-Idempotent Dispatch",
            description="Sends external non-idempotent notification",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
            idempotent=False,
            external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
            verification_spec=ToolVerificationSpec(
                policy=VerificationPolicy.REQUIRED,
                method=VerificationMethod.READ_BACK_PROBE,
                probe_tool_id=probe_id,
                probe_tool_version="1.0.0",
                assertions=(
                    PostconditionAssertion(
                        kind="equals",
                        probe_field="delivered",
                        expected_from="literal",
                        expected_path_or_value=True,
                    ),
                ),
                retry_delays_ms=(0,),
            ),
        )
    )
    v12_env.grant_tools_to_agent((probe_id, non_idemp_id))

    dispatch_calls = 0

    def _non_idemp_adapter(_ctx: Any, _args: Any) -> dict[str, Any]:
        nonlocal dispatch_calls
        dispatch_calls += 1
        return {"dispatched": True}

    v12_env.gateway.register_adapter(non_idemp_id, _non_idemp_adapter)
    # Probe reports delivered=False (ambiguous/unconfirmed outcome after non-idempotent write)
    v12_env.gateway.register_adapter(probe_id, lambda _ctx, _args: {"delivered": False})

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Calling non-idempotent tool.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-ni-1",
                        tool_id=non_idemp_id,
                        arguments={"msg": "hello"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            # Model tries to re-execute the non-idempotent tool after verification failure
            ModelGenerateResponse(
                content="Retrying non-idempotent tool.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-ni-2",
                        tool_id=non_idemp_id,
                        arguments={"msg": "hello again"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Concluding after blocked retry.",
                tool_calls=(),
            ),
        ]
    )
    runtime = v12_env.build_runtime(stub)
    task = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Non-idempotent ambiguity test",
        input_payload={"goal": "Dispatch notification", "target_resource": v12_env.notes_res},
    )

    outcome = runtime.poll_and_run_once(worker_id="w-v12-ni")
    assert outcome is not None
    # 1. Non-idempotent adapter executed ONLY ONCE; 2nd attempt was hard-blocked before MOD-08
    assert dispatch_calls == 1
    # 2. Step verification record marked recoverable=False
    recs = v12_env.task_manager.list_verification_records_for_task(task.task_id)
    assert recs[0].scope == VerificationScope.STEP
    assert recs[0].status == VerificationStatus.FAILED
    assert recs[0].recoverable is False
    # 3. Audit trail records NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED
    audit_types = [e["event_type"] for e in v12_env.audit.list_by_task(task.task_id)]
    assert "NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED" in audit_types
    # 4. Goal gate failed the task
    assert outcome.status == TaskStatus.FAILED
    assert outcome.error_code == "VERIFICATION_FAILED"


# =============================================================================
# 7. Best-Effort vs Required Policy & Regression of Unverified Tools
# =============================================================================


def test_best_effort_completes_as_unverified_and_unverified_tools_stay_not_required(
    v12_env: _V12Env,
) -> None:
    suffix = uuid4().hex[:6]
    best_effort_id = f"v12.webhook_notify_{suffix}"
    v12_env.tool_registry.register_tool(
        ToolDefinition(
            tool_id=best_effort_id,
            tool_version="1.0.0",
            display_name="Best-Effort Webhook",
            description="Fires one-way webhook with no read-back API",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
            input_schema=_EMPTY_OBJ_SCHEMA,
            output_schema=_EMPTY_OBJ_SCHEMA,
            verification_spec=ToolVerificationSpec(
                policy=VerificationPolicy.BEST_EFFORT,
                unverifiable_reason="External webhook receiver does not expose read-back status",
            ),
        )
    )
    v12_env.grant_tools_to_agent((best_effort_id,))
    v12_env.gateway.register_adapter(best_effort_id, lambda _ctx, _args: {"accepted": True})

    # A. BEST_EFFORT tool completes with TaskStatus.COMPLETED + VerificationStatus.UNVERIFIED
    stub_be = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Triggering webhook.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-be-1",
                        tool_id=best_effort_id,
                        arguments={},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Webhook triggered.", tool_calls=()),
        ]
    )
    runtime = v12_env.build_runtime(stub_be)
    task_be = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Best effort webhook",
        input_payload={"goal": "Notify webhook", "target_resource": v12_env.notes_res},
    )
    out_be = runtime.poll_and_run_once(worker_id="w-v12-be")
    assert out_be is not None
    assert out_be.status == TaskStatus.COMPLETED
    assert out_be.verification_status == VerificationStatus.UNVERIFIED
    assert out_be.verification_summary is not None
    assert out_be.verification_summary["status"] == "UNVERIFIED"
    assert "does not expose read-back status" in (
        out_be.verification_summary.get("disclosure_note") or ""
    )

    # B. Unverified tool (utility.get_current_time) incurs 0 probes & completes as NOT_REQUIRED
    stub_ro = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Checking time.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-time-1",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                        target_resource=v12_env.clock_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="It is 02:00 UTC.", tool_calls=()),
        ]
    )
    runtime_ro = v12_env.build_runtime(stub_ro)
    task_ro = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Unverified time check",
        input_payload={"goal": "What time is it?", "target_resource": v12_env.clock_res},
    )
    out_ro = runtime_ro.poll_and_run_once(worker_id="w-v12-ro")
    assert out_ro is not None
    assert out_ro.status == TaskStatus.COMPLETED
    assert out_ro.verification_status == VerificationStatus.NOT_REQUIRED
    assert v12_env.gateway.get_task_verification_probe_usage(task_ro.task_id).probes_used == 0
    assert v12_env.task_manager.list_verification_records_for_task(task_ro.task_id) == []


# =============================================================================
# 8. Probe Retry Delay Tolerance & Runtime Version Pinning Coexistence/Fail-Closed
# =============================================================================


def test_probe_retry_delays_and_runtime_version_pinning(v12_env: _V12Env) -> None:
    real_list_adapter = v12_env.gateway._adapters[NOTES_LIST_NOTES_ID]
    probe_calls = 0

    def _laggy_once_list_notes(
        ctx: ToolExecutionContext, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        nonlocal probe_calls
        probe_calls += 1
        if probe_calls == 1:
            return {"notes": [], "count": 0, "resource_id": ctx.target_resource}
        return real_list_adapter(ctx, arguments)

    v12_env.gateway.register_adapter(NOTES_LIST_NOTES_ID, _laggy_once_list_notes)

    # Register notes.list_notes@2.0.0 ACTIVE to prove runtime stays pinned to 1.0.0
    v2_list_def = ToolDefinition(
        tool_id=NOTES_LIST_NOTES_ID,
        tool_version="2.0.0",
        display_name="List Personal Notes v2",
        description="Newer probe version that must not be selected by notes.add_note@1.1.0",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        required_resource_relation=ResourceRelation.READER,
    )
    v12_env.tool_registry.register_tool(v2_list_def)

    try:
        stub = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Add note with read-after-write lag",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-lag-1",
                            tool_id=NOTES_ADD_NOTE_ID,
                            arguments={"title": "Lag Note", "body": "Visible on probe attempt 2"},
                            target_resource=v12_env.notes_res,
                        ),
                    ),
                ),
                ModelGenerateResponse(content="Saved Lag Note.", tool_calls=()),
            ]
        )
        runtime = v12_env.build_runtime(stub)
        task = v12_env.task_manager.create_task(
            tenant_id=v12_env.tenant_id,
            owner_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            title="Probe lag & version pin check",
            input_payload={"goal": "Save Lag Note", "target_resource": v12_env.notes_res},
        )
        outcome = runtime.poll_and_run_once(worker_id="w-v12-lag")
        assert outcome is not None
        assert outcome.status == TaskStatus.COMPLETED
        assert outcome.verification_status == VerificationStatus.VERIFIED
        assert probe_calls == 2

        p1 = v12_env.gateway.get_receipt_by_step(
            task.task_id, task.execution_id, "verify:step-1:attempt-1"
        )
        p2 = v12_env.gateway.get_receipt_by_step(
            task.task_id, task.execution_id, "verify:step-1:attempt-2"
        )
        assert p1 is not None and p1["tool_version"] == "1.0.0"
        assert p2 is not None and p2["tool_version"] == "1.0.0"
    finally:
        # Mark 2.0.0 DISABLED so default highest-SemVer resolution in other suites stays 1.0.0
        v12_env.tool_registry.set_tool_status(NOTES_LIST_NOTES_ID, "2.0.0", ToolStatus.DISABLED)


# =============================================================================
# 9. Operation-Scoped Supersession (Same-Tool Different Operation & Version Mismatch)
# =============================================================================


def test_operation_scoped_supersession_blocks_unrelated_same_tool_and_version_mismatch(
    v12_env: _V12Env,
) -> None:
    real_add_adapter = v12_env.gateway._adapters[NOTES_ADD_NOTE_ID]

    def _drop_note_a_persist_note_b(
        ctx: ToolExecutionContext, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        if arguments.get("title") == "Note A":
            return {
                "note_id": str(uuid4()),
                "resource_id": ctx.target_resource,
                "title": "Note A",
                "tags": [],
                "deduplicated": False,
                "created_at": "2026-11-28T02:00:00Z",
            }
        return real_add_adapter(ctx, arguments)

    v12_env.gateway.register_adapter(NOTES_ADD_NOTE_ID, _drop_note_a_persist_note_b)

    # A. Operation A fails verification (recoverable=True), then unrelated Operation B using the
    #    same tool succeeds (VERIFIED). B MUST NOT supersede A; completion gate MUST fail the task.
    stub_ab = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving Note A.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-a",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Note A", "body": "Alpha"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Saving Note B instead of retrying Note A.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-b",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Note B", "body": "Beta"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Both notes saved!",
                tool_calls=(),
            ),
            ModelGenerateResponse(
                content="Still claiming both notes are saved without retrying Note A.",
                tool_calls=(),
            ),
        ]
    )
    runtime_ab = v12_env.build_runtime(stub_ab)
    task_ab = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Unrelated same-tool supersession guard",
        input_payload={"goal": "Save Note A and Note B", "target_resource": v12_env.notes_res},
    )
    out_ab = runtime_ab.poll_and_run_once(worker_id="w-v12-op-ab")
    assert out_ab is not None
    assert out_ab.status == TaskStatus.FAILED
    assert out_ab.error_code == "VERIFICATION_FAILED"
    assert out_ab.verification_status == VerificationStatus.FAILED

    summary_ab = v12_env.task_manager.summarize_task_verification(
        task_ab.task_id, tenant_id=v12_env.tenant_id
    )
    assert summary_ab.status == VerificationStatus.FAILED
    assert summary_ab.checked_steps == 2
    assert summary_ab.verified_steps == 1
    assert summary_ab.failed_steps == 1

    # B. Different action tool versions for the exact same semantic arguments & target_resource
    #    MUST NOT supersede one another in either MOD-04 or MOD-03.
    ver_tool_id = f"custom.v12_ver_{uuid4().hex[:6]}"
    ver_spec = ToolVerificationSpec(
        policy=VerificationPolicy.REQUIRED,
        method=VerificationMethod.RECEIPT_ASSERTION,
        assertions=(
            PostconditionAssertion(
                kind="equals",
                probe_field="persisted",
                expected_from="literal",
                expected_path_or_value=True,
            ),
        ),
    )
    v1_def = ToolDefinition(
        tool_id=ver_tool_id,
        tool_version="1.0.0",
        display_name="Versioned Write v1",
        description="Versioned write tool v1 for supersession check",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ver_spec,
    )
    v2_def = ToolDefinition(
        tool_id=ver_tool_id,
        tool_version="1.1.0",
        display_name="Versioned Write v2",
        description="Versioned write tool v1.1 for supersession check",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ver_spec,
    )
    v12_env.tool_registry.register_tool(v1_def)
    v12_env.grant_tools_to_agent((ver_tool_id,))

    ver_calls = 0

    def _versioned_adapter(ctx: ToolExecutionContext, _args: dict[str, Any]) -> dict[str, Any]:
        nonlocal ver_calls
        ver_calls += 1
        if ctx.tool_version == "1.0.0":
            # Register v1.1.0 right after v1.0.0 executes so step-2 resolves v1.1.0
            v12_env.tool_registry.register_tool(v2_def)
            return {"persisted": False}
        return {"persisted": True}

    v12_env.gateway.register_adapter(ver_tool_id, _versioned_adapter)

    stub_ver = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Call v1.0.0",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-ver-1",
                        tool_id=ver_tool_id,
                        arguments={"item": "same-payload"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Retry same semantic args (now resolves v1.1.0)",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-ver-2",
                        tool_id=ver_tool_id,
                        arguments={"item": "same-payload"},
                        target_resource=v12_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done!", tool_calls=()),
            ModelGenerateResponse(content="Still done!", tool_calls=()),
        ]
    )
    runtime_ver = v12_env.build_runtime(stub_ver)
    task_ver = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Cross-version supersession guard",
        input_payload={"goal": "Write item", "target_resource": v12_env.notes_res},
    )
    out_ver = runtime_ver.poll_and_run_once(worker_id="w-v12-ver")
    assert out_ver is not None
    assert ver_calls == 2
    assert out_ver.status == TaskStatus.FAILED
    assert out_ver.error_code == "VERIFICATION_FAILED"
    assert out_ver.verification_status == VerificationStatus.FAILED

    r_step1 = v12_env.gateway.get_receipt_by_step(task_ver.task_id, task_ver.execution_id, "step-1")
    r_step2 = v12_env.gateway.get_receipt_by_step(task_ver.task_id, task_ver.execution_id, "step-2")
    assert r_step1 is not None and r_step1["tool_version"] == "1.0.0"
    assert r_step2 is not None and r_step2["tool_version"] == "1.1.0"
    assert r_step1["canonical_arguments_hash"] == r_step2["canonical_arguments_hash"]

    summary_ver = v12_env.task_manager.summarize_task_verification(
        task_ver.task_id, tenant_id=v12_env.tenant_id
    )
    assert summary_ver.status == VerificationStatus.FAILED
    assert summary_ver.checked_steps == 2
    assert summary_ver.verified_steps == 1
    assert summary_ver.failed_steps == 1


# =============================================================================
# 10. Queued Tool Calls Skipped After REQUIRED Verification Failure / Unverified
# =============================================================================


def test_queued_tool_calls_skipped_after_required_verification_failure_and_unverified(
    v12_env: _V12Env,
) -> None:
    queued_adapter_calls = 0
    real_time_adapter = v12_env.gateway._adapters[UTILITY_GET_CURRENT_TIME_ID]

    def _counting_time_adapter(
        ctx: ToolExecutionContext, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        nonlocal queued_adapter_calls
        queued_adapter_calls += 1
        return real_time_adapter(ctx, arguments)

    v12_env.gateway.register_adapter(UTILITY_GET_CURRENT_TIME_ID, _counting_time_adapter)

    # A. REQUIRED verification FAILED on call 1 -> call 2 skipped (0 MOD-08 calls, 0 ACTION receipts)
    v12_env.gateway.register_adapter(
        NOTES_ADD_NOTE_ID,
        lambda ctx, args: {
            "note_id": str(uuid4()),
            "resource_id": ctx.target_resource,
            "title": str(args["title"]),
            "tags": [],
            "deduplicated": False,
            "created_at": "2026-11-28T02:00:00Z",
        },
    )
    stub_fail = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving note and checking time in one batch.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-batch-fail-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Dropped Batch Note", "body": "Body"},
                        target_resource=v12_env.notes_res,
                    ),
                    ModelToolCall(
                        call_id="tc-batch-fail-2",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                        target_resource=v12_env.clock_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done.", tool_calls=()),
            ModelGenerateResponse(content="Done.", tool_calls=()),
        ]
    )
    rt_fail = v12_env.build_runtime(stub_fail)
    task_fail = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Queued skip on FAILED",
        input_payload={"goal": "Save note and check time", "target_resource": v12_env.notes_res},
    )
    out_fail = rt_fail.poll_and_run_once(worker_id="w-v12-qfail")
    assert out_fail is not None
    assert out_fail.status == TaskStatus.FAILED
    assert out_fail.error_code == "VERIFICATION_FAILED"
    assert queued_adapter_calls == 0

    with v12_env.pools.app_connection() as conn:
        action_receipts_fail = conn.execute(
            """
            SELECT tool_id
            FROM orbi_app.step_execution_receipts
            WHERE task_id = %s AND receipt_kind = 'ACTION'
            """,
            (task_fail.task_id,),
        ).fetchall()
    assert [r["tool_id"] for r in action_receipts_fail] == [NOTES_ADD_NOTE_ID]

    req2_tool_msgs = [
        m for m in stub_fail.recorded_requests[1].messages if m.role == ModelRole.TOOL
    ]
    assert [(m.tool_call_id, m.tool_name) for m in req2_tool_msgs] == [
        ("tc-batch-fail-1", NOTES_ADD_NOTE_ID),
        ("tc-batch-fail-2", UTILITY_GET_CURRENT_TIME_ID),
    ]
    skipped_payload_fail = json.loads(req2_tool_msgs[1].content)
    assert skipped_payload_fail["status"] == "SKIPPED_AFTER_VERIFICATION_FAILURE"
    assert skipped_payload_fail["executed"] is False
    assert skipped_payload_fail["prior_tool_id"] == NOTES_ADD_NOTE_ID
    assert skipped_payload_fail["prior_verification_status"] == "FAILED"
    assert "FAILED" in skipped_payload_fail["reason"]
    assert "UNVERIFIED" not in skipped_payload_fail["reason"]

    # B. REQUIRED verification UNVERIFIED (probe error) on call 1 -> call 2 skipped with UNVERIFIED reason
    v12_env.gateway.register_adapter(
        NOTES_LIST_NOTES_ID,
        lambda _ctx, _args: (_ for _ in ()).throw(
            TerminalToolError("Read store down", error_code="REPLICA_DOWN")
        ),
    )
    stub_unver = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving note and checking time.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-batch-unv-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Unverified Batch Note", "body": "Body"},
                        target_resource=v12_env.notes_res,
                    ),
                    ModelToolCall(
                        call_id="tc-batch-unv-2",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                        target_resource=v12_env.clock_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done.", tool_calls=()),
        ]
    )
    rt_unver = v12_env.build_runtime(stub_unver)
    task_unver = v12_env.task_manager.create_task(
        tenant_id=v12_env.tenant_id,
        owner_user_id=v12_env.alice_id,
        agent_id=v12_env.agent_id,
        title="Queued skip on UNVERIFIED",
        input_payload={"goal": "Save note and check time", "target_resource": v12_env.notes_res},
    )
    out_unver = rt_unver.poll_and_run_once(worker_id="w-v12-qunv")
    assert out_unver is not None
    assert out_unver.status == TaskStatus.FAILED
    assert out_unver.error_code == "VERIFICATION_FAILED"
    assert queued_adapter_calls == 0

    with v12_env.pools.app_connection() as conn:
        action_receipts_unver = conn.execute(
            """
            SELECT tool_id
            FROM orbi_app.step_execution_receipts
            WHERE task_id = %s AND receipt_kind = 'ACTION'
            """,
            (task_unver.task_id,),
        ).fetchall()
    assert [r["tool_id"] for r in action_receipts_unver] == [NOTES_ADD_NOTE_ID]

    req2_unver_msgs = [
        m for m in stub_unver.recorded_requests[1].messages if m.role == ModelRole.TOOL
    ]
    assert [(m.tool_call_id, m.tool_name) for m in req2_unver_msgs] == [
        ("tc-batch-unv-1", NOTES_ADD_NOTE_ID),
        ("tc-batch-unv-2", UTILITY_GET_CURRENT_TIME_ID),
    ]
    skipped_payload_unver = json.loads(req2_unver_msgs[1].content)
    assert skipped_payload_unver["status"] == "SKIPPED_AFTER_VERIFICATION_FAILURE"
    assert skipped_payload_unver["executed"] is False
    assert skipped_payload_unver["prior_verification_status"] == "UNVERIFIED"
    assert "UNVERIFIED" in skipped_payload_unver["reason"]


# =============================================================================
# 11. Monotonic & Policy-Aware Goal Aggregation Invariants (MOD-03)
# =============================================================================


def test_goal_aggregation_monotonic_policy_aware_and_inconsistent_goal_guards(
    v12_env: _V12Env,
) -> None:
    suffix = uuid4().hex[:6]
    req_tool_id = f"custom.v12_req_{suffix}"
    be_tool_id = f"custom.v12_be_{suffix}"

    # Register req_tool@1.0.0 as REQUIRED, and later req_tool@2.0.0 as BEST_EFFORT
    # to prove MOD-03 resolves policy from the receipt's exact tool_version, NOT latest SemVer.
    req_v1 = ToolDefinition(
        tool_id=req_tool_id,
        tool_version="1.0.0",
        display_name="Required Tool v1",
        description="Required policy tool v1",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.EVIDENCE_PRESENCE,
        ),
    )
    req_v2_be = ToolDefinition(
        tool_id=req_tool_id,
        tool_version="2.0.0",
        display_name="Required Tool v2 (relaxed to BEST_EFFORT)",
        description="Newer version with BEST_EFFORT policy",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.BEST_EFFORT,
            method=VerificationMethod.EVIDENCE_PRESENCE,
        ),
    )
    be_v1 = ToolDefinition(
        tool_id=be_tool_id,
        tool_version="1.0.0",
        display_name="Best Effort Tool",
        description="Best-effort policy tool",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.BEST_EFFORT,
            method=VerificationMethod.EVIDENCE_PRESENCE,
        ),
    )
    v12_env.tool_registry.register_tool(req_v1)
    v12_env.tool_registry.register_tool(req_v2_be)
    v12_env.tool_registry.register_tool(be_v1)
    v12_env.grant_tools_to_agent((req_tool_id, be_tool_id))
    v12_env.gateway.register_adapter(req_tool_id, lambda _ctx, _args: {"ok": True})
    v12_env.gateway.register_adapter(be_tool_id, lambda _ctx, _args: {"ok": True})

    def _new_running_task(title: str):
        created = v12_env.task_manager.create_task(
            tenant_id=v12_env.tenant_id,
            owner_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            title=title,
            input_payload={"goal": title, "target_resource": v12_env.notes_res},
        )
        claimed = v12_env.task_manager.claim_next_task(worker_id=f"w-{uuid4().hex[:6]}")
        assert claimed is not None and claimed.task.task_id == created.task_id
        return claimed

    # 1. Empty task with no verification records -> NOT_REQUIRED
    c_empty = _new_running_task("Empty verification summary")
    s_empty = v12_env.task_manager.summarize_task_verification(c_empty.task.task_id)
    assert s_empty.status == VerificationStatus.NOT_REQUIRED
    assert s_empty.checked_steps == 0

    # 2. REQUIRED@1.0.0 UNVERIFIED (even though @2.0.0 is BEST_EFFORT!) -> FAILED with no GOAL,
    #    and CANNOT be overridden by stale GOAL VERIFIED, UNVERIFIED, or NOT_REQUIRED!
    c_req_unv = _new_running_task("Required UNVERIFIED exact version policy")
    res_req_unv = v12_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v12_env.tenant_id,
            actor_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            instance_id=v12_env.instance_id,
            task_id=c_req_unv.task.task_id,
            execution_id=c_req_unv.task.execution_id,
            logical_step_id="step-req-unv",
            tool_id=req_tool_id,
            tool_version="1.0.0",
            arguments={"x": 1},
            target_resource=v12_env.notes_res,
            worker_id=c_req_unv.worker_id,
            claim_epoch=c_req_unv.claim_epoch,
        )
    )
    v12_env.task_manager.record_verification_evidence(
        tenant_id=v12_env.tenant_id,
        task_id=c_req_unv.task.task_id,
        execution_id=c_req_unv.task.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=res_req_unv.receipt_id,
        tool_id=req_tool_id,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.UNVERIFIED,
        mismatch_reason="Probe failed on required v1.0.0",
        recoverable=False,
    )
    # Without GOAL record: exact v1.0.0 REQUIRED policy enforces FAILED
    assert (
        v12_env.task_manager.summarize_task_verification(c_req_unv.task.task_id).status
        == VerificationStatus.FAILED
    )
    # Stale/inconsistent GOAL records MUST NOT mask unresolved REQUIRED UNVERIFIED
    for bad_goal in (
        VerificationStatus.VERIFIED,
        VerificationStatus.UNVERIFIED,
        VerificationStatus.NOT_REQUIRED,
    ):
        v12_env.task_manager.record_verification_evidence(
            tenant_id=v12_env.tenant_id,
            task_id=c_req_unv.task.task_id,
            execution_id=c_req_unv.task.execution_id,
            scope=VerificationScope.GOAL,
            verification_method=VerificationMethod.EVIDENCE_PRESENCE,
            status=bad_goal,
        )
        assert (
            v12_env.task_manager.summarize_task_verification(c_req_unv.task.task_id).status
            == VerificationStatus.FAILED
        )

    # 3. Unrecoverable REQUIRED STEP FAILED cannot be overridden by any GOAL record
    c_req_fail = _new_running_task("Unrecoverable REQUIRED FAILED guard")
    res_req_fail = v12_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v12_env.tenant_id,
            actor_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            instance_id=v12_env.instance_id,
            task_id=c_req_fail.task.task_id,
            execution_id=c_req_fail.task.execution_id,
            logical_step_id="step-req-fail",
            tool_id=req_tool_id,
            tool_version="1.0.0",
            arguments={"x": 2},
            target_resource=v12_env.notes_res,
            worker_id=c_req_fail.worker_id,
            claim_epoch=c_req_fail.claim_epoch,
        )
    )
    v12_env.task_manager.record_verification_evidence(
        tenant_id=v12_env.tenant_id,
        task_id=c_req_fail.task.task_id,
        execution_id=c_req_fail.task.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=res_req_fail.receipt_id,
        tool_id=req_tool_id,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.FAILED,
        mismatch_reason="Unrecoverable assertion mismatch",
        recoverable=False,
    )
    for bad_goal in (
        VerificationStatus.VERIFIED,
        VerificationStatus.UNVERIFIED,
        VerificationStatus.NOT_REQUIRED,
    ):
        v12_env.task_manager.record_verification_evidence(
            tenant_id=v12_env.tenant_id,
            task_id=c_req_fail.task.task_id,
            execution_id=c_req_fail.task.execution_id,
            scope=VerificationScope.GOAL,
            verification_method=VerificationMethod.EVIDENCE_PRESENCE,
            status=bad_goal,
        )
        assert (
            v12_env.task_manager.summarize_task_verification(c_req_fail.task.task_id).status
            == VerificationStatus.FAILED
        )

    # 4. BEST_EFFORT FAILED/UNVERIFIED with all REQUIRED steps VERIFIED -> UNVERIFIED,
    #    and stale GOAL VERIFIED / NOT_REQUIRED MUST NOT promote it to VERIFIED!
    c_be = _new_running_task("Best-effort UNVERIFIED with REQUIRED VERIFIED")
    res_req_ok = v12_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v12_env.tenant_id,
            actor_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            instance_id=v12_env.instance_id,
            task_id=c_be.task.task_id,
            execution_id=c_be.task.execution_id,
            logical_step_id="step-req-ok",
            tool_id=req_tool_id,
            tool_version="1.0.0",
            arguments={"x": 3},
            target_resource=v12_env.notes_res,
            worker_id=c_be.worker_id,
            claim_epoch=c_be.claim_epoch,
        )
    )
    res_be_fail = v12_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v12_env.tenant_id,
            actor_user_id=v12_env.alice_id,
            agent_id=v12_env.agent_id,
            instance_id=v12_env.instance_id,
            task_id=c_be.task.task_id,
            execution_id=c_be.task.execution_id,
            logical_step_id="step-be-fail",
            tool_id=be_tool_id,
            tool_version="1.0.0",
            arguments={"y": 1},
            target_resource=v12_env.notes_res,
            worker_id=c_be.worker_id,
            claim_epoch=c_be.claim_epoch,
        )
    )
    v12_env.task_manager.record_verification_evidence(
        tenant_id=v12_env.tenant_id,
        task_id=c_be.task.task_id,
        execution_id=c_be.task.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=res_req_ok.receipt_id,
        tool_id=req_tool_id,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.VERIFIED,
    )
    v12_env.task_manager.record_verification_evidence(
        tenant_id=v12_env.tenant_id,
        task_id=c_be.task.task_id,
        execution_id=c_be.task.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=res_be_fail.receipt_id,
        tool_id=be_tool_id,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.FAILED,
        mismatch_reason="Best-effort check did not match",
        recoverable=False,
    )
    # Without GOAL record, a deterministic STEP FAILED stays FAILED conservatively
    assert (
        v12_env.task_manager.summarize_task_verification(c_be.task.task_id).status
        == VerificationStatus.FAILED
    )
    # With GOAL UNVERIFIED -> UNVERIFIED with disclosure note
    v12_env.task_manager.record_verification_evidence(
        tenant_id=v12_env.tenant_id,
        task_id=c_be.task.task_id,
        execution_id=c_be.task.execution_id,
        scope=VerificationScope.GOAL,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.UNVERIFIED,
        mismatch_reason="Best-effort check did not match",
    )
    s_be_unv = v12_env.task_manager.summarize_task_verification(c_be.task.task_id)
    assert s_be_unv.status == VerificationStatus.UNVERIFIED
    assert s_be_unv.verified_steps == 1
    assert s_be_unv.failed_steps == 1
    assert s_be_unv.disclosure_note == "Best-effort check did not match"

    # Even if a stale GOAL VERIFIED or GOAL NOT_REQUIRED is recorded, it MUST stay UNVERIFIED
    for stale_goal in (VerificationStatus.VERIFIED, VerificationStatus.NOT_REQUIRED):
        v12_env.task_manager.record_verification_evidence(
            tenant_id=v12_env.tenant_id,
            task_id=c_be.task.task_id,
            execution_id=c_be.task.execution_id,
            scope=VerificationScope.GOAL,
            verification_method=VerificationMethod.EVIDENCE_PRESENCE,
            status=stale_goal,
        )
        assert (
            v12_env.task_manager.summarize_task_verification(c_be.task.task_id).status
            == VerificationStatus.UNVERIFIED
        )


