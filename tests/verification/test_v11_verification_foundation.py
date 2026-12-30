"""Verification Loop V1.1 tests: MOD-07 contracts, MOD-08 probe gateway, MOD-03 evidence, MOD-15 audit, budget."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import ValidationError

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import (
    MAX_VERIFICATION_MISMATCH_REASON_CHARS,
    MAX_VERIFICATION_SUMMARY_BYTES,
    PostgresTaskStateStore,
    TaskExecutionSnapshot,
    TaskManager,
    TaskStatus,
    VerificationScope,
    VerificationStatus,
    sanitize_verification_mismatch_reason,
    sanitize_verification_summary,
)
from orbi.modules.mod04_runtime.models import TaskBudget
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
    AuthorizationDeniedError,
    ImmutableRetryIdentityError,
    InvalidToolArgumentsError,
    InvalidVerificationProbeError,
    ReceiptKind,
    ReceiptStatus,
    StaleClaimEpochFencedError,
    TaskCancelledOrNotRunnableError,
    TaskNotRunnableError,
    ToolCallIntent,
    ToolExecutionGateway,
    UnknownOrDisabledToolError,
    VerificationProbeBudgetExceededError,
    VerificationProbeIntent,
    VerificationProbeNotReadOnlyError,
)
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    TupleKey,
)
from orbi.modules.mod15_audit import (
    AuditOutcome,
    AuditService,
    VerificationAuditEventType,
)
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    register_starter_tools,
)

_EMPTY_OBJ_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {},
    "additionalProperties": True,
}


def _make_tool_def(
    *,
    tool_id: str,
    tool_version: str = "1.0.0",
    tier: SensitivityTier = SensitivityTier.LOW_RISK_WRITE,
    verification_spec: ToolVerificationSpec | None = None,
) -> ToolDefinition:
    return ToolDefinition(
        tool_id=tool_id,
        tool_version=tool_version,
        display_name=f"Tool {tool_id}",
        description=f"Test tool {tool_id}",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=tier,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        verification_spec=verification_spec,
    )


@dataclass
class _V11Env:
    pools: DatabasePools
    audit: AuditService
    tool_registry: ToolRegistry
    agent_registry: AgentRegistry
    openfga_client: OpenFGAClient
    authz: AuthorizationService
    task_state: PostgresTaskStateStore
    task_manager: TaskManager
    gateway: ToolExecutionGateway
    tenant_id: UUID
    other_tenant_id: UUID
    alice_id: UUID
    bob_id: UUID
    agent_id: str
    instance_id: str
    notes_res: str
    other_res: str
    fixed_now: datetime

    def new_running_task(
        self,
        *,
        tenant_id: UUID | None = None,
        owner_id: UUID | None = None,
        worker_id: str = "worker-v11",
        claim_epoch: int = 1,
        lease_ttl_seconds: float = 120.0,
    ) -> TaskExecutionSnapshot:
        created = self.task_manager.create_task(
            tenant_id=tenant_id or self.tenant_id,
            owner_user_id=owner_id or self.alice_id,
            agent_id=self.agent_id,
            title="V1.1 Verification Test Task",
            enqueue=False,
        )
        lease_until = self.fixed_now + timedelta(seconds=lease_ttl_seconds)
        with self.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'RUNNING',
                    claimed_by_worker_id = %s,
                    claim_epoch = %s,
                    lease_expires_at = %s,
                    updated_at = now()
                WHERE task_id = %s
                """,
                (worker_id, claim_epoch, lease_until, created.task_id),
            )
        snap = self.task_state.get_task_snapshot(created.task_id)
        assert snap is not None
        return snap

    def start_new_execution(
        self,
        task_id: UUID,
        *,
        worker_id: str = "worker-v11",
        claim_epoch: int = 2,
    ) -> TaskExecutionSnapshot:
        new_exec_id = uuid4()
        lease_until = self.fixed_now + timedelta(seconds=120.0)
        with self.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET execution_id = %s,
                    status = 'RUNNING',
                    claimed_by_worker_id = %s,
                    claim_epoch = %s,
                    lease_expires_at = %s,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                """,
                (new_exec_id, worker_id, claim_epoch, lease_until, task_id),
            )
        snap = self.task_state.get_task_snapshot(task_id)
        assert snap is not None
        return snap


@pytest.fixture
def v11_env(db_pools: DatabasePools, m0_settings: OrbiSettings) -> _V11Env:
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    other_tenant_id = uuid4()
    alice_id = uuid4()
    bob_id = uuid4()
    agent_id = f"v11_agent_{suffix}"
    instance_id = f"v11_inst_{suffix}"
    notes_res = f"notes_v11_{suffix}"
    other_res = f"notes_denied_{suffix}"
    fixed_now = datetime(2026, 11, 27, 2, 0, 0, tzinfo=timezone.utc)

    with db_pools.app_connection() as conn:
        for tid, slug in ((tenant_id, f"v11-{suffix}"), (other_tenant_id, f"v11-other-{suffix}")):
            conn.execute(
                """
                INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
                VALUES (%s, %s, %s, 'PERSONAL')
                """,
                (tid, slug, f"Tenant {slug}"),
            )
        for uid, handle in ((alice_id, f"alice_{suffix}"), (bob_id, f"bob_{suffix}")):
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name, status)
                VALUES (%s, %s, %s, 'ACTIVE')
                """,
                (uid, handle, f"User {handle}"),
            )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER'), (%s, %s, 'OWNER')
            """,
            (tenant_id, alice_id, other_tenant_id, bob_id),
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
        store_name=f"orbi-v11-{suffix}",
    )
    authz.bootstrap()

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
        clock=lambda: fixed_now,
        approval_hmac_secret=m0_settings.approval_hmac_secret.get_secret_value(),
        allow_sensitive_tool_execution=False,
        max_verification_probes_per_task=6,
    )
    register_starter_tools(
        tool_registry=tool_registry,
        gateway=gateway,
        pools=db_pools,
        clock=lambda: fixed_now,
    )

    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="V1.1 Test Agent",
            role_description="Verification V1.1 integration harness agent",
            configured_tool_ids=(NOTES_ADD_NOTE_ID, NOTES_LIST_NOTES_ID),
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
                for tid in (NOTES_ADD_NOTE_ID, NOTES_LIST_NOTES_ID)
            ),
            *(
                TupleKey(
                    user=f"tenant:{tenant_id}#member",
                    relation="allowed_user",
                    object=f"tool:{tid}",
                )
                for tid in (NOTES_ADD_NOTE_ID, NOTES_LIST_NOTES_ID)
            ),
            *(
                TupleKey(
                    user=f"instance:{instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{tid}",
                )
                for tid in (NOTES_ADD_NOTE_ID, NOTES_LIST_NOTES_ID)
            ),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
            TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{notes_res}"),
            # other_res belongs to tenant but alice/agent have NO reader grant
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{other_res}"),
        ],
        actor="pytest:v11_setup",
    )

    env = _V11Env(
        pools=db_pools,
        audit=audit,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        openfga_client=openfga_client,
        authz=authz,
        task_state=task_state,
        task_manager=task_manager,
        gateway=gateway,
        tenant_id=tenant_id,
        other_tenant_id=other_tenant_id,
        alice_id=alice_id,
        bob_id=bob_id,
        agent_id=agent_id,
        instance_id=instance_id,
        notes_res=notes_res,
        other_res=other_res,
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
                WHERE tenant_id = ANY(%s)
                  AND status NOT IN (
                      'COMPLETED',
                      'FAILED',
                      'CANCELLED',
                      'CANCELLED_AFTER_EXTERNAL_COMMIT',
                      'EXPIRED'
                  )
                """,
                ([tenant_id, other_tenant_id],),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'SUPERSEDED',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE tenant_id = ANY(%s)
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                ([tenant_id, other_tenant_id],),
            )
        openfga_client.close()


# =============================================================================
# 1. MOD-07 Verification Contract Validation (Unit)
# =============================================================================


def test_mod07_verification_contract_valid_and_invalid_combinations() -> None:
    # Valid NONE policy
    spec_none = ToolVerificationSpec(policy=VerificationPolicy.NONE)
    assert spec_none.method is None

    # Valid BEST_EFFORT with explicit unverifiable_reason and no probe
    spec_unverifiable = ToolVerificationSpec(
        policy=VerificationPolicy.BEST_EFFORT,
        unverifiable_reason="External one-way webhook provides no read-back API",
    )
    assert spec_unverifiable.method is None

    # Valid REQUIRED READ_BACK_PROBE with assertions + pinned probe_tool_version + optional scoped unverifiable_reason
    spec_probe = ToolVerificationSpec(
        policy=VerificationPolicy.REQUIRED,
        method=VerificationMethod.READ_BACK_PROBE,
        probe_tool_id="notes.list_notes",
        probe_tool_version="1.0.0",
        probe_arg_mapping={"query": "action_args.title"},
        assertions=(
            PostconditionAssertion(
                kind="contains",
                probe_field="notes[*].note_id",
                expected_from="action_output",
                expected_path_or_value="note_id",
            ),
        ),
        retry_delays_ms=(0, 500),
        unverifiable_reason="UI sync latency on remote devices is not observable",
    )
    assert spec_probe.probe_tool_id == "notes.list_notes"
    assert spec_probe.probe_tool_version == "1.0.0"

    # Valid REQUIRED RECEIPT_ASSERTION
    spec_receipt = ToolVerificationSpec(
        policy=VerificationPolicy.REQUIRED,
        method=VerificationMethod.RECEIPT_ASSERTION,
        assertions=(
            PostconditionAssertion(
                kind="provider_ref_present",
                probe_field="provider_reference_id",
            ),
        ),
    )
    assert spec_receipt.probe_tool_id is None
    assert spec_receipt.probe_tool_version is None

    # Invalid: NONE with method/probe/probe_tool_version/assertions
    with pytest.raises(ValidationError, match="method must be None"):
        ToolVerificationSpec(
            policy=VerificationPolicy.NONE,
            method=VerificationMethod.RECEIPT_ASSERTION,
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )
    with pytest.raises(ValidationError, match="probe_tool_version must be None"):
        ToolVerificationSpec(
            policy=VerificationPolicy.NONE,
            probe_tool_version="1.0.0",
        )

    # Invalid: REQUIRED with no method
    with pytest.raises(ValidationError, match="method is required"):
        ToolVerificationSpec(policy=VerificationPolicy.REQUIRED)

    # Invalid: BEST_EFFORT with neither method nor unverifiable_reason (or stray probe_tool_version)
    with pytest.raises(ValidationError, match="requires unverifiable_reason"):
        ToolVerificationSpec(policy=VerificationPolicy.BEST_EFFORT)
    with pytest.raises(ValidationError, match="require an explicit method"):
        ToolVerificationSpec(
            policy=VerificationPolicy.BEST_EFFORT,
            probe_tool_version="1.0.0",
            unverifiable_reason="Not verifiable",
        )

    # Invalid: READ_BACK_PROBE missing probe_tool_id or missing probe_tool_version or invalid SemVer
    with pytest.raises(ValidationError, match="probe_tool_id is required"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_version="1.0.0",
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )
    with pytest.raises(ValidationError, match="probe_tool_version is required"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id="notes.list_notes",
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )
    with pytest.raises(ValidationError, match="Invalid semantic version"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id="notes.list_notes",
            probe_tool_version="not-a-semver",
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )

    # Invalid: READ_BACK_PROBE missing assertions
    with pytest.raises(ValidationError, match="at least one assertion"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id="notes.list_notes",
            probe_tool_version="1.0.0",
        )

    # Invalid: RECEIPT_ASSERTION / EVIDENCE_PRESENCE with probe_tool_id or probe_tool_version
    with pytest.raises(ValidationError, match="probe_tool_id must be None"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.RECEIPT_ASSERTION,
            probe_tool_id="notes.list_notes",
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )
    with pytest.raises(ValidationError, match="probe_tool_version must be None"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.RECEIPT_ASSERTION,
            probe_tool_version="1.0.0",
            assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
        )
    with pytest.raises(ValidationError, match="probe_tool_version must be None"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.EVIDENCE_PRESENCE,
            probe_tool_version="1.0.0",
        )

    # Invalid: probe_arg_mapping wrong prefix
    with pytest.raises(ValidationError, match="action_args"):
        ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id="notes.list_notes",
            probe_tool_version="1.0.0",
            probe_arg_mapping={"query": "raw.title"},
            assertions=(PostconditionAssertion(kind="exists", probe_field="notes"),),
        )

    # Invalid: PostconditionAssertion equals without expected_from
    with pytest.raises(ValidationError, match="expected_from is required"):
        PostconditionAssertion(kind="equals", probe_field="value")

    # Invalid: self-referencing probe_tool_id == tool_id
    with pytest.raises(ValidationError, match="cannot reference the tool itself"):
        _make_tool_def(
            tool_id="custom.self_probe",
            tier=SensitivityTier.READ_ONLY,
            verification_spec=ToolVerificationSpec(
                policy=VerificationPolicy.REQUIRED,
                method=VerificationMethod.READ_BACK_PROBE,
                probe_tool_id="custom.self_probe",
                probe_tool_version="1.0.0",
                assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
            ),
        )


# =============================================================================
# 2 & 3. MOD-07 Fingerprint Immutability & Probe Reference Validation
# =============================================================================


def test_mod07_fingerprint_and_probe_reference_validation(v11_env: _V11Env) -> None:
    suffix = uuid4().hex[:8]
    ro_probe_id = f"v11.read_probe_{suffix}"
    write_tool_id = f"v11.write_item_{suffix}"
    other_write_id = f"v11.other_write_{suffix}"
    disabled_ro_id = f"v11.disabled_probe_{suffix}"

    # Register active READ_ONLY probe, another write tool, and a disabled READ_ONLY tool
    v11_env.tool_registry.register_tool(
        _make_tool_def(tool_id=ro_probe_id, tier=SensitivityTier.READ_ONLY)
    )
    v11_env.tool_registry.register_tool(
        _make_tool_def(tool_id=other_write_id, tier=SensitivityTier.LOW_RISK_WRITE)
    )
    v11_env.tool_registry.register_tool(
        _make_tool_def(tool_id=disabled_ro_id, tier=SensitivityTier.READ_ONLY)
    )
    v11_env.tool_registry.set_tool_status(disabled_ro_id, "1.0.0", ToolStatus.DISABLED)

    # Existing tools without verification_spec remain valid and idempotent
    no_spec_def = _make_tool_def(tool_id=write_tool_id, tool_version="1.0.0")
    registered_v1 = v11_env.tool_registry.register_tool(no_spec_def)
    assert registered_v1.verification_spec is None
    assert v11_env.tool_registry.register_tool(no_spec_def).contract_fingerprint() == (
        registered_v1.contract_fingerprint()
    )

    # Missing probe tool rejected
    with pytest.raises(ValueError, match="does not exist or is not ACTIVE"):
        v11_env.tool_registry.register_tool(
            _make_tool_def(
                tool_id=write_tool_id,
                tool_version="1.1.0",
                verification_spec=ToolVerificationSpec(
                    policy=VerificationPolicy.REQUIRED,
                    method=VerificationMethod.READ_BACK_PROBE,
                    probe_tool_id=f"v11.nonexistent_{suffix}",
                    probe_tool_version="1.0.0",
                    assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
                ),
            )
        )

    # Missing exact probe_tool_version rejected even though ro_probe_id@1.0.0 is ACTIVE
    with pytest.raises(ValueError, match="does not exist or is not ACTIVE"):
        v11_env.tool_registry.register_tool(
            _make_tool_def(
                tool_id=write_tool_id,
                tool_version="1.1.0",
                verification_spec=ToolVerificationSpec(
                    policy=VerificationPolicy.REQUIRED,
                    method=VerificationMethod.READ_BACK_PROBE,
                    probe_tool_id=ro_probe_id,
                    probe_tool_version="9.9.9",
                    assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
                ),
            )
        )

    # Disabled READ_ONLY probe rejected
    with pytest.raises(ValueError, match="does not exist or is not ACTIVE"):
        v11_env.tool_registry.register_tool(
            _make_tool_def(
                tool_id=write_tool_id,
                tool_version="1.1.0",
                verification_spec=ToolVerificationSpec(
                    policy=VerificationPolicy.REQUIRED,
                    method=VerificationMethod.READ_BACK_PROBE,
                    probe_tool_id=disabled_ro_id,
                    probe_tool_version="1.0.0",
                    assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
                ),
            )
        )

    # Non-READ_ONLY probe rejected
    with pytest.raises(ValueError, match="probe tool must be READ_ONLY"):
        v11_env.tool_registry.register_tool(
            _make_tool_def(
                tool_id=write_tool_id,
                tool_version="1.1.0",
                verification_spec=ToolVerificationSpec(
                    policy=VerificationPolicy.REQUIRED,
                    method=VerificationMethod.READ_BACK_PROBE,
                    probe_tool_id=other_write_id,
                    probe_tool_version="1.0.0",
                    assertions=(PostconditionAssertion(kind="exists", probe_field="id"),),
                ),
            )
        )

    valid_spec = ToolVerificationSpec(
        policy=VerificationPolicy.REQUIRED,
        method=VerificationMethod.READ_BACK_PROBE,
        probe_tool_id=ro_probe_id,
        probe_tool_version="1.0.0",
        probe_arg_mapping={"item_id": "action_output.id"},
        assertions=(
            PostconditionAssertion(
                kind="equals",
                probe_field="id",
                expected_from="action_output",
                expected_path_or_value="id",
            ),
        ),
    )

    # Changing verification_spec on same tool_version triggers immutable fingerprint conflict
    mutated_v1 = _make_tool_def(
        tool_id=write_tool_id,
        tool_version="1.0.0",
        verification_spec=valid_spec,
    )
    assert mutated_v1.contract_fingerprint() != registered_v1.contract_fingerprint()
    with pytest.raises(ValueError, match="Immutable tool contract conflict"):
        v11_env.tool_registry.register_tool(mutated_v1)

    # Bumping tool_version persists verification_spec cleanly and round-trips idempotently
    v1_1 = _make_tool_def(
        tool_id=write_tool_id,
        tool_version="1.1.0",
        verification_spec=valid_spec,
    )
    persisted = v11_env.tool_registry.register_tool(v1_1)
    assert v11_env.tool_registry.register_tool(v1_1) == persisted
    fetched = v11_env.tool_registry.get_tool_definition(write_tool_id, version="1.1.0")
    assert fetched is not None
    assert fetched.verification_spec == valid_spec
    assert fetched.contract_fingerprint() == persisted.contract_fingerprint()

    # Changing pinned probe_tool_version changes action contract fingerprint & requires version bump
    v1_1_new_probe = _make_tool_def(
        tool_id=write_tool_id,
        tool_version="1.1.0",
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id=ro_probe_id,
            probe_tool_version="2.0.0",
            probe_arg_mapping={"item_id": "action_output.id"},
            assertions=valid_spec.assertions,
        ),
    )
    assert v1_1_new_probe.contract_fingerprint() != persisted.contract_fingerprint()


# =============================================================================
# 4, 5, 6, 7, 8, 9. MOD-08 Verification Probe Gateway Security & Receipt Linkage
# =============================================================================


def test_mod08_probe_executes_readonly_and_preserves_parent_action_receipt(
    v11_env: _V11Env,
) -> None:
    snap = v11_env.new_running_task()
    corr_id = uuid4()

    # Step 1: Execute real LOW_RISK_WRITE action (notes.add_note)
    action_res = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            logical_step_id="step-add-note-1",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Milk", "body": "Buy 2L milk", "tags": ["home"]},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
            correlation_id=corr_id,
        )
    )
    assert action_res.receipt_kind == ReceiptKind.ACTION
    assert action_res.parent_action_receipt_id is None

    action_receipt_before = v11_env.gateway.get_receipt(action_res.receipt_id)
    assert action_receipt_before is not None

    # Step 2: Execute READ_ONLY verification probe linked to action receipt
    probe_res = v11_env.gateway.execute_verification_probe(
        VerificationProbeIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            parent_action_receipt_id=action_res.receipt_id,
            logical_step_id="verify:step-add-note-1:attempt-1",
            probe_tool_id=NOTES_LIST_NOTES_ID,
            probe_tool_version="1.0.0",
            arguments={"query": "Milk"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
            correlation_id=corr_id,
        )
    )

    # Probe creates an independent receipt linked to the parent action receipt
    assert probe_res.receipt_id != action_res.receipt_id
    assert probe_res.action_idempotency_key != action_res.action_idempotency_key
    assert probe_res.receipt_kind == ReceiptKind.VERIFICATION_PROBE
    assert probe_res.parent_action_receipt_id == action_res.receipt_id
    assert probe_res.status == ReceiptStatus.CONFIRMED_SUCCESS
    assert probe_res.output["count"] == 1
    assert probe_res.output["notes"][0]["note_id"] == action_res.output["note_id"]

    probe_receipt = v11_env.gateway.get_receipt(probe_res.receipt_id)
    assert probe_receipt is not None
    assert probe_receipt["receipt_kind"] == "VERIFICATION_PROBE"
    assert probe_receipt["parent_action_receipt_id"] == action_res.receipt_id

    # Original action receipt is completely unchanged
    action_receipt_after = v11_env.gateway.get_receipt(action_res.receipt_id)
    assert action_receipt_after == action_receipt_before

    # Reusing the action's logical_step_id on probe path fails closed & never mutates parent
    with pytest.raises(ImmutableRetryIdentityError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="step-add-note-1",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={"query": "Milk"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )
    assert v11_env.gateway.get_receipt(action_res.receipt_id) == action_receipt_before

    # VERIFICATION_STARTED audit event recorded with task + receipt references
    events = v11_env.audit.list_by_task(
        snap.task_id,
        event_types=(VerificationAuditEventType.VERIFICATION_STARTED.value,),
    )
    assert len(events) == 1
    assert events[0]["outcome"] == AuditOutcome.INFO.value
    assert events[0]["details"]["action_receipt_id"] == str(action_res.receipt_id)
    assert events[0]["details"]["probe_receipt_id"] == str(probe_res.receipt_id)
    assert events[0]["details"]["probe_tool_id"] == NOTES_LIST_NOTES_ID
    assert events[0]["details"]["probe_tool_version"] == "1.0.0"


def test_mod08_probe_rejects_non_readonly_and_enforces_authz_and_isolation(
    v11_env: _V11Env,
) -> None:
    snap = v11_env.new_running_task()
    action_res = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            logical_step_id="step-1",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Guard", "body": "Check"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )

    # Register a SENSITIVE_WRITE tool with spy adapter to prove it is never invoked
    sensitive_tool_id = f"v11.sensitive_{uuid4().hex[:6]}"
    adapter_called = False

    def _spy_adapter(_ctx: Any, _args: Any) -> dict[str, Any]:
        nonlocal adapter_called
        adapter_called = True
        return {"ok": True}

    v11_env.tool_registry.register_tool(
        _make_tool_def(tool_id=sensitive_tool_id, tier=SensitivityTier.SENSITIVE_WRITE)
    )
    v11_env.gateway.register_adapter(sensitive_tool_id, _spy_adapter)

    # 1. Rejects LOW_RISK_WRITE tool through probe path
    with pytest.raises(VerificationProbeNotReadOnlyError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:bad-write-1",
                probe_tool_id=NOTES_ADD_NOTE_ID,
                probe_tool_version=action_res.tool_version,
                arguments={"title": "Sneaky", "body": "Bypass"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 2. Rejects SENSITIVE_WRITE tool through probe path without calling adapter
    with pytest.raises(VerificationProbeNotReadOnlyError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:bad-sensitive-1",
                probe_tool_id=sensitive_tool_id,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )
    assert adapter_called is False
    assert v11_env.gateway.get_task_verification_probe_usage(snap.task_id).probes_used == 0

    # 3. Enforces OpenFGA authorization on probe path (denied on unauthorized resource)
    with pytest.raises(AuthorizationDeniedError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:denied-res",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.other_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 4. Rejects missing parent receipt
    with pytest.raises(InvalidVerificationProbeError, match="PARENT_RECEIPT_NOT_FOUND"):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=uuid4(),
                logical_step_id="verify:missing-parent",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 5. Rejects chaining a probe onto another probe receipt
    valid_probe = v11_env.gateway.execute_verification_probe(
        VerificationProbeIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            parent_action_receipt_id=action_res.receipt_id,
            logical_step_id="verify:valid-1",
            probe_tool_id=NOTES_LIST_NOTES_ID,
            probe_tool_version="1.0.0",
            arguments={},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )
    with pytest.raises(InvalidVerificationProbeError, match="PARENT_RECEIPT_NOT_ACTION"):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=valid_probe.receipt_id,
                logical_step_id="verify:chain-probe",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 6. Tenant / task / claim_epoch / cancellation isolation
    other_task = v11_env.new_running_task()
    with pytest.raises(InvalidVerificationProbeError, match="PARENT_RECEIPT_IDENTITY_MISMATCH"):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=other_task.task_id,
                execution_id=other_task.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:cross-task",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    with pytest.raises(TaskNotRunnableError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.other_tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:wrong-tenant",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    with pytest.raises(StaleClaimEpochFencedError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:stale-epoch",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=999,
            )
        )

    v11_env.task_manager.request_cancellation(snap.task_id, actor="pytest:cancel")
    with pytest.raises(TaskCancelledOrNotRunnableError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:cancelled",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )


# =============================================================================
# 10, 11, 12. MOD-03 Evidence Persistence, Append-Only, Sanitization & MOD-15 Audit
# =============================================================================


def test_mod03_evidence_sanitization_and_bounds() -> None:
    secret_payload = {
        "api_key": "sk-proj-supersecretkey1234567890",
        "authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.abcdefg12345678",
        "note": "Call https://admin:topsecret@db.internal/notes with bot123456789:ABCDEFGH1234567890",
        "deep": {"a": {"b": {"c": {"d": {"e": "too deep"}}}}},
        "many_items": [f"item-{i}" for i in range(25)],
        "huge_blob": "x" * 10_000,
    }
    sanitized = sanitize_verification_summary(secret_payload)
    serialized = json.dumps(sanitized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    assert len(serialized) <= MAX_VERIFICATION_SUMMARY_BYTES
    serialized_text = serialized.decode("utf-8")
    assert "sk-proj-supersecretkey1234567890" not in serialized_text
    assert "topsecret" not in serialized_text
    assert "ABCDEFGH1234567890" not in serialized_text
    assert "eyJhbGciOiJIUzI1NiJ9" not in serialized_text

    # Giant multi-key payload strictly capped under MAX_VERIFICATION_SUMMARY_BYTES
    giant = {f"k{i}": "y" * 240 for i in range(20)}
    bounded = sanitize_verification_summary(giant)
    bounded_bytes = json.dumps(bounded, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    assert len(bounded_bytes) <= MAX_VERIFICATION_SUMMARY_BYTES
    assert bounded.get("_truncated") is True

    # Mismatch reason redacts secrets and caps at 500 chars
    raw_reason = "Mismatch with Bearer secret_token_1234567890 " + ("z" * 800)
    clean_reason = sanitize_verification_mismatch_reason(raw_reason)
    assert clean_reason is not None
    assert len(clean_reason) <= MAX_VERIFICATION_MISMATCH_REASON_CHARS
    assert "secret_token_1234567890" not in clean_reason


def test_mod03_evidence_persistence_append_only_and_audit_events(v11_env: _V11Env) -> None:
    snap = v11_env.new_running_task()
    action_res = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            logical_step_id="step-note-ev",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Evidence", "body": "Persist me"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )
    probe_res = v11_env.gateway.execute_verification_probe(
        VerificationProbeIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            parent_action_receipt_id=action_res.receipt_id,
            logical_step_id="verify:step-note-ev:1",
            probe_tool_id=NOTES_LIST_NOTES_ID,
            probe_tool_version="1.0.0",
            arguments={"query": "Evidence"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )

    # 1. Persist FAILED (recoverable) then VERIFIED STEP records, plus UNVERIFIED GOAL record
    rec_failed = v11_env.task_manager.record_verification_evidence(
        tenant_id=v11_env.tenant_id,
        task_id=snap.task_id,
        execution_id=snap.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=action_res.receipt_id,
        probe_receipt_id=probe_res.receipt_id,
        tool_id=NOTES_ADD_NOTE_ID,
        verification_method=VerificationMethod.READ_BACK_PROBE,
        status=VerificationStatus.FAILED,
        expected_summary={"note_id": action_res.output["note_id"], "api_key": "sk-secret1234567890"},
        observed_summary={"count": 0},
        mismatch_reason="Note not yet visible on first read; token sk-secret1234567890 redacted",
        recoverable=True,
    )
    assert rec_failed.expected_summary["api_key"] == "[REDACTED]"
    assert "sk-secret1234567890" not in (rec_failed.mismatch_reason or "")

    rec_passed = v11_env.task_manager.record_verification_evidence(
        tenant_id=v11_env.tenant_id,
        task_id=snap.task_id,
        execution_id=snap.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=action_res.receipt_id,
        probe_receipt_id=probe_res.receipt_id,
        tool_id=NOTES_ADD_NOTE_ID,
        verification_method=VerificationMethod.READ_BACK_PROBE,
        status=VerificationStatus.VERIFIED,
        expected_summary={"note_id": action_res.output["note_id"]},
        observed_summary={"note_id": action_res.output["note_id"], "count": 1},
        recoverable=False,
    )

    rec_goal = v11_env.task_manager.record_verification_evidence(
        tenant_id=v11_env.tenant_id,
        task_id=snap.task_id,
        execution_id=snap.execution_id,
        scope=VerificationScope.GOAL,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.UNVERIFIED,
        expected_summary={"external_ack": True},
        observed_summary={"external_ack": False},
        mismatch_reason="External recipient read receipt is not observable",
        recoverable=False,
    )

    # Retrieval & tenant isolation
    fetched = v11_env.task_manager.get_verification_record(
        rec_passed.verification_id, tenant_id=v11_env.tenant_id
    )
    assert fetched == rec_passed
    assert (
        v11_env.task_manager.get_verification_record(
            rec_passed.verification_id, tenant_id=v11_env.other_tenant_id
        )
        is None
    )

    all_recs = v11_env.task_manager.list_verification_records_for_task(
        snap.task_id, tenant_id=v11_env.tenant_id
    )
    assert [r.verification_id for r in all_recs] == [
        rec_failed.verification_id,
        rec_passed.verification_id,
        rec_goal.verification_id,
    ]
    step_recs = v11_env.task_manager.list_verification_records_for_task(
        snap.task_id, scope=VerificationScope.STEP
    )
    assert len(step_recs) == 2
    receipt_recs = v11_env.task_manager.list_verification_records_for_receipt(
        action_res.receipt_id, tenant_id=v11_env.tenant_id
    )
    assert len(receipt_recs) == 2

    # Option-A orthogonal summary reflects latest STEP verdict (VERIFIED) + GOAL (UNVERIFIED)
    summary = v11_env.task_manager.summarize_task_verification(snap.task_id)
    assert summary.status == VerificationStatus.UNVERIFIED
    assert summary.checked_steps == 1
    assert summary.verified_steps == 1
    assert summary.failed_steps == 0
    assert summary.disclosure_note == "External recipient read receipt is not observable"

    # Constraints: STEP requires action_receipt_id & tool_id; tenant mismatch rejected
    with pytest.raises(ValueError, match="requires action_receipt_id"):
        v11_env.task_manager.record_verification_evidence(
            tenant_id=v11_env.tenant_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            scope=VerificationScope.STEP,
            verification_method=VerificationMethod.READ_BACK_PROBE,
            status=VerificationStatus.VERIFIED,
            tool_id=NOTES_ADD_NOTE_ID,
        )
    with pytest.raises(ValueError, match="does not belong to tenant"):
        v11_env.task_manager.record_verification_evidence(
            tenant_id=v11_env.other_tenant_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            scope=VerificationScope.GOAL,
            verification_method=VerificationMethod.EVIDENCE_PRESENCE,
            status=VerificationStatus.VERIFIED,
        )

    # Append-only trigger prohibits UPDATE and DELETE
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        with v11_env.pools.app_connection() as conn:
            conn.execute(
                "UPDATE orbi_app.verification_records SET status = 'VERIFIED' WHERE verification_id = %s",
                (rec_failed.verification_id,),
            )
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        with v11_env.pools.app_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_app.verification_records WHERE verification_id = %s",
                (rec_failed.verification_id,),
            )

    # All 4 MOD-15 verification audit event types recorded without leaking secrets
    verif_events = v11_env.audit.list_by_task(
        snap.task_id,
        event_types=(
            VerificationAuditEventType.VERIFICATION_STARTED.value,
            VerificationAuditEventType.VERIFICATION_PASSED.value,
            VerificationAuditEventType.VERIFICATION_FAILED.value,
            VerificationAuditEventType.VERIFICATION_UNVERIFIED.value,
        ),
    )
    event_types_seen = [ev["event_type"] for ev in verif_events]
    assert event_types_seen == [
        "VERIFICATION_STARTED",
        "VERIFICATION_FAILED",
        "VERIFICATION_PASSED",
        "VERIFICATION_UNVERIFIED",
    ]
    for ev in verif_events:
        assert "sk-secret1234567890" not in json.dumps(ev["details"])


# =============================================================================
# 13. Probe Budget Hard Cap & Task-Scoped Cross-Execution Persistence
# =============================================================================


def test_probe_budget_contracts_and_task_scoped_persistence(v11_env: _V11Env) -> None:
    # Settings & TaskBudget hard cap validation
    settings = OrbiSettings(model_provider="stub", model_name="stub-deterministic-v1")
    assert settings.max_verification_probes_per_task == 6
    with pytest.raises(ValidationError):
        OrbiSettings(
            model_provider="stub",
            model_name="stub-deterministic-v1",
            max_verification_probes_per_task=7,
        )

    budget = TaskBudget()
    assert budget.max_verification_probes_per_task == 6
    assert TaskBudget.from_dict(budget.to_dict()).max_verification_probes_per_task == 6
    # Backward-compatible deserialization for pre-V1.1 checkpoints missing the key
    legacy_dict = budget.to_dict()
    del legacy_dict["max_verification_probes_per_task"]
    assert TaskBudget.from_dict(legacy_dict).max_verification_probes_per_task == 6
    with pytest.raises(ValueError, match="max_verification_probes_per_task"):
        TaskBudget(max_verification_probes_per_task=7)

    # Gateway rejects cap > 6
    with pytest.raises(ValueError, match="max_verification_probes_per_task"):
        ToolExecutionGateway(
            pools=v11_env.pools,
            tool_registry=v11_env.tool_registry,
            authz_service=v11_env.authz,
            task_state=v11_env.task_state,
            audit_service=v11_env.audit,
            max_verification_probes_per_task=7,
        )

    # Execute 1 action and 6 distinct probes in execution 1
    snap_exec1 = v11_env.new_running_task()
    action_1 = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap_exec1.task_id,
            execution_id=snap_exec1.execution_id,
            logical_step_id="action-exec1",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Budget", "body": "Cap test"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )

    for idx in range(1, 7):
        res = v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap_exec1.task_id,
                execution_id=snap_exec1.execution_id,
                parent_action_receipt_id=action_1.receipt_id,
                logical_step_id=f"verify:exec1:{idx}",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={"query": "Budget"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )
        assert res.status == ReceiptStatus.CONFIRMED_SUCCESS

    usage = v11_env.gateway.get_task_verification_probe_usage(snap_exec1.task_id)
    assert usage.probes_used == 6
    assert usage.max_probes == 6
    assert usage.remaining == 0

    # Replaying an already-completed probe step does not consume a new slot
    replay = v11_env.gateway.execute_verification_probe(
        VerificationProbeIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap_exec1.task_id,
            execution_id=snap_exec1.execution_id,
            parent_action_receipt_id=action_1.receipt_id,
            logical_step_id="verify:exec1:1",
            probe_tool_id=NOTES_LIST_NOTES_ID,
            probe_tool_version="1.0.0",
            arguments={"query": "Budget"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )
    assert replay.replayed_from_receipt is True

    # 7th probe in execution 1 is blocked
    with pytest.raises(VerificationProbeBudgetExceededError) as exc_info:
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap_exec1.task_id,
                execution_id=snap_exec1.execution_id,
                parent_action_receipt_id=action_1.receipt_id,
                logical_step_id="verify:exec1:7",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={"query": "Budget"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )
    assert exc_info.value.probes_used == 6
    assert exc_info.value.max_probes == 6

    # Starting a NEW execution_id for the SAME task_id CANNOT reset the task-scoped probe budget
    snap_exec2 = v11_env.start_new_execution(snap_exec1.task_id, claim_epoch=2)
    assert snap_exec2.execution_id != snap_exec1.execution_id

    action_2 = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap_exec2.task_id,
            execution_id=snap_exec2.execution_id,
            logical_step_id="action-exec2",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Budget Exec 2", "body": "Still capped"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=2,
        )
    )

    with pytest.raises(VerificationProbeBudgetExceededError) as exc_info_2:
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap_exec2.task_id,
                execution_id=snap_exec2.execution_id,
                parent_action_receipt_id=action_2.receipt_id,
                logical_step_id="verify:exec2:1",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={"query": "Budget Exec 2"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=2,
            )
        )
    assert exc_info_2.value.probes_used == 6
    assert exc_info_2.value.max_probes == 6

    # Caller cannot bypass hard cap via intent.max_verification_probes_per_task > 6
    with pytest.raises(InvalidToolArgumentsError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap_exec2.task_id,
                execution_id=snap_exec2.execution_id,
                parent_action_receipt_id=action_2.receipt_id,
                logical_step_id="verify:exec2:bypass",
                probe_tool_id=NOTES_LIST_NOTES_ID,
                probe_tool_version="1.0.0",
                arguments={},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=2,
                max_verification_probes_per_task=99,
            )
        )


# =============================================================================
# 14. Explicit Probe Version Pinning — Coexistence, No Drift, & Fail-Closed
# =============================================================================


def test_verification_probe_version_pinning_no_drift_and_fail_closed(v11_env: _V11Env) -> None:
    suffix = uuid4().hex[:8]
    probe_id = f"v11.pinned_probe_{suffix}"
    action_id = f"v11.pinned_action_{suffix}"

    # Register probe@1.0.0 (READ_ONLY, ACTIVE) and action@1.0.0 pinned to probe@1.0.0
    v1_probe_def = ToolDefinition(
        tool_id=probe_id,
        tool_version="1.0.0",
        display_name="Pinned Probe v1",
        description="v1 probe schema",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema={
            "type": "object",
            "properties": {"v1_key": {"type": "string"}},
            "required": ["v1_key"],
            "additionalProperties": False,
        },
        output_schema=_EMPTY_OBJ_SCHEMA,
    )
    v11_env.tool_registry.register_tool(v1_probe_def)

    action_def = ToolDefinition(
        tool_id=action_id,
        tool_version="1.0.0",
        display_name="Pinned Action v1",
        description="Write tool pinned strictly to probe@1.0.0",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id=probe_id,
            probe_tool_version="1.0.0",
            probe_arg_mapping={"v1_key": "action_output.id"},
            assertions=(
                PostconditionAssertion(
                    kind="equals",
                    probe_field="found",
                    expected_from="literal",
                    expected_path_or_value=True,
                ),
            ),
        ),
    )
    registered_action = v11_env.tool_registry.register_tool(action_def)

    # Register probe@2.0.0 (ACTIVE, READ_ONLY) with an incompatible input schema
    v2_probe_def = ToolDefinition(
        tool_id=probe_id,
        tool_version="2.0.0",
        display_name="Pinned Probe v2",
        description="v2 breaking probe schema",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema={
            "type": "object",
            "properties": {"v2_only_key": {"type": "string"}},
            "required": ["v2_only_key"],
            "additionalProperties": False,
        },
        output_schema=_EMPTY_OBJ_SCHEMA,
    )
    v11_env.tool_registry.register_tool(v2_probe_def)

    v11_env.gateway.register_adapter(action_id, lambda _ctx, _args: {"id": "item-1"})
    v11_env.gateway.register_adapter(probe_id, lambda _ctx, args: {"found": True, "echo": dict(args)})

    v11_env.authz.update_policy_tuples(
        writes=[
            TupleKey(user=f"agent:{v11_env.agent_id}", relation="allowed_agent", object=f"tool:{tid}")
            for tid in (action_id, probe_id)
        ]
        + [
            TupleKey(
                user=f"tenant:{v11_env.tenant_id}#member",
                relation="allowed_user",
                object=f"tool:{tid}",
            )
            for tid in (action_id, probe_id)
        ]
        + [
            TupleKey(
                user=f"instance:{v11_env.instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in (action_id, probe_id)
        ],
        actor="pytest:v11_pin_setup",
    )

    snap = v11_env.new_running_task()
    action_res = v11_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            logical_step_id="step-pinned-action",
            tool_id=action_id,
            arguments={},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )

    # 1. With BOTH 1.0.0 and 2.0.0 ACTIVE, pinned execution resolves strictly to 1.0.0 (no drift)
    probe_v1_res = v11_env.gateway.execute_verification_probe(
        VerificationProbeIntent(
            tenant_id=v11_env.tenant_id,
            actor_user_id=v11_env.alice_id,
            agent_id=v11_env.agent_id,
            instance_id=v11_env.instance_id,
            task_id=snap.task_id,
            execution_id=snap.execution_id,
            parent_action_receipt_id=action_res.receipt_id,
            logical_step_id="verify:pinned-1.0.0",
            probe_tool_id=probe_id,
            probe_tool_version="1.0.0",
            arguments={"v1_key": "item-1"},
            target_resource=v11_env.notes_res,
            worker_id="worker-v11",
            claim_epoch=1,
        )
    )
    assert probe_v1_res.tool_version == "1.0.0"

    # 2. Missing probe_tool_version=None fails closed (never resolves to latest 2.0.0)
    with pytest.raises(InvalidVerificationProbeError, match="explicit pinned probe_tool_version"):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:unpinned-none",
                probe_tool_id=probe_id,
                probe_tool_version=None,
                arguments={"v2_only_key": "item-1"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 3. Attempting to substitute 2.0.0 for an action pinned to 1.0.0 fails closed
    with pytest.raises(InvalidVerificationProbeError, match="PARENT_VERIFICATION_SPEC_MISMATCH"):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:wrong-2.0.0",
                probe_tool_id=probe_id,
                probe_tool_version="2.0.0",
                arguments={"v2_only_key": "item-1"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 4. Idempotent re-registration of action@1.0.0 still works while probe@1.0.0 and probe@2.0.0 coexist
    assert v11_env.tool_registry.register_tool(action_def) == registered_action

    # 5. Deprecating probe@1.0.0 fails MOD-08 probe execution closed even though 2.0.0 is ACTIVE
    v11_env.tool_registry.set_tool_status(probe_id, "1.0.0", ToolStatus.DEPRECATED)
    with pytest.raises(UnknownOrDisabledToolError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:after-deprecate",
                probe_tool_id=probe_id,
                probe_tool_version="1.0.0",
                arguments={"v1_key": "item-1"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # 6. Re-enabling 1.0.0 restores execution; disabling it also fails MOD-07 registration & MOD-08 execution
    v11_env.tool_registry.set_tool_status(probe_id, "1.0.0", ToolStatus.DISABLED)
    with pytest.raises(UnknownOrDisabledToolError):
        v11_env.gateway.execute_verification_probe(
            VerificationProbeIntent(
                tenant_id=v11_env.tenant_id,
                actor_user_id=v11_env.alice_id,
                agent_id=v11_env.agent_id,
                instance_id=v11_env.instance_id,
                task_id=snap.task_id,
                execution_id=snap.execution_id,
                parent_action_receipt_id=action_res.receipt_id,
                logical_step_id="verify:after-disable",
                probe_tool_id=probe_id,
                probe_tool_version="1.0.0",
                arguments={"v1_key": "item-1"},
                target_resource=v11_env.notes_res,
                worker_id="worker-v11",
                claim_epoch=1,
            )
        )

    # Registering a new action version pinned to disabled 1.0.0 must fail even when 2.0.0 is ACTIVE
    with pytest.raises(ValueError, match="does not exist or is not ACTIVE"):
        v11_env.tool_registry.register_tool(
            ToolDefinition(
                tool_id=action_id,
                tool_version="1.1.0",
                display_name="Pinned Action v1.1",
                description="Must fail if pinned probe@1.0.0 is disabled",
                adapter_type=AdapterType.NATIVE_PYTHON,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
                input_schema=_EMPTY_OBJ_SCHEMA,
                output_schema=_EMPTY_OBJ_SCHEMA,
                verification_spec=action_def.verification_spec,
            )
        )
