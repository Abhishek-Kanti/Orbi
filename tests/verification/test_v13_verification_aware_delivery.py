"""Verification Loop V1.3 tests: MOD-18 verification-aware user-facing delivery disclosure."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import format_telegram_messages
from orbi.modules.mod03_tasks import (
    OutboxEventType,
    PostgresTaskStateStore,
    TaskManager,
    TaskStatus,
    VerificationScope,
    VerificationStatus,
)
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    ModelAdapterError,
    ModelAdapterPort,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolVerificationSpec,
    VerificationMethod,
    VerificationPolicy,
)
from orbi.modules.mod08_gateway import (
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
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod18_delivery import (
    ChannelDeliveryError,
    ContentFormat,
    DeliveryService,
    DeliveryStatus,
)
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    register_starter_tools,
)

_EMPTY_OBJ_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {},
    "additionalProperties": True,
}


@dataclass
class _FakeTelegramSender:
    channel_name: str = "telegram"
    fail_first_n: int = 0
    retryable: bool = True
    sent_messages: list[dict[str, Any]] = field(default_factory=list)
    attempts: int = 0

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: Any = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> str:
        self.attempts += 1
        if self.attempts <= self.fail_first_n:
            raise ChannelDeliveryError("Transient Telegram timeout", retryable=self.retryable)
        msg_id = f"tg-v13-{self.attempts}"
        self.sent_messages.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_to_message_id": reply_to_message_id,
                "presentation": presentation,
                "content_format": content_format,
                "message_id": msg_id,
            }
        )
        return msg_id


@dataclass
class _V13Env:
    pools: DatabasePools
    settings: OrbiSettings
    audit: AuditService
    tool_registry: ToolRegistry
    agent_registry: AgentRegistry
    authz: AuthorizationService
    discovery: ToolDiscoveryService
    task_state: PostgresTaskStateStore
    task_manager: TaskManager
    gateway: ToolExecutionGateway
    delivery: DeliveryService
    sender: _FakeTelegramSender
    tenant_id: UUID
    alice_id: UUID
    agent_id: str
    instance_id: str
    clock_res: str
    notes_res: str
    chat_id: str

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
        self.authz.update_policy_tuples(writes=writes, actor="pytest:v13_grant")

    def create_telegram_task(self, *, title: str, goal: str, target_resource: str | None = None):
        return self.task_manager.create_task(
            tenant_id=self.tenant_id,
            owner_user_id=self.alice_id,
            agent_id=self.agent_id,
            title=title,
            input_payload={
                "goal": goal,
                "target_resource": target_resource or self.notes_res,
                "reply_channel": "telegram",
                "reply_chat_id": self.chat_id,
                "reply_to_message_id": 101,
            },
        )


@pytest.fixture
def v13_env(db_pools: DatabasePools, m0_settings: OrbiSettings) -> _V13Env:
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    agent_id = f"v13_agent_{suffix}"
    instance_id = f"v13_inst_{suffix}"
    clock_res = f"clock_v13_{suffix}"
    notes_res = f"notes_v13_{suffix}"
    chat_id = f"tg-chat-{suffix}"
    fixed_now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, f"v13-{suffix}", f"V1.3 Tenant {suffix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name, status)
            VALUES (%s, %s, %s, 'ACTIVE')
            """,
            (alice_id, f"alice_v13_{suffix}", "Alice V1.3"),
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
        store_name=f"orbi-v13-{suffix}",
    )
    authz.bootstrap(actor="pytest:v13_bootstrap")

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
        actor="pytest:v13_starter",
    )

    starter_ids = (UTILITY_GET_CURRENT_TIME_ID, "notes.list_notes", NOTES_ADD_NOTE_ID)
    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="V1.3 Delivery Agent",
            role_description="Test agent for Verification Loop V1.3 delivery tests",
            max_steps_per_turn=8,
            max_tokens_per_turn=16000,
            configured_tool_ids=starter_ids,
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
                for tid in starter_ids
            ),
            *(
                TupleKey(
                    user=f"tenant:{tenant_id}#member",
                    relation="allowed_user",
                    object=f"tool:{tid}",
                )
                for tid in starter_ids
            ),
            *(
                TupleKey(
                    user=f"instance:{instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{tid}",
                )
                for tid in starter_ids
            ),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
            TupleKey(user=f"user:{alice_id}", relation="reader", object=f"resource:{clock_res}"),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
            TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{notes_res}"),
        ],
        actor="pytest:v13_policy",
    )

    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    sender = _FakeTelegramSender()
    delivery = DeliveryService(
        db_pools,
        task_manager=task_manager,
        audit_service=audit,
        max_attempts=3,
        extra_secrets=("sk-proj-v13-topsecret-token",),
    )
    delivery.register_sender(sender)

    env = _V13Env(
        pools=db_pools,
        settings=m0_settings,
        audit=audit,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        authz=authz,
        discovery=discovery,
        task_state=task_state,
        task_manager=task_manager,
        gateway=gateway,
        delivery=delivery,
        sender=sender,
        tenant_id=tenant_id,
        alice_id=alice_id,
        agent_id=agent_id,
        instance_id=instance_id,
        clock_res=clock_res,
        notes_res=notes_res,
        chat_id=chat_id,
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


# =============================================================================
# 1. VERIFIED Delivery & NOT_REQUIRED Backward Compatibility
# =============================================================================


def test_verified_and_not_required_delivery_preserve_normal_responses(v13_env: _V13Env) -> None:
    # A. VERIFIED pilot: notes.add_note@1.1.0 -> notes.list_notes@1.0.0 -> normal reply
    stub_v = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving note.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-v13-ver",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "V1.3 Verified Note", "body": "Confirmed persisted"},
                        target_resource=v13_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Saved your **V1.3 Verified Note**.",
                tool_calls=(),
            ),
        ]
    )
    rt_v = v13_env.build_runtime(stub_v)
    t_ver = v13_env.create_telegram_task(title="Verified note", goal="Save V1.3 Verified Note")
    outcome_v = rt_v.poll_and_run_once(worker_id="w-v13-ver")
    assert outcome_v is not None
    assert outcome_v.status == TaskStatus.COMPLETED
    assert outcome_v.verification_status == VerificationStatus.VERIFIED

    receipt_v = v13_env.delivery.deliver_next_pending(worker_id="d-v13-ver")
    assert receipt_v is not None
    assert receipt_v.task_id == t_ver.task_id
    assert receipt_v.status == DeliveryStatus.SENT
    assert receipt_v.rendered_text == "Saved your **V1.3 Verified Note**."
    assert "Unverified" not in receipt_v.rendered_text
    assert "Verification Failed" not in receipt_v.rendered_text

    # B. NOT_REQUIRED: read-only tool without verification_spec -> normal reply, no internals
    stub_nr = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Checking time.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-v13-nr",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                        target_resource=v13_env.clock_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="It is 12:00 UTC.", tool_calls=()),
        ]
    )
    rt_nr = v13_env.build_runtime(stub_nr)
    t_nr = v13_env.create_telegram_task(
        title="Read-only time",
        goal="What time is it?",
        target_resource=v13_env.clock_res,
    )
    outcome_nr = rt_nr.poll_and_run_once(worker_id="w-v13-nr")
    assert outcome_nr is not None
    assert outcome_nr.status == TaskStatus.COMPLETED
    assert outcome_nr.verification_status == VerificationStatus.NOT_REQUIRED

    receipt_nr = v13_env.delivery.deliver_next_pending(worker_id="d-v13-nr")
    assert receipt_nr is not None
    assert receipt_nr.task_id == t_nr.task_id
    assert receipt_nr.status == DeliveryStatus.SENT
    assert receipt_nr.rendered_text == "It is 12:00 UTC."
    assert "verification" not in receipt_nr.rendered_text.lower()

    # C. Legacy task completed without any "verification" key in result_payload -> backward compatible
    t_legacy = v13_env.create_telegram_task(title="Legacy completion", goal="Say hi")
    claimed = v13_env.task_manager.claim_next_task(worker_id="w-v13-legacy")
    assert claimed is not None and claimed.task.task_id == t_legacy.task_id
    v13_env.task_manager.complete_task_turn(
        task_id=t_legacy.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={"final_answer": "Hello from legacy payload!"},
    )
    receipt_legacy = v13_env.delivery.deliver_next_pending(worker_id="d-v13-legacy")
    assert receipt_legacy is not None
    assert receipt_legacy.task_id == t_legacy.task_id
    assert receipt_legacy.rendered_text == "Hello from legacy payload!"


# =============================================================================
# 2. UNVERIFIED Disclosure (with Telegram HTML Formatting & Empty Answer Guard)
# =============================================================================


def test_unverified_delivery_explicitly_discloses_unconfirmed_outcome(v13_env: _V13Env) -> None:
    be_tool_id = f"custom.v13_be_{uuid4().hex[:6]}"
    be_def = ToolDefinition(
        tool_id=be_tool_id,
        tool_version="1.0.0",
        display_name="Best Effort Dispatch",
        description="Best-effort action whose external outcome cannot be read back",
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
            method=None,
            unverifiable_reason="External recipient delivery cannot be read back (token sk-proj-v13-topsecret-token)",
        ),
    )
    v13_env.tool_registry.register_tool(be_def)
    v13_env.grant_tools_to_agent((be_tool_id,))
    v13_env.gateway.register_adapter(be_tool_id, lambda _ctx, _args: {"accepted": True})

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Sending dispatch.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-be-1",
                        tool_id=be_tool_id,
                        arguments={"msg": "hello"},
                        target_resource=v13_env.notes_res,
                    ),
                ),
            ),
            # Optimistic LLM claim MUST NOT be delivered as definitive success
            ModelGenerateResponse(
                content="Done! Your dispatch definitely succeeded.",
                tool_calls=(),
            ),
        ]
    )
    rt = v13_env.build_runtime(stub)
    task = v13_env.create_telegram_task(title="Best effort task", goal="Send dispatch")
    outcome = rt.poll_and_run_once(worker_id="w-v13-be")
    assert outcome is not None
    assert outcome.status == TaskStatus.COMPLETED
    assert outcome.verification_status == VerificationStatus.UNVERIFIED

    receipt = v13_env.delivery.deliver_next_pending(worker_id="d-v13-be")
    assert receipt is not None
    assert receipt.task_id == task.task_id
    assert receipt.status == DeliveryStatus.SENT
    text = receipt.rendered_text
    assert text.startswith("**Completed — Outcome Unverified**")
    assert "could not be independently verified" in text
    assert f"`{be_tool_id}`" in text
    assert "External recipient delivery cannot be read back" in text
    assert "sk-proj-v13-topsecret-token" not in text
    assert "**Response (unverified):**" in text
    assert "Done! Your dispatch definitely succeeded." in text

    # Telegram Markdown-to-HTML formatting succeeds cleanly with balanced HTML tags
    chunks = format_telegram_messages(text, content_format=ContentFormat.MARKDOWN)
    assert len(chunks) == 1
    assert chunks[0].parse_mode == "HTML"
    assert "<b>Completed — Outcome Unverified</b>" in chunks[0].text
    assert f"<code>{be_tool_id}</code>" in chunks[0].text

    # Empty final_answer on UNVERIFIED must still disclose (never "Done.")
    t_empty = v13_env.create_telegram_task(title="Empty unverified", goal="Empty answer test")
    claimed = v13_env.task_manager.claim_next_task(worker_id="w-v13-be-empty")
    assert claimed is not None and claimed.task.task_id == t_empty.task_id
    v13_env.task_manager.complete_task_turn(
        task_id=t_empty.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={
            "final_answer": "",
            "verification": {
                "status": "UNVERIFIED",
                "disclosure_note": "Read-back unavailable",
            },
        },
    )
    r_empty = v13_env.delivery.deliver_next_pending(worker_id="d-v13-be-empty")
    assert r_empty is not None
    assert r_empty.rendered_text.startswith("**Completed — Outcome Unverified**")
    assert r_empty.rendered_text != "Done."
    assert "Read-back unavailable" in r_empty.rendered_text


# =============================================================================
# 3. FAILED Disclosure: Verification Failure vs Execution Failure & Defense-in-Depth
# =============================================================================


def test_failed_delivery_distinguishes_verification_failure_from_execution_failure(
    v13_env: _V13Env,
) -> None:
    # A. Verification failure: silent-drop notes.add_note@1.1.0 -> VERIFICATION_FAILED
    v13_env.gateway.register_adapter(
        NOTES_ADD_NOTE_ID,
        lambda ctx, args: {
            "note_id": str(uuid4()),
            "resource_id": ctx.target_resource,
            "title": str(args["title"]),
            "tags": [],
            "deduplicated": False,
            "created_at": "2026-11-28T12:00:00Z",
        },
    )
    stub_vf = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving note.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-vf-1",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={"title": "Dropped V1.3 Note", "body": "Body"},
                        target_resource=v13_env.notes_res,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Done!", tool_calls=()),
            ModelGenerateResponse(content="Still done!", tool_calls=()),
        ]
    )
    rt_vf = v13_env.build_runtime(stub_vf)
    t_vf = v13_env.create_telegram_task(title="Verification failure", goal="Save Dropped V1.3 Note")
    out_vf = rt_vf.poll_and_run_once(worker_id="w-v13-vf")
    assert out_vf is not None
    assert out_vf.status == TaskStatus.FAILED
    assert out_vf.error_code == "VERIFICATION_FAILED"

    r_vf = v13_env.delivery.deliver_next_pending(worker_id="d-v13-vf")
    assert r_vf is not None
    assert r_vf.task_id == t_vf.task_id
    assert r_vf.status == DeliveryStatus.SENT
    assert r_vf.rendered_text.startswith("**Verification Failed**")
    assert f"`{NOTES_ADD_NOTE_ID}`" in r_vf.rendered_text
    assert "could not verify" in r_vf.rendered_text
    assert "Execution failed" not in r_vf.rendered_text
    assert "Done!" not in r_vf.rendered_text

    # B. Execution failure: model adapter error -> Execution failed (distinct from Verification Failed)
    class _FailingModelAdapter:
        provider_name = "stub"
        model_name = "failing-stub"

        def generate(self, _request: Any) -> ModelGenerateResponse:
            raise ModelAdapterError(
                "Upstream model HTTP 503 with key sk-proj-v13-topsecret-token",
                error_code="MODEL_UNAVAILABLE",
            )

    rt_ef = v13_env.build_runtime(_FailingModelAdapter())
    t_ef = v13_env.create_telegram_task(title="Execution failure", goal="Trigger model error")
    out_ef = rt_ef.poll_and_run_once(worker_id="w-v13-ef")
    assert out_ef is not None
    assert out_ef.status == TaskStatus.FAILED
    assert out_ef.error_code == "MODEL_UNAVAILABLE"

    r_ef = v13_env.delivery.deliver_next_pending(worker_id="d-v13-ef")
    assert r_ef is not None
    assert r_ef.task_id == t_ef.task_id
    assert r_ef.rendered_text.startswith("Execution failed — unable to complete your request (MODEL_UNAVAILABLE):")
    assert "Verification Failed" not in r_ef.rendered_text
    assert "sk-proj-v13-topsecret-token" not in r_ef.rendered_text

    # C. Defense-in-depth: TASK_COMPLETED whose MOD-03 authoritative evidence is FAILED
    #    MUST NOT be presented as successful even if result_payload claims VERIFIED + "Done!"
    t_mismatch = v13_env.create_telegram_task(
        title="Authoritative MOD-03 FAILED overrides optimistic payload",
        goal="Save note",
    )
    claimed = v13_env.task_manager.claim_next_task(worker_id="w-v13-mismatch")
    assert claimed is not None and claimed.task.task_id == t_mismatch.task_id
    act_res = v13_env.gateway.execute_tool_intent(
        ToolCallIntent(
            tenant_id=v13_env.tenant_id,
            actor_user_id=v13_env.alice_id,
            agent_id=v13_env.agent_id,
            instance_id=v13_env.instance_id,
            task_id=t_mismatch.task_id,
            execution_id=t_mismatch.execution_id,
            logical_step_id="step-mismatch",
            tool_id=NOTES_ADD_NOTE_ID,
            arguments={"title": "Ghost Note", "body": "Dropped"},
            target_resource=v13_env.notes_res,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
        )
    )
    v13_env.task_manager.record_verification_evidence(
        tenant_id=v13_env.tenant_id,
        task_id=t_mismatch.task_id,
        execution_id=t_mismatch.execution_id,
        scope=VerificationScope.STEP,
        action_receipt_id=act_res.receipt_id,
        tool_id=NOTES_ADD_NOTE_ID,
        verification_method=VerificationMethod.READ_BACK_PROBE,
        status=VerificationStatus.FAILED,
        mismatch_reason="Note missing from authoritative store",
        recoverable=False,
    )
    v13_env.task_manager.complete_task_turn(
        task_id=t_mismatch.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={
            "final_answer": "All done, definitely saved!",
            "verification": {"status": "VERIFIED"},
        },
    )
    r_mismatch = v13_env.delivery.deliver_next_pending(worker_id="d-v13-mismatch")
    assert r_mismatch is not None
    assert r_mismatch.rendered_text.startswith("**Verification Failed**")
    assert "Note missing from authoritative store" in r_mismatch.rendered_text
    assert "All done, definitely saved!" not in r_mismatch.rendered_text


# =============================================================================
# 4. Missing or Malformed Verification Metadata (Fail Safe)
# =============================================================================


@pytest.mark.parametrize(
    "bad_verification",
    [
        "not-a-dict",
        12345,
        {},
        {"status": ""},
        {"status": "UNKNOWN_VERDICT"},
    ],
)
def test_malformed_verification_metadata_fails_safe_to_unverified(
    v13_env: _V13Env,
    bad_verification: Any,
) -> None:
    task = v13_env.create_telegram_task(
        title="Malformed verification metadata",
        goal="Run action",
    )
    claimed = v13_env.task_manager.claim_next_task(worker_id=f"w-v13-bad-{uuid4().hex[:4]}")
    assert claimed is not None and claimed.task.task_id == task.task_id
    v13_env.task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={
            "final_answer": "Finished your request.",
            "verification": bad_verification,
        },
    )
    receipt = v13_env.delivery.deliver_next_pending(worker_id="d-v13-bad")
    assert receipt is not None
    assert receipt.task_id == task.task_id
    assert receipt.rendered_text.startswith("**Completed — Outcome Unverified**")
    assert "malformed" in receipt.rendered_text.lower()
    assert "**Response (unverified):**" in receipt.rendered_text


def test_missing_payload_verification_still_honors_authoritative_mod03_unverified(
    v13_env: _V13Env,
) -> None:
    task = v13_env.create_telegram_task(
        title="Missing payload verification with MOD-03 record",
        goal="Run action",
    )
    claimed = v13_env.task_manager.claim_next_task(worker_id="w-v13-miss-mod03")
    assert claimed is not None and claimed.task.task_id == task.task_id
    v13_env.task_manager.record_verification_evidence(
        tenant_id=v13_env.tenant_id,
        task_id=task.task_id,
        execution_id=task.execution_id,
        scope=VerificationScope.GOAL,
        verification_method=VerificationMethod.EVIDENCE_PRESENCE,
        status=VerificationStatus.UNVERIFIED,
        mismatch_reason="Authoritative MOD-03 record says unverified",
    )
    v13_env.task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={"final_answer": "Claimed success without verification key."},
    )
    receipt = v13_env.delivery.deliver_next_pending(worker_id="d-v13-miss-mod03")
    assert receipt is not None
    assert receipt.rendered_text.startswith("**Completed — Outcome Unverified**")
    assert "Authoritative MOD-03 record says unverified" in receipt.rendered_text


# =============================================================================
# 5. Retry, Duplicate Delivery & Terminal Idempotency
# =============================================================================


def test_verification_disclosure_delivery_retry_and_duplicate_idempotency(
    v13_env: _V13Env,
) -> None:
    v13_env.sender.fail_first_n = 1
    task = v13_env.create_telegram_task(
        title="Idempotent unverified delivery",
        goal="Verify retry and dedup",
    )
    claimed = v13_env.task_manager.claim_next_task(worker_id="w-v13-idem")
    assert claimed is not None and claimed.task.task_id == task.task_id
    v13_env.task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id=claimed.worker_id,
        claim_epoch=claimed.claim_epoch,
        result_payload={
            "final_answer": "Action submitted.",
            "verification": {
                "status": "UNVERIFIED",
                "disclosure_note": "Read-back endpoint timed out",
            },
        },
    )

    # Attempt 1 fails transiently (retry scheduled, 0 sent)
    r1 = v13_env.delivery.deliver_next_pending(worker_id="d-v13-idem-1")
    assert r1 is not None
    assert r1.status == DeliveryStatus.PENDING
    assert r1.attempt_count == 1
    assert len(v13_env.sender.sent_messages) == 0

    # Attempt 2 succeeds (1 sent with exact disclosure text)
    r2 = v13_env.delivery.deliver_next_pending(worker_id="d-v13-idem-2")
    assert r2 is not None
    assert r2.status == DeliveryStatus.SENT
    assert r2.attempt_count == 2
    assert len(v13_env.sender.sent_messages) == 1
    assert r2.rendered_text.startswith("**Completed — Outcome Unverified**")
    assert "Read-back endpoint timed out" in r2.rendered_text

    # Simulate pre-ack crash by removing consumer processed marker & resetting outbox event back to PENDING:
    # MOD-18 must deduplicate via terminal SENT delivery_receipt with zero duplicate sends!
    with v13_env.pools.app_connection() as conn:
        conn.execute(
            "DELETE FROM orbi_app.task_lifecycle_processed_events WHERE task_id = %s",
            (task.task_id,),
        )
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PENDING',
                processed_at = NULL,
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL
            WHERE event_id = %s
            """,
            (r2.outbox_event_id,),
        )
    r3 = v13_env.delivery.deliver_next_pending(worker_id="d-v13-idem-3")
    assert r3 is not None
    assert r3.delivery_id == r2.delivery_id
    assert r3.status == DeliveryStatus.SENT
    assert len(v13_env.sender.sent_messages) == 1
