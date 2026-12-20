"""v0.1-I2 integration tests: Production ADR-004 Human-in-the-Loop Approvals."""

from __future__ import annotations

import asyncio
import io
import json
import time
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app.cli import run_chat_command
from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod01_telegram import (
    BindingStatus,
    IngressOutcome,
    encode_option_callback,
)
from orbi.modules.mod03_tasks import (
    ApprovalDecision,
    ApprovalSpec,
    ApprovalStatus,
    InteractionAuthorizationError,
    InteractionStatus,
    InteractionType,
    InvalidTaskStateTransitionError,
    TaskStatus,
    WaitingReason,
)
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentKind
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
)
from orbi.modules.mod08_gateway import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    ToolCallIntent,
)
from orbi.modules.mod09_authz import TupleKey, format_ref
from orbi.modules.mod18_delivery import ContentFormat, InteractionPresentation

_STRONG_HMAC = "orbi-i2-test-hmac-secret-at-least-32-bytes!!"


def _make_i2_settings(
    *,
    slug_suffix: str,
    allow_sensitive_tool_approvals: bool = True,
    enable_background_workers: bool = True,
    default_approval_ttl_seconds: int = 300,
    approval_hmac_secret: str = _STRONG_HMAC,
    worker_lease_ttl_seconds: float = 30.0,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        openfga_store_name=f"v01-i2-store-{slug_suffix}",
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"orbi-v01-i2-{slug_suffix}",
        default_agent_id=f"orbi_i2_agent_{slug_suffix}",
        owner_tenant_slug=f"v01-i2-owner-{slug_suffix}",
        owner_user_handle=f"v01_i2_owner_{slug_suffix}",
        owner_display_name="I2 Owner",
        telegram_enabled=False,
        enable_background_workers=enable_background_workers,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.2,
        worker_lease_ttl_seconds=worker_lease_ttl_seconds,
        allow_sensitive_tool_approvals=allow_sensitive_tool_approvals,
        approval_hmac_secret=SecretStr(approval_hmac_secret),
        default_approval_ttl_seconds=default_approval_ttl_seconds,
        log_to_file=False,
        log_to_console=False,
    )


def _drain_task_outbox_events(container: OrbiRuntimeContainer, task_id: UUID) -> None:
    if container.pools is None:
        return
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PROCESSED',
                processed_at = now(),
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE task_id = %s
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (task_id,),
        )


def _register_sensitive_tool(
    container: OrbiRuntimeContainer,
    *,
    tool_id: str,
    resource_id: str,
    adapter_fn: Any,
    tier: SensitivityTier = SensitivityTier.SENSITIVE_WRITE,
    extra_resource_id: str | None = None,
) -> ToolDefinition:
    """Register a SENSITIVE_WRITE / IRREVERSIBLE tool in MOD-07, MOD-06, MOD-08, and OpenFGA."""
    assert (
        container.tool_registry is not None
        and container.agent_registry is not None
        and container.gateway is not None
        and container.authz_service is not None
        and container.owner_bootstrap is not None
    )
    owner = container.owner_bootstrap
    tdef = ToolDefinition(
        tool_id=tool_id,
        tool_version="1.0.0",
        display_name="Sensitive Dispatch",
        description="Test sensitive action requiring ADR-004 approval",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=tier,
        required_resource_relation=ResourceRelation.WRITER,
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE,
        input_schema={
            "type": "object",
            "required": ["recipient", "amount"],
            "properties": {
                "recipient": {"type": "string", "minLength": 1},
                "amount": {"type": "integer", "minimum": 1},
                "api_key": {"type": "string"},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "required": ["sent", "recipient", "amount"],
            "properties": {
                "sent": {"type": "boolean"},
                "recipient": {"type": "string"},
                "amount": {"type": "integer"},
            },
        },
    )
    container.tool_registry.register_tool(tdef, actor="test:i2")
    container.gateway.register_adapter(tool_id, adapter_fn)

    existing_agent = container.agent_registry.get_agent_definition(owner.agent_id)
    assert existing_agent is not None
    new_tools = tuple(dict.fromkeys((*existing_agent.configured_tool_ids, tool_id)))
    container.agent_registry.register_agent(
        AgentDefinition(
            agent_id=existing_agent.agent_id,
            display_name=existing_agent.display_name,
            role_description=existing_agent.role_description,
            agent_kind=AgentKind.MANAGER,
            max_steps_per_turn=existing_agent.max_steps_per_turn,
            max_tokens_per_turn=existing_agent.max_tokens_per_turn,
            configured_tool_ids=new_tools,
        )
    )

    tuples = [
        TupleKey(user=f"agent:{owner.agent_id}", relation="allowed_agent", object=f"tool:{tool_id}"),
        TupleKey(user=f"user:{owner.owner_user_id}", relation="allowed_user", object=f"tool:{tool_id}"),
        TupleKey(
            user=f"instance:{container.settings.instance_id}",
            relation="allowed_instance",
            object=f"tool:{tool_id}",
        ),
        TupleKey(user=f"tenant:{owner.tenant_id}", relation="tenant", object=f"resource:{resource_id}"),
        TupleKey(user=f"user:{owner.owner_user_id}", relation="owner", object=f"resource:{resource_id}"),
    ]
    if extra_resource_id is not None:
        tuples.extend(
            [
                TupleKey(
                    user=f"tenant:{owner.tenant_id}",
                    relation="tenant",
                    object=f"resource:{extra_resource_id}",
                ),
                TupleKey(
                    user=f"user:{owner.owner_user_id}",
                    relation="owner",
                    object=f"resource:{extra_resource_id}",
                ),
            ]
        )
    container.authz_service.register_entity_tuples(writes=tuples, actor="test:i2")
    return tdef


@dataclass
class _CapturingTelegramSender:
    channel_name: str = "telegram"
    supports_interactive_choices: bool = True
    sent: list[dict[str, Any]] = field(default_factory=list)
    edits: list[dict[str, Any]] = field(default_factory=list)
    callback_acks: list[dict[str, Any]] = field(default_factory=list)

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.PLAIN_TEXT,
    ) -> str:
        msg_id = str(9000 + len(self.sent) + 1)
        self.sent.append(
            {
                "chat_id": chat_id,
                "text": text,
                "presentation": presentation,
                "message_id": msg_id,
            }
        )
        return msg_id

    def edit_message(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> None:
        self.edits.append({"chat_id": chat_id, "message_id": message_id, "text": text})

    def answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> None:
        self.callback_acks.append({"callback_query_id": callback_query_id, "text": text})


def test_i2_local_chat_approval_executes_once_and_duplicate_submission_is_idempotent() -> None:
    """Tests 1 & 8: Valid local-chat approval executes once; duplicate approve does not re-execute."""
    suffix = uuid4().hex[:8]
    tool_id = f"i2.pay_{suffix}"
    res_id = f"acct_{suffix}"
    executions: list[dict[str, Any]] = []

    def _adapter(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(dict(args))
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    settings = _make_i2_settings(slug_suffix=suffix, allow_sensitive_tool_approvals=True)
    adapter = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Requesting approval to transfer funds.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-pay-1",
                        tool_id=tool_id,
                        arguments={
                            "recipient": "alice@example.com",
                            "amount": 50,
                            "api_key": "sk-live-secret-must-be-redacted-9999",
                        },
                        target_resource=res_id,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Transfer of 50 to alice@example.com completed."),
        ]
    )
    app = create_app(settings=settings, model_adapter=adapter)
    with TestClient(app) as client:
        container: OrbiRuntimeContainer = app.state.container
        _register_sensitive_tool(container, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)

        # 1. Start chat -> pauses in WAITING_FOR_USER before adapter executes.
        r1 = client.post(
            "/api/v1/chat",
            json={"message": "Send 50 to Alice", "session_id": "i2-approve"},
        )
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["status"] == "WAITING_FOR_USER"
        assert b1["waiting_reason"] == "APPROVAL_REQUIRED"
        assert executions == []

        inter = b1["active_interaction"]
        assert inter is not None
        assert inter["interaction_type"] == "APPROVAL"
        assert inter["approval"]["tool_id"] == tool_id
        assert inter["approval"]["tool_version"] == "1.0.0"
        assert inter["approval"]["target_resource"] == f"resource:{res_id}"
        assert inter["approval"]["policy_version"] >= 1
        assert inter["approval"]["status"] == "PENDING"
        # Sensitive secret argument MUST be redacted in prompt/API; signature_hmac NEVER exposed.
        serialized = json.dumps(inter)
        assert "sk-live-secret-must-be-redacted-9999" not in serialized
        assert "signature_hmac" not in serialized
        assert "binding_digest" not in serialized
        option_ids = [o["option_id"] for o in inter["options"]]
        assert option_ids == ["approve", "reject"]

        # 2. Approve via local API (selected_option_id="approve") -> executes ONCE.
        r_app = client.post(
            f"/api/v1/interactions/{inter['interaction_id']}/respond",
            json={
                "selected_option_id": "approve",
                "expected_interaction_version": inter["interaction_version"],
                "wait": True,
                "timeout_seconds": 30.0,
            },
        )
        assert r_app.status_code == 200
        app_body = r_app.json()
        assert app_body["status"] == "RESPONDED"
        assert app_body["approval_status"] == "APPROVED"
        assert app_body["idempotent_replay"] is False
        assert app_body["task"]["status"] == "COMPLETED"
        assert len(executions) == 1
        assert executions[0]["recipient"] == "alice@example.com"
        assert executions[0]["amount"] == 50

        # Approval row is now CONSUMED in PostgreSQL.
        assert container.task_manager is not None
        approval_row = container.task_manager.get_approval(UUID(app_body["approval_id"]))
        assert approval_row is not None and approval_row.status == ApprovalStatus.CONSUMED

        # 3. Duplicate approve submission is idempotent and NEVER causes a second execution.
        r_dup = client.post(
            f"/api/v1/interactions/{inter['interaction_id']}/respond",
            json={
                "selected_option_id": "approve",
                "expected_interaction_version": inter["interaction_version"],
                "wait": False,
            },
        )
        assert r_dup.status_code == 200
        assert r_dup.json()["idempotent_replay"] is True
        assert len(executions) == 1

        # 4. Conflicting REJECT submission after APPROVE is rejected with 409 Conflict.
        r_conflict = client.post(
            f"/api/v1/interactions/{inter['interaction_id']}/respond",
            json={
                "selected_option_id": "reject",
                "expected_interaction_version": inter["interaction_version"],
            },
        )
        assert r_conflict.status_code == 409
        assert len(executions) == 1


def test_i2_rejection_executes_zero_times_and_cli_approval_works() -> None:
    """Test 2 + CLI: Rejection results in zero executions; CLI `orbi chat` handles approval prompts."""
    suffix = uuid4().hex[:8]
    tool_id = f"i2.delete_{suffix}"
    res_id = f"vault_{suffix}"
    executions: list[dict[str, Any]] = []

    def _adapter(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(dict(args))
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    settings = _make_i2_settings(slug_suffix=suffix, allow_sensitive_tool_approvals=True)
    adapter = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Requesting approval for irreversible delete.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-del-1",
                        tool_id=tool_id,
                        arguments={"recipient": "archive", "amount": 1},
                        target_resource=res_id,
                    ),
                ),
            ),
            ModelGenerateResponse(content="Understood — action cancelled as rejected."),
        ]
    )
    app = create_app(settings=settings, model_adapter=adapter)
    with TestClient(app) as client:
        container: OrbiRuntimeContainer = app.state.container
        _register_sensitive_tool(
            container,
            tool_id=tool_id,
            resource_id=res_id,
            adapter_fn=_adapter,
            tier=SensitivityTier.IRREVERSIBLE,
        )

        # Drive rejection directly through `orbi chat -m` CLI helper (selecting option 2 = Reject).
        out = io.StringIO()
        err = io.StringIO()
        rc = run_chat_command(
            base_url=str(client.base_url),
            session_id="cli-reject",
            message="Delete archive",
            client=client,  # type: ignore[arg-type]
            input_fn=lambda _p: "2",
            stdout=out,
            stderr=err,
        )
        assert rc == 0, err.getvalue()
        rendered = out.getvalue()
        assert tool_id in rendered
        assert "action cancelled as rejected" in rendered.lower()
        assert executions == []


def test_i2_telegram_callback_approval_and_unauthorized_denial_without_corruption() -> None:
    """Test 7 + Telegram: Unauthorized approver is denied without corrupting state; owner approves via Telegram."""
    suffix = uuid4().hex[:8]
    tool_id = f"i2.tg_{suffix}"
    res_id = f"tg_res_{suffix}"
    executions: list[dict[str, Any]] = []

    def _adapter(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(dict(args))
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    tg_sender = _CapturingTelegramSender()
    settings = _make_i2_settings(
        slug_suffix=suffix,
        allow_sensitive_tool_approvals=True,
        enable_background_workers=False,
    )
    app = create_app(
        settings=settings,
        model_adapter=StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Need Telegram approval.",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-tg-1",
                            tool_id=tool_id,
                            arguments={"recipient": "bob@example.com", "amount": 25},
                            target_resource=res_id,
                        ),
                    ),
                ),
                ModelGenerateResponse(content="Approved on Telegram and executed."),
            ]
        ),
        channel_sender=tg_sender,
    )
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        assert (
            container.owner_bootstrap is not None
            and container.binding_repo is not None
            and container.telegram_ingress is not None
            and container.task_manager is not None
            and container.pools is not None
        )
        owner = container.owner_bootstrap
        _register_sensitive_tool(container, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)

        owner_tg_id = 710000 + int(suffix[:4], 16)
        intruder_tg_id = 810000 + int(suffix[:4], 16)
        container.binding_repo.upsert_binding(
            tenant_id=owner.tenant_id,
            user_id=owner.owner_user_id,
            channel="telegram",
            external_user_id=str(owner_tg_id),
            external_chat_id=str(owner_tg_id),
            status=BindingStatus.ACTIVE,
        )

        # Create a second user in the same tenant (non-approver).
        intruder_user_id = uuid4()
        with container.pools.app_connection() as conn:
            conn.execute(
                "INSERT INTO orbi_app.users (user_id, handle, display_name, status) VALUES (%s, %s, 'Intruder', 'ACTIVE')",
                (intruder_user_id, f"intruder_{suffix}"),
            )
            conn.execute(
                "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'MEMBER')",
                (owner.tenant_id, intruder_user_id),
            )
        container.binding_repo.upsert_binding(
            tenant_id=owner.tenant_id,
            user_id=intruder_user_id,
            channel="telegram",
            external_user_id=str(intruder_tg_id),
            external_chat_id=str(intruder_tg_id),
            status=BindingStatus.ACTIVE,
        )

        # 1. Owner sends Telegram message -> task suspends and MOD-18 delivers Approve/Reject buttons.
        base_uid = int(uuid4().int % 900_000_000) + 10_000_000
        ing = container.telegram_ingress.handle_update(
            {
                "update_id": base_uid,
                "message": {
                    "message_id": 10,
                    "date": 1700000000,
                    "chat": {"id": owner_tg_id, "type": "private"},
                    "from": {"id": owner_tg_id, "is_bot": False, "first_name": "Owner"},
                    "text": "Send 25 to Bob",
                },
            }
        )
        assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
        task_id = ing.task_id
        try:
            container.process_once()
            task = container.task_manager.require_task(task_id)
            assert task.status == TaskStatus.WAITING_FOR_USER
            assert task.active_interaction_id is not None
            inter_id = task.active_interaction_id
            assert len(tg_sender.sent) == 1
            pres = tg_sender.sent[0]["presentation"]
            assert pres is not None
            assert [b.option_id for b in pres.buttons] == ["approve", "reject"]

            # 2. Unauthorized user clicks Approve via Telegram callback -> DENIED, approval stays PENDING!
            cb_data = encode_option_callback(
                interaction_id=inter_id,
                interaction_version=1,
                option_id="approve",
            )
            unauth = container.telegram_ingress.handle_update(
                {
                    "update_id": base_uid + 1,
                    "callback_query": {
                        "id": "cb-unauth-1",
                        "from": {"id": intruder_tg_id, "is_bot": False, "first_name": "Intruder"},
                        "chat_instance": "ci-1",
                        "data": cb_data,
                        "message": {
                            "message_id": int(tg_sender.sent[0]["message_id"]),
                            "date": 1700000001,
                            "chat": {"id": intruder_tg_id, "type": "private"},
                            "text": "prompt",
                        },
                    },
                }
            )
            assert unauth.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
            assert executions == []
            assert container.task_manager.get_interaction(inter_id).status == InteractionStatus.PENDING  # type: ignore[union-attr]

            # 3. Authorized owner clicks Approve via Telegram callback -> executes ONCE!
            auth_cb = container.telegram_ingress.handle_update(
                {
                    "update_id": base_uid + 2,
                    "callback_query": {
                        "id": "cb-owner-1",
                        "from": {"id": owner_tg_id, "is_bot": False, "first_name": "Owner"},
                        "chat_instance": "ci-1",
                        "data": cb_data,
                        "message": {
                            "message_id": int(tg_sender.sent[0]["message_id"]),
                            "date": 1700000002,
                            "chat": {"id": owner_tg_id, "type": "private"},
                            "text": "prompt",
                        },
                    },
                }
            )
            assert auth_cb.outcome == IngressOutcome.ACCEPTED
            container.process_once()
            final_task = container.task_manager.require_task(task_id)
            assert final_task.status == TaskStatus.COMPLETED
            assert len(executions) == 1
            assert executions[0]["amount"] == 25
        finally:
            _drain_task_outbox_events(container, task_id)


def test_i2_tampering_target_tool_policy_drift_and_expiry_invalidate_approvals() -> None:
    """Tests 3, 4, 5, 6: Modified args, modified target/tool, policy drift, HMAC tamper, and expiry all fail closed."""
    suffix = uuid4().hex[:8]
    tool_a = f"i2.tool_a_{suffix}"
    tool_b = f"i2.tool_b_{suffix}"
    res_a = f"res_a_{suffix}"
    res_b = f"res_b_{suffix}"
    executions: list[str] = []

    def _adapter_a(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(f"a:{args}")
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    def _adapter_b(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(f"b:{args}")
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    settings = _make_i2_settings(
        slug_suffix=suffix,
        allow_sensitive_tool_approvals=True,
        enable_background_workers=False,
    )
    app = create_app(settings=settings, model_adapter=StubModelAdapter(responses=[]))
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        assert (
            container.owner_bootstrap is not None
            and container.task_manager is not None
            and container.gateway is not None
            and container.authz_service is not None
            and container.pools is not None
        )
        owner = container.owner_bootstrap
        _register_sensitive_tool(
            container, tool_id=tool_a, resource_id=res_a, extra_resource_id=res_b, adapter_fn=_adapter_a
        )
        _register_sensitive_tool(
            container, tool_id=tool_b, resource_id=res_a, adapter_fn=_adapter_b
        )

        created_tasks: list[UUID] = []

        def _issue_approved(
            *,
            step_label: str,
            tool_id: str = tool_a,
            resource: str = res_a,
            args: dict[str, Any] | None = None,
            ttl_seconds: int = 300,
            approve_now: bool = True,
        ) -> tuple[Any, UUID, UUID]:
            task = container.task_manager.create_task(  # type: ignore[union-attr]
                tenant_id=owner.tenant_id,
                owner_user_id=owner.owner_user_id,
                agent_id=owner.agent_id,
                title=f"i2-{step_label}",
            )
            created_tasks.append(task.task_id)
            claimed = container.task_manager.claim_next_task(worker_id=f"w-{step_label}")  # type: ignore[union-attr]
            assert claimed is not None and claimed.task.task_id == task.task_id
            prep = container.task_manager.prepare_suspension(  # type: ignore[union-attr]
                task_id=task.task_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                logical_interaction_key=f"app:{step_label}",
                interaction_type=InteractionType.APPROVAL,
                waiting_reason=WaitingReason.APPROVAL_REQUIRED,
                prompt_payload={"tool_id": tool_id, "target_resource": format_ref("resource", resource)},
                approval_spec=ApprovalSpec(
                    user_id=format_ref("user", str(owner.owner_user_id)),
                    tool_id=tool_id,
                    tool_version="1.0.0",
                    target_resource=format_ref("resource", resource),
                    arguments=args or {"recipient": "alice", "amount": 10},
                    ttl_seconds=ttl_seconds,
                ),
            )
            assert prep.approval is not None
            container.task_manager.commit_suspension_waiting(  # type: ignore[union-attr]
                task_id=task.task_id,
                interaction_id=prep.interaction.interaction_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                checkpoint_id=f"ckpt-{step_label}",
            )
            if not approve_now:
                return task, prep.interaction.interaction_id, prep.approval.approval_id
            container.task_manager.submit_interaction_response(  # type: ignore[union-attr]
                interaction_id=prep.interaction.interaction_id,
                responder_user_id=owner.owner_user_id,
                decision=ApprovalDecision.APPROVE,
                expected_tenant_id=owner.tenant_id,
            )
            resumed = container.task_manager.claim_next_task(worker_id=f"w-res-{step_label}")  # type: ignore[union-attr]
            assert resumed is not None and resumed.task.task_id == task.task_id
            return resumed, prep.interaction.interaction_id, prep.approval.approval_id

        try:
            # A. Test 3: Modified arguments invalidate approval (ACTION_BINDING_MISMATCH).
            resumed_args, _, app_args = _issue_approved(step_label="mod-args")
            with pytest.raises(ApprovalInvalidatedError) as exc_args:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_args.task.task_id,
                        execution_id=resumed_args.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_a,
                        arguments={"recipient": "alice", "amount": 9999},  # tampered amount!
                        target_resource=res_a,
                        worker_id=resumed_args.worker_id,
                        claim_epoch=resumed_args.claim_epoch,
                        approval_id=app_args,
                    )
                )
            assert exc_args.value.reason == "ACTION_BINDING_MISMATCH"
            assert container.task_manager.get_approval(app_args).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # B. Test 4a: Modified target_resource invalidates approval.
            resumed_tgt, _, app_tgt = _issue_approved(step_label="mod-tgt")
            with pytest.raises(ApprovalInvalidatedError) as exc_tgt:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_tgt.task.task_id,
                        execution_id=resumed_tgt.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_a,
                        arguments={"recipient": "alice", "amount": 10},
                        target_resource=res_b,  # different target resource!
                        worker_id=resumed_tgt.worker_id,
                        claim_epoch=resumed_tgt.claim_epoch,
                        approval_id=app_tgt,
                    )
                )
            assert exc_tgt.value.reason == "ACTION_BINDING_MISMATCH"
            assert container.task_manager.get_approval(app_tgt).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # C. Test 4b: Modified tool_id invalidates approval.
            resumed_tool, _, app_tool = _issue_approved(step_label="mod-tool")
            with pytest.raises(ApprovalInvalidatedError) as exc_tool:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_tool.task.task_id,
                        execution_id=resumed_tool.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_b,  # different tool!
                        arguments={"recipient": "alice", "amount": 10},
                        target_resource=res_a,
                        worker_id=resumed_tool.worker_id,
                        claim_epoch=resumed_tool.claim_epoch,
                        approval_id=app_tool,
                    )
                )
            assert exc_tool.value.reason == "ACTION_BINDING_MISMATCH"
            assert container.task_manager.get_approval(app_tool).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # D. Tampered HMAC in DB fails closed (TAMPERED_BINDING_OR_HMAC).
            resumed_hmac, _, app_hmac = _issue_approved(step_label="tamper-hmac")
            with container.pools.app_connection() as conn:
                conn.execute(
                    "UPDATE orbi_app.approval_requests SET signature_hmac = %s WHERE approval_id = %s",
                    ("0" * 64, app_hmac),
                )
            with pytest.raises(ApprovalInvalidatedError) as exc_hmac:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_hmac.task.task_id,
                        execution_id=resumed_hmac.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_a,
                        arguments={"recipient": "alice", "amount": 10},
                        target_resource=res_a,
                        worker_id=resumed_hmac.worker_id,
                        claim_epoch=resumed_hmac.claim_epoch,
                        approval_id=app_hmac,
                    )
                )
            assert exc_hmac.value.reason == "TAMPERED_BINDING_OR_HMAC"
            assert container.task_manager.get_approval(app_hmac).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # E. Test 5: Policy version drift invalidates approval at both MOD-03 and MOD-08.
            _, inter_pol_pre, app_pol_pre = _issue_approved(
                step_label="policy-drift-pre", approve_now=False
            )
            resumed_pol, _, app_pol = _issue_approved(step_label="policy-drift-post")
            # Perform an OpenFGA policy mutation via update_policy_tuples to bump policy_version.
            drift_tuple = TupleKey(
                user=f"tenant:{owner.tenant_id}",
                relation="tenant",
                object=f"resource:drift_{suffix}",
            )
            container.authz_service.update_policy_tuples(writes=[drift_tuple], actor="test:i2")

            # E1: MOD-03 rejects approval response on policy_version drift.
            with pytest.raises(InvalidTaskStateTransitionError, match="policy_version drift"):
                container.task_manager.submit_interaction_response(
                    interaction_id=inter_pol_pre,
                    responder_user_id=owner.owner_user_id,
                    decision=ApprovalDecision.APPROVE,
                    expected_tenant_id=owner.tenant_id,
                )
            assert container.task_manager.get_approval(app_pol_pre).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # E2: MOD-08 rejects already-approved token on policy_version drift before execution.
            with pytest.raises(ApprovalInvalidatedError) as exc_pol:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_pol.task.task_id,
                        execution_id=resumed_pol.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_a,
                        arguments={"recipient": "alice", "amount": 10},
                        target_resource=res_a,
                        worker_id=resumed_pol.worker_id,
                        claim_epoch=resumed_pol.claim_epoch,
                        approval_id=app_pol,
                    )
                )
            assert exc_pol.value.reason == "POLICY_VERSION_DRIFT"
            assert container.task_manager.get_approval(app_pol).status == ApprovalStatus.INVALIDATED  # type: ignore[union-attr]

            # F. Test 6: Expired approval cannot be approved or executed.
            _, inter_exp, app_exp = _issue_approved(
                step_label="expired-pre", ttl_seconds=1, approve_now=False
            )
            time.sleep(1.2)
            with pytest.raises(InvalidTaskStateTransitionError, match="expired"):
                container.task_manager.submit_interaction_response(
                    interaction_id=inter_exp,
                    responder_user_id=owner.owner_user_id,
                    decision=ApprovalDecision.APPROVE,
                    expected_tenant_id=owner.tenant_id,
                )
            assert container.task_manager.get_approval(app_exp).status == ApprovalStatus.EXPIRED  # type: ignore[union-attr]

            resumed_exp2, _, app_exp2 = _issue_approved(step_label="expired-post", ttl_seconds=1)
            time.sleep(1.2)
            with pytest.raises(ApprovalInvalidatedError) as exc_exp2:
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=resumed_exp2.task.task_id,
                        execution_id=resumed_exp2.task.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_a,
                        arguments={"recipient": "alice", "amount": 10},
                        target_resource=res_a,
                        worker_id=resumed_exp2.worker_id,
                        claim_epoch=resumed_exp2.claim_epoch,
                        approval_id=app_exp2,
                    )
                )
            assert exc_exp2.value.reason == "EXPIRED"
            assert container.task_manager.get_approval(app_exp2).status == ApprovalStatus.EXPIRED  # type: ignore[union-attr]

            assert executions == []
        finally:
            for tid in created_tasks:
                with container.pools.app_connection() as conn:
                    conn.execute(
                        "UPDATE orbi_app.tasks SET status = 'CANCELLED', updated_at = now() "
                        "WHERE task_id = %s AND status NOT IN ('COMPLETED','FAILED','CANCELLED','EXPIRED','CANCELLED_AFTER_EXTERNAL_COMMIT')",
                        (tid,),
                    )
                _drain_task_outbox_events(container, tid)


def test_i2_restart_while_waiting_preserves_approval_and_restart_after_dispatch_has_no_duplicate() -> None:
    """Tests 9 & 10: Process restart while waiting preserves approval; crash/restart after dispatch executes once."""
    suffix = uuid4().hex[:8]
    tool_id = f"i2.restart_{suffix}"
    res_id = f"restart_res_{suffix}"
    executions: list[dict[str, Any]] = []

    def _adapter(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(dict(args))
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    settings_manual = _make_i2_settings(
        slug_suffix=suffix,
        allow_sensitive_tool_approvals=True,
        enable_background_workers=False,
        worker_lease_ttl_seconds=0.45,
    )

    # --- Process 1: Start task and pause in WAITING_FOR_USER, then shut down cleanly ---
    app1 = create_app(
        settings=settings_manual,
        model_adapter=StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Requesting approval before restart.",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-restart-1",
                            tool_id=tool_id,
                            arguments={"recipient": "carol@example.com", "amount": 77},
                            target_resource=res_id,
                        ),
                    ),
                ),
            ]
        ),
    )
    task_id: UUID
    inter_id: UUID
    with TestClient(app1) as client1:
        c1: OrbiRuntimeContainer = app1.state.container
        _register_sensitive_tool(c1, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)
        r_submit = client1.post(
            "/api/v1/chat",
            json={"message": "Send 77 to Carol", "session_id": "restart-sess", "wait": False},
        )
        assert r_submit.status_code == 202
        task_id = UUID(r_submit.json()["task_id"])
        c1.process_once()
        v1 = client1.get(f"/api/v1/tasks/{task_id}").json()
        assert v1["status"] == "WAITING_FOR_USER"
        assert v1["active_interaction"] is not None
        inter_id = UUID(v1["active_interaction"]["interaction_id"])
        assert executions == []

    # --- Process 2: Fresh container over same PG/OpenFGA; pending approval survives restart! ---
    # Approve, run resumed turn (adapter executes ONCE), then simulate crash BEFORE complete_task_turn!
    class _CrashBeforeCommit(RuntimeError):
        pass

    app2 = create_app(
        settings=settings_manual,
        model_adapter=StubModelAdapter(
            responses=[ModelGenerateResponse(content="Executed once after restart.")]
        ),
    )
    with TestClient(app2) as client2:
        c2: OrbiRuntimeContainer = app2.state.container
        _register_sensitive_tool(c2, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)
        listed = client2.get("/api/v1/interactions", params={"task_id": str(task_id)}).json()
        assert listed["count"] == 1
        assert listed["interactions"][0]["interaction_id"] == str(inter_id)
        assert listed["interactions"][0]["approval"]["status"] == "PENDING"

        # Approve via local API after restart.
        resp = client2.post(
            f"/api/v1/interactions/{inter_id}/respond",
            json={"decision": "APPROVE", "wait": False},
        )
        assert resp.status_code == 200
        assert resp.json()["approval_status"] == "APPROVED"

        assert c2.task_manager is not None and c2.agent_runtime is not None
        claimed2 = c2.task_manager.claim_next_task(worker_id="w-crash-2", lease_ttl_seconds=0.45)
        assert claimed2 is not None and claimed2.task.task_id == task_id

        with pytest.raises(_CrashBeforeCommit):
            c2.agent_runtime.run_claimed_task(
                claimed2,
                lease_ttl_seconds=0.45,
                before_commit_hook=lambda: (_ for _ in ()).throw(_CrashBeforeCommit("crash")),
            )
        assert len(executions) == 1

    # --- Process 3: Wait for short lease expiry, restart fresh container, recover -> ZERO duplicate execution! ---
    time.sleep(0.6)
    app3 = create_app(
        settings=settings_manual,
        model_adapter=StubModelAdapter(
            responses=[ModelGenerateResponse(content="Recovered after crash without duplicate execution.")]
        ),
    )
    with TestClient(app3) as client3:
        c3: OrbiRuntimeContainer = app3.state.container
        _register_sensitive_tool(c3, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)
        try:
            c3.process_once()
            v3 = client3.get(f"/api/v1/tasks/{task_id}").json()
            assert v3["status"] == "COMPLETED"
            assert len(executions) == 1  # Strictly ONCE across crash + restart!
        finally:
            _drain_task_outbox_events(c3, task_id)


def test_i2_approval_config_failure_and_disabled_flag_block_sensitive_execution() -> None:
    """Test 11: Disabled flag or invalid/missing HMAC config blocks sensitive execution fail-closed."""
    suffix = uuid4().hex[:8]
    tool_id = f"i2.disabled_{suffix}"
    res_id = f"disabled_res_{suffix}"
    executions: list[dict[str, Any]] = []

    def _adapter(_ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        executions.append(dict(args))
        return {"sent": True, "recipient": args["recipient"], "amount": args["amount"]}

    # 1. Invalid config: allow_sensitive_tool_approvals=True with weak HMAC fails closed.
    with pytest.raises(ValueError, match="approval_hmac_secret"):
        OrbiSettings(
            _env_file=None,
            allow_sensitive_tool_approvals=True,
            approval_hmac_secret="weak",
        )

    # 2. Container with allow_sensitive_tool_approvals=False blocks sensitive execution fail-closed.
    settings_disabled = _make_i2_settings(
        slug_suffix=suffix,
        allow_sensitive_tool_approvals=False,
        enable_background_workers=False,
    )
    app = create_app(
        settings=settings_disabled,
        model_adapter=StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Attempting sensitive tool while disabled.",
                    tool_calls=(
                        ModelToolCall(
                            call_id="tc-dis-1",
                            tool_id=tool_id,
                            arguments={"recipient": "dave", "amount": 5},
                            target_resource=res_id,
                        ),
                    ),
                ),
                ModelGenerateResponse(content="Tool was blocked because approvals are disabled."),
            ]
        ),
    )
    with TestClient(app) as client:
        container: OrbiRuntimeContainer = app.state.container
        assert (
            container.owner_bootstrap is not None
            and container.task_manager is not None
            and container.gateway is not None
        )
        owner = container.owner_bootstrap
        _register_sensitive_tool(container, tool_id=tool_id, resource_id=res_id, adapter_fn=_adapter)

        r = client.post(
            "/api/v1/chat",
            json={"message": "Try disabled sensitive tool", "session_id": "dis-sess", "wait": False},
        )
        task_id = UUID(r.json()["task_id"])
        try:
            container.process_once()
            view = client.get(f"/api/v1/tasks/{task_id}").json()
            assert view["status"] == "COMPLETED"
            assert executions == []

            # Direct MOD-08 call with an arbitrary approval_id ALSO raises ApprovalRequiredError.
            t2 = container.task_manager.create_task(
                tenant_id=owner.tenant_id,
                owner_user_id=owner.owner_user_id,
                agent_id=owner.agent_id,
                title="direct-blocked",
            )
            claimed2 = container.task_manager.claim_next_task(worker_id="w-dis-2")
            assert claimed2 is not None and claimed2.task.task_id == t2.task_id
            with pytest.raises(ApprovalRequiredError):
                container.gateway.execute_tool_intent(
                    ToolCallIntent(
                        tenant_id=owner.tenant_id,
                        actor_user_id=owner.owner_user_id,
                        agent_id=owner.agent_id,
                        instance_id=container.settings.instance_id,
                        task_id=t2.task_id,
                        execution_id=t2.execution_id,
                        logical_step_id="step-1",
                        tool_id=tool_id,
                        arguments={"recipient": "dave", "amount": 5},
                        target_resource=res_id,
                        worker_id=claimed2.worker_id,
                        claim_epoch=claimed2.claim_epoch,
                        approval_id=uuid4(),
                    )
                )
            assert executions == []
            container.task_manager.complete_task_turn(
                task_id=t2.task_id,
                worker_id=claimed2.worker_id,
                claim_epoch=claimed2.claim_epoch,
                result_payload={"final_answer": "blocked"},
            )
            _drain_task_outbox_events(container, t2.task_id)
        finally:
            _drain_task_outbox_events(container, task_id)
