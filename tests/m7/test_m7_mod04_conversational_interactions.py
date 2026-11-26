"""M7 (Pre-Stage 2): MOD-04 conversational structured choice integration tests.

Verifies:
- `interaction.request_choice` schema, deterministic validation/sanitization, and provider schemas
- Channel-agnostic `supports_interactive_choices` capability gating & prompt invariance
- Fail-closed mixed tool-call safety (`READ_ONLY` executes first; any write/sensitive/unknown rejects batch)
- Normal informational lists remaining ordinary text without creating interaction rows
- Full E2E pizza/burger/fried-chicken lifecycle: Telegram ingress -> MOD-03 suspension ->
  LangGraph checkpoint -> MOD-18/MOD-01 inline keyboard -> unauthorized denial -> owner tap ->
  replay idempotency -> MOD-04 paired ToolMessage resume -> agent follow-up delivery (+ pagination)
- Atomic, idempotent, deadlock-free interaction expiry cascade, proactive UI cleanup,
  zero auto-resume after expiry, concurrent callback/reconciler race, and standalone isolation
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from aiogram.types import InlineKeyboardMarkup, Update

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import (
    AiogramTelegramSender,
    ChannelBindingRepository,
    IngressOutcome,
    TelegramIngressService,
    default_clock_resource_for_tenant,
    default_notes_resource_for_user,
)
from orbi.modules.mod03_tasks import (
    InteractionStatus,
    InteractionType,
    InvalidTaskStateTransitionError,
    OutboxEventType,
    OutboxStatus,
    PostgresTaskStateStore,
    PresentationKind,
    TaskManager,
    TaskStatus,
)
from orbi.modules.mod04_runtime import (
    INTERACTION_REQUEST_CHOICE_ACTION,
    AgentRuntime,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelMessage,
    ModelRole,
    ModelToolCall,
    OrbiPostgresCheckpointer,
    StubModelAdapter,
    ToolSchemaSpec,
    build_interaction_request_choice_tool_spec,
    build_interactive_choice_guidance_section,
    validate_and_normalize_choice_request,
)
from orbi.modules.mod04_runtime.model_adapter import (
    _build_cohere_v2_tools,
    _build_provider_tool_definitions,
    _to_langchain_messages,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentKind, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
)
from orbi.modules.mod08_gateway import ToolExecutionGateway
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
)
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod18_delivery import DeliveryService, DeliveryStatus
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    register_starter_tools,
)

_HMAC_SECRET = "m7-mod04-choice-test-hmac-secret-2026"
_OBJ_SCHEMA = {"type": "object", "properties": {}, "additionalProperties": True}


def _settings(**overrides: Any) -> OrbiSettings:
    base: dict[str, Any] = {
        "model_provider": "stub",
        "model_name": "stub-deterministic-v1",
        "telegram_enabled": False,
        "enable_background_workers": False,
        "approval_hmac_secret": _HMAC_SECRET,
        "memory_tools_enabled": False,
        "memory_extraction_enabled": False,
    }
    base.update(overrides)
    return OrbiSettings(_env_file=None, **base)


def _text_update(
    *,
    update_id: int,
    user_id: int,
    chat_id: int,
    message_id: int,
    text: str,
) -> Update:
    return Update.model_validate(
        {
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": 1732400000,
                "chat": {"id": chat_id, "type": "private"},
                "from": {"id": user_id, "is_bot": False, "first_name": "User"},
                "text": text,
            },
        }
    )


def _callback_update(
    *,
    update_id: int,
    callback_query_id: str,
    user_id: int,
    chat_id: int,
    message_id: int,
    data: str,
) -> Update:
    return Update.model_validate(
        {
            "update_id": update_id,
            "callback_query": {
                "id": callback_query_id,
                "from": {"id": user_id, "is_bot": False, "first_name": "User"},
                "chat_instance": f"ci-{chat_id}",
                "message": {
                    "message_id": message_id,
                    "date": 1732400000,
                    "chat": {"id": chat_id, "type": "private"},
                    "text": "prompt",
                },
                "data": data,
            },
        }
    )


class _CapturingBot:
    """In-memory aiogram Bot double capturing sent messages, edits, and callback answers."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.edited: list[dict[str, Any]] = []
        self.callback_acks: list[dict[str, Any]] = []
        self._seq = 500

    async def send_message(self, **kwargs: Any) -> Any:
        self._seq += 1
        entry = dict(kwargs)
        entry["message_id"] = self._seq
        self.sent.append(entry)
        return SimpleNamespace(message_id=self._seq)

    async def edit_message_text(self, **kwargs: Any) -> Any:
        self.edited.append(dict(kwargs))
        return SimpleNamespace(message_id=kwargs["message_id"])

    async def answer_callback_query(self, **kwargs: Any) -> bool:
        self.callback_acks.append(dict(kwargs))
        return True


def _setup_env(
    *,
    settings: OrbiSettings | None = None,
    include_sensitive_tool: bool = False,
) -> dict[str, Any]:
    cfg = settings or _settings()
    pools = DatabasePools(cfg)
    pools.open(wait=True, timeout=15.0)
    with pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PROCESSED', processed_at = now(), updated_at = now()
            WHERE status IN ('PENDING', 'PROCESSING')
            """
        )

    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    bob_id = uuid4()
    agent_id = f"m7c_agent_{suffix}"
    instance_id = f"orbi_m7c_{suffix}"
    alice_tg = 770000 + int(uuid4().int % 80000)
    bob_tg = alice_tg + 100001
    sensitive_tool_id = f"m7c_{suffix}.send_email"

    with pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"m7c-tenant-{suffix}", "M7 Choice Household"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name, status)
            VALUES (%s, %s, 'Alice', 'ACTIVE'), (%s, %s, 'Bob', 'ACTIVE')
            """,
            (alice_id, f"m7c-alice-{suffix}", bob_id, f"m7c-bob-{suffix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER'), (%s, %s, 'MEMBER')
            """,
            (tenant_id, alice_id, tenant_id, bob_id),
        )

    audit_service = AuditService(pools)
    fga_client = OpenFGAClient(cfg.openfga_api_url, timeout_seconds=10.0)
    authz_service = AuthorizationService(
        pools,
        fga_client,
        store_name=f"orbi-m7c-{suffix}",
        audit_service=audit_service,
    )
    authz_service.bootstrap(actor="pytest:m7c")

    tool_registry = ToolRegistry(pools, audit_service=audit_service)
    agent_registry = AgentRegistry(pools, audit_service=audit_service)
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz_service)
    task_store = PostgresTaskStateStore(pools, audit_service=audit_service)
    task_manager = TaskManager(
        pools,
        authz_service=authz_service,
        audit_service=audit_service,
        approval_hmac_secret=_HMAC_SECRET,
        lease_ttl_seconds=30.0,
    )
    gateway = ToolExecutionGateway(
        pools=pools,
        tool_registry=tool_registry,
        authz_service=authz_service,
        task_state=task_store,
        audit_service=audit_service,
        approval_hmac_secret=_HMAC_SECRET,
        allow_sensitive_tool_execution=False,
    )
    register_starter_tools(tool_registry, gateway, pools, actor="pytest:m7c")

    configured_tools = [
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
    ]
    if include_sensitive_tool:
        tool_registry.register_tool(
            ToolDefinition(
                tool_id=sensitive_tool_id,
                tool_version="1.0.0",
                display_name="Send Email",
                description="Sensitive outbound email",
                adapter_type=AdapterType.API_SDK,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
                input_schema=_OBJ_SCHEMA,
                output_schema=_OBJ_SCHEMA,
                required_resource_relation=ResourceRelation.WRITER,
            ),
            actor="pytest:m7c",
        )
        configured_tools.append(sensitive_tool_id)

    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="Orbi Choice Test Agent",
            role_description="Personal assistant",
            agent_kind=AgentKind.MANAGER,
            max_steps_per_turn=cfg.default_max_steps_per_task,
            max_tokens_per_turn=cfg.default_max_tokens_per_task,
            configured_tool_ids=tuple(configured_tools),
        )
    )

    clock_res = default_clock_resource_for_tenant(tenant_id)
    notes_res = default_notes_resource_for_user(alice_id)
    tuples: list[TupleKey] = [
        TupleKey(user=f"user:{alice_id}", relation="admin", object=f"tenant:{tenant_id}"),
        TupleKey(user=f"user:{bob_id}", relation="member", object=f"tenant:{tenant_id}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{instance_id}"),
        TupleKey(user=f"user:{alice_id}", relation="allowed_user", object=f"agent:{agent_id}"),
        TupleKey(user=f"user:{bob_id}", relation="allowed_user", object=f"agent:{agent_id}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
        TupleKey(user=f"tenant:{tenant_id}#member", relation="reader", object=f"resource:{clock_res}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
        TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{notes_res}"),
    ]
    for tid in configured_tools:
        tuples.extend(
            [
                TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}"),
                TupleKey(user=f"user:{alice_id}", relation="allowed_user", object=f"tool:{tid}"),
                TupleKey(user=f"instance:{instance_id}", relation="allowed_instance", object=f"tool:{tid}"),
            ]
        )
    authz_service.register_entity_tuples(writes=tuples, actor="pytest:m7c")

    binding_repo = ChannelBindingRepository(pools)
    binding_repo.upsert_binding(
        tenant_id=tenant_id,
        user_id=alice_id,
        channel="telegram",
        external_user_id=str(alice_tg),
        external_chat_id=str(alice_tg),
    )
    binding_repo.upsert_binding(
        tenant_id=tenant_id,
        user_id=bob_id,
        channel="telegram",
        external_user_id=str(bob_tg),
        external_chat_id=str(bob_tg),
    )

    delivery_service = DeliveryService(
        pools,
        task_manager=task_manager,
        audit_service=audit_service,
    )
    fake_bot = _CapturingBot()
    tg_sender = AiogramTelegramSender(fake_bot)  # type: ignore[arg-type]
    assert tg_sender.supports_interactive_choices is True
    delivery_service.register_sender(tg_sender)

    ingress = TelegramIngressService(
        pools,
        binding_repo=binding_repo,
        authz_service=authz_service,
        task_manager=task_manager,
        audit_service=audit_service,
        default_agent_id=agent_id,
        instance_id=instance_id,
        delivery_service=delivery_service,
        channel_sender=tg_sender,
    )

    checkpointer = OrbiPostgresCheckpointer(pools)
    checkpointer.setup_once()

    return {
        "settings": cfg,
        "pools": pools,
        "fga_client": fga_client,
        "audit": audit_service,
        "authz": authz_service,
        "tool_registry": tool_registry,
        "agent_registry": agent_registry,
        "discovery": discovery,
        "task_store": task_store,
        "task_manager": task_manager,
        "gateway": gateway,
        "binding_repo": binding_repo,
        "delivery_service": delivery_service,
        "fake_bot": fake_bot,
        "tg_sender": tg_sender,
        "ingress": ingress,
        "checkpointer": checkpointer,
        "tenant_id": tenant_id,
        "alice_id": alice_id,
        "bob_id": bob_id,
        "alice_tg": alice_tg,
        "bob_tg": bob_tg,
        "agent_id": agent_id,
        "instance_id": instance_id,
        "clock_res": clock_res,
        "notes_res": notes_res,
        "sensitive_tool_id": sensitive_tool_id,
    }


def _teardown_env(env: dict[str, Any]) -> None:
    try:
        with env["pools"].app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE tenant_id = %s AND status IN ('PENDING', 'PROCESSING')
                """,
                (env["tenant_id"],),
            )
    finally:
        env["fga_client"].close()
        env["pools"].close()


def _make_runtime(env: dict[str, Any], adapter: StubModelAdapter) -> AgentRuntime:
    return AgentRuntime(
        pools=env["pools"],
        settings=env["settings"],
        task_manager=env["task_manager"],
        task_state=env["task_store"],
        agent_registry=env["agent_registry"],
        tool_registry=env["tool_registry"],
        discovery_service=env["discovery"],
        gateway=env["gateway"],
        model_adapter=adapter,
        audit_service=env["audit"],
        instance_id=env["instance_id"],
        checkpointer=env["checkpointer"],
        allow_approval_interrupts=False,
    )


def test_mod04_choice_schema_validation_sanitization_and_provider_declarations() -> None:
    """Unit tests for `interaction.request_choice` schema, sanitization, and provider bindings."""
    # 1. Valid payload strips unauthorized/control keys and assigns safe runtime option IDs.
    normalized, err = validate_and_normalize_choice_request(
        {
            "title": "  Favourite Food  ",
            "prompt": "  Pick your favourite food below:  ",
            "options": [
                {"label": "Pizza", "value": "pizza", "option_id": "forged_bad id!"},
                {"label": "Burger"},
                {"label": "Fried Chicken", "value": "fried_chicken"},
            ],
            "standalone": True,
            "expires_at": "2099-01-01T00:00:00Z",
            "interaction_type": "APPROVAL",
            "presentation_kind": "APPROVAL",
            "approval_spec": {"tool_id": "evil.delete_all"},
            "tenant_id": "forged",
            "user_id": "forged",
        }
    )
    assert err is None and normalized is not None
    assert normalized == {
        "presentation_kind": PresentationKind.CHOICE.value,
        "title": "Favourite Food",
        "prompt": "Pick your favourite food below:",
        "options": [
            {"option_id": "o0", "label": "Pizza", "value": "pizza"},
            {"option_id": "o1", "label": "Burger", "value": "Burger"},
            {"option_id": "o2", "label": "Fried Chicken", "value": "fried_chicken"},
        ],
        "page_size": 5,
    }
    for forbidden in ("standalone", "expires_at", "interaction_type", "approval_spec", "tenant_id", "user_id"):
        assert forbidden not in normalized

    # 2. Invalid payloads rejected deterministically.
    invalid_cases: list[Any] = [
        "not-a-dict",
        {"prompt": "", "options": [{"label": "A"}, {"label": "B"}]},
        {"prompt": "x" * 1001, "options": [{"label": "A"}, {"label": "B"}]},
        {"prompt": "Pick", "title": "t" * 121, "options": [{"label": "A"}, {"label": "B"}]},
        {"prompt": "Pick", "options": [{"label": "Only One"}]},
        {"prompt": "Pick", "options": [{"label": f"Opt {i}"} for i in range(21)]},
        {"prompt": "Pick", "options": [{"label": "Same"}, {"label": "same"}]},
        {"prompt": "Pick", "options": [{"label": ""}, {"label": "Valid"}]},
        {"prompt": "Pick", "options": [{"label": "x" * 65}, {"label": "Valid"}]},
        {"prompt": "Pick", "options": [{"label": "Valid", "value": "v" * 257}, {"label": "B"}]},
    ]
    for bad in invalid_cases:
        parsed, bad_err = validate_and_normalize_choice_request(bad)
        assert parsed is None and bad_err is not None

    # 3. `include_target_resource=False` omits `target_resource` for standard & Cohere V2 schemas.
    choice_spec = build_interaction_request_choice_tool_spec()
    regular_spec = ToolSchemaSpec(
        tool_id=UTILITY_GET_CURRENT_TIME_ID,
        tool_version="1.0.0",
        display_name="Get Time",
        description="Read clock",
        sensitivity_tier="READ_ONLY",
        input_schema={"type": "object", "properties": {"timezone": {"type": "string"}}},
    )
    decls, _ = _build_provider_tool_definitions((regular_spec, choice_spec))
    by_name = {d["function"]["name"]: d["function"]["parameters"]["properties"] for d in decls}
    assert "target_resource" in by_name["utility__get_current_time"]
    assert "target_resource" not in by_name["interaction__request_choice"]

    cohere_tools = _build_cohere_v2_tools((regular_spec, choice_spec))
    cohere_by_name = {t.function.name: t.function.parameters["properties"] for t in cohere_tools}
    assert "target_resource" in cohere_by_name["utility__get_current_time"]
    assert "target_resource" not in cohere_by_name["interaction__request_choice"]

    # 4. Conditional prompt section preserves invariance when unsupported.
    assert build_interactive_choice_guidance_section(supports_interactive_choices=False) is None
    sec = build_interactive_choice_guidance_section(supports_interactive_choices=True)
    assert sec is not None
    assert "ordinary informational lists" in sec.content
    assert "interaction.request_choice" in sec.content


def test_mod04_channel_capability_gating_normal_list_and_interaction_cap() -> None:
    """Verify generic capability gating, normal text lists, invalid-arg recovery, and cap."""
    env = _setup_env(settings=_settings(max_user_interactions_per_task=1))
    try:
        # 1. Generic non-Telegram channel advertising `supports_interactive_choices=True` gets the action.
        stub_generic = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="Here are 3 classic Italian dishes:\n- Margherita Pizza\n- Pasta Carbonara\n- Risotto",
                    tool_calls=(),
                )
            ]
        )
        rt_generic = _make_runtime(env, stub_generic)
        t_list = env["task_manager"].create_task(
            tenant_id=env["tenant_id"],
            owner_user_id=env["alice_id"],
            agent_id=env["agent_id"],
            title="Normal informational list on dashboard",
            input_payload={
                "goal": "List 3 popular Italian dishes.",
                "reply_channel": "web_dashboard",
                "channel_capabilities": {"supports_interactive_choices": True},
                "target_resource": env["notes_res"],
            },
        )
        out_list = rt_generic.poll_and_run_once(worker_id="w-list")
        assert out_list is not None and out_list.status == TaskStatus.COMPLETED
        offered_ids = {t.tool_id for t in stub_generic.recorded_requests[0].authorized_tools}
        assert INTERACTION_REQUEST_CHOICE_ACTION in offered_ids
        assert "Interactive Choice Guidance" in stub_generic.recorded_requests[0].messages[0].content
        # Normal list creates ZERO interaction rows!
        with env["pools"].app_connection() as conn:
            cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_app.interaction_requests WHERE task_id = %s",
                (t_list.task_id,),
            ).fetchone()["c"]
        assert cnt == 0

        # 2. Channel without `supports_interactive_choices` does NOT receive action or guidance,
        #    and hallucinated choice call is rejected cleanly without touching MOD-03.
        stub_headless = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-hallucinated",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Pick one",
                                "options": [{"label": "A"}, {"label": "B"}],
                            },
                        ),
                    ),
                ),
                ModelGenerateResponse(content="Fallback plain text reply.", tool_calls=()),
            ]
        )
        rt_headless = _make_runtime(env, stub_headless)
        t_headless = env["task_manager"].create_task(
            tenant_id=env["tenant_id"],
            owner_user_id=env["alice_id"],
            agent_id=env["agent_id"],
            title="Headless background task",
            input_payload={"goal": "Run headless report"},
        )
        out_headless = rt_headless.poll_and_run_once(worker_id="w-headless")
        assert out_headless is not None and out_headless.status == TaskStatus.COMPLETED
        assert out_headless.final_answer == "Fallback plain text reply."
        assert INTERACTION_REQUEST_CHOICE_ACTION not in {
            t.tool_id for t in stub_headless.recorded_requests[0].authorized_tools
        }
        assert "Interactive Choice Guidance" not in stub_headless.recorded_requests[0].messages[0].content
        tool_err_msg = stub_headless.recorded_requests[1].messages[-1]
        assert tool_err_msg.role == ModelRole.TOOL and tool_err_msg.tool_call_id == "c-hallucinated"
        assert json.loads(tool_err_msg.content)["status"] == "INTERACTIVE_CHOICES_UNSUPPORTED"
        with env["pools"].app_connection() as conn:
            cnt = conn.execute(
                "SELECT count(*) AS c FROM orbi_app.interaction_requests WHERE task_id = %s",
                (t_headless.task_id,),
            ).fetchone()["c"]
        assert cnt == 0

        # 3. Invalid choice payload recovers cleanly, then hits `max_user_interactions_per_task=1`.
        stub_cap = StubModelAdapter(
            responses=[
                # Step 1: Invalid choice (<2 options) -> paired error, no suspension.
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-bad",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={"prompt": "Pick", "options": [{"label": "OnlyOne"}]},
                        ),
                    ),
                ),
                # Step 2: Valid choice -> suspends!
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-good-1",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Choose color:",
                                "options": [{"label": "Red"}, {"label": "Blue"}],
                            },
                        ),
                    ),
                ),
                # Step 3 (after resume): Cap=1 reached; action not offered; rogue 2nd call rejected.
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-over-cap",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Another?",
                                "options": [{"label": "X"}, {"label": "Y"}],
                            },
                        ),
                    ),
                ),
                ModelGenerateResponse(content="Done after picking Blue.", tool_calls=()),
            ]
        )
        rt_cap = _make_runtime(env, stub_cap)
        t_cap = env["task_manager"].create_task(
            tenant_id=env["tenant_id"],
            owner_user_id=env["alice_id"],
            agent_id=env["agent_id"],
            title="Cap & invalid arg test",
            input_payload={
                "goal": "Ask color",
                "channel_capabilities": {"supports_interactive_choices": True},
            },
        )
        out_c1 = rt_cap.poll_and_run_once(worker_id="w-cap-1")
        assert out_c1 is not None and out_c1.status == TaskStatus.WAITING_FOR_USER
        assert out_c1.interaction_id is not None
        # Step 2 saw INVALID_CHOICE_REQUEST from Step 1
        assert json.loads(stub_cap.recorded_requests[1].messages[-1].content)["status"] == "INVALID_CHOICE_REQUEST"

        env["task_manager"].submit_interaction_response(
            interaction_id=out_c1.interaction_id,
            responder_user_id=env["alice_id"],
            expected_tenant_id=env["tenant_id"],
            expected_interaction_version=1,
            selected_option_id="o1",
        )
        out_c2 = rt_cap.poll_and_run_once(worker_id="w-cap-2")
        assert out_c2 is not None and out_c2.status == TaskStatus.COMPLETED
        # Step 3 (first request after resume) did NOT offer interaction.request_choice because cap=1
        assert INTERACTION_REQUEST_CHOICE_ACTION not in {
            t.tool_id for t in stub_cap.recorded_requests[2].authorized_tools
        }
        assert json.loads(stub_cap.recorded_requests[3].messages[-1].content)["status"] == "MAX_INTERACTIONS_REACHED"
    finally:
        _teardown_env(env)


def test_mod04_mixed_tool_calls_fail_closed_safety() -> None:
    """Verify READ_ONLY mixed batch executes first; any write/sensitive/unknown rejects entire batch."""
    env = _setup_env(include_sensitive_tool=True)
    try:
        # Case A: READ_ONLY (`utility.get_current_time`) + `interaction.request_choice`
        stub_ro = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-time",
                            tool_id=UTILITY_GET_CURRENT_TIME_ID,
                            arguments={"timezone": "UTC"},
                            target_resource=env["clock_res"],
                        ),
                        ModelToolCall(
                            call_id="c-choice-defer",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Pick slot",
                                "options": [{"label": "Morning"}, {"label": "Evening"}],
                            },
                        ),
                    ),
                ),
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="c-choice-now",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Pick slot",
                                "options": [{"label": "Morning"}, {"label": "Evening"}],
                            },
                        ),
                    ),
                ),
            ]
        )
        rt_ro = _make_runtime(env, stub_ro)
        t_ro = env["task_manager"].create_task(
            tenant_id=env["tenant_id"],
            owner_user_id=env["alice_id"],
            agent_id=env["agent_id"],
            title="Mixed read-only + choice",
            input_payload={
                "goal": "Check time then ask slot",
                "channel_capabilities": {"supports_interactive_choices": True},
                "tool_target_resources": {UTILITY_GET_CURRENT_TIME_ID: env["clock_res"]},
            },
        )
        out_ro = rt_ro.poll_and_run_once(worker_id="w-mix-ro")
        assert out_ro is not None and out_ro.status == TaskStatus.WAITING_FOR_USER
        # Read-only tool executed via MOD-08 with CONFIRMED_SUCCESS receipt
        receipt_ro = env["gateway"].get_receipt_by_step(t_ro.task_id, t_ro.execution_id, "step-1")
        assert receipt_ro is not None and receipt_ro["status"] == "CONFIRMED_SUCCESS"
        # Step 2 received BOTH paired ToolMessages (DEFERRED for choice + time output)
        step2_msgs = stub_ro.recorded_requests[1].messages
        tool_msgs = [m for m in step2_msgs if m.role == ModelRole.TOOL]
        assert {m.tool_call_id for m in tool_msgs} == {"c-time", "c-choice-defer"}
        defer_msg = next(m for m in tool_msgs if m.tool_call_id == "c-choice-defer")
        assert json.loads(defer_msg.content)["status"] == "DEFERRED"

        # Cases B, C, D, E: LOW_RISK_WRITE, SENSITIVE_WRITE, unknown tool, and multiple choices
        # MUST all execute ZERO tools and create ZERO interactions!
        def _run_rejected_batch(tool_calls: tuple[ModelToolCall, ...], expected_status: str) -> None:
            stub = StubModelAdapter(
                responses=[
                    ModelGenerateResponse(content="", tool_calls=tool_calls),
                    ModelGenerateResponse(content="Sequenced safely as text.", tool_calls=()),
                ]
            )
            rt = _make_runtime(env, stub)
            task = env["task_manager"].create_task(
                tenant_id=env["tenant_id"],
                owner_user_id=env["alice_id"],
                agent_id=env["agent_id"],
                title=f"Rejected batch {expected_status}",
                input_payload={
                    "goal": "Test fail-closed batch rejection",
                    "channel_capabilities": {"supports_interactive_choices": True},
                    "target_resource": env["notes_res"],
                },
            )
            out = rt.poll_and_run_once(worker_id=f"w-rej-{uuid4().hex[:6]}")
            assert out is not None and out.status == TaskStatus.COMPLETED
            assert out.final_answer == "Sequenced safely as text."
            # Zero MOD-08 receipts created
            assert env["gateway"].get_receipt_by_step(task.task_id, task.execution_id, "step-1") is None
            # Zero interactions created
            with env["pools"].app_connection() as conn:
                cnt = conn.execute(
                    "SELECT count(*) AS c FROM orbi_app.interaction_requests WHERE task_id = %s",
                    (task.task_id,),
                ).fetchone()["c"]
            assert cnt == 0
            # All tool_call_ids paired before step 2
            second_msgs = stub.recorded_requests[1].messages
            tool_res = {m.tool_call_id: json.loads(m.content) for m in second_msgs if m.role == ModelRole.TOOL}
            assert set(tool_res.keys()) == {tc.call_id for tc in tool_calls}
            assert any(v.get("status") == expected_status for v in tool_res.values())
            for tc in tool_calls:
                if tc.tool_id != INTERACTION_REQUEST_CHOICE_ACTION:
                    assert tool_res[tc.call_id]["status"] == "NOT_EXECUTED"

        choice_tc = ModelToolCall(
            call_id="c-ch",
            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
            arguments={"prompt": "Confirm?", "options": [{"label": "Yes"}, {"label": "No"}]},
        )
        # B. LOW_RISK_WRITE (`notes.add_note`) + choice
        _run_rejected_batch(
            (
                ModelToolCall(
                    call_id="c-write",
                    tool_id=NOTES_ADD_NOTE_ID,
                    arguments={"title": "Should not write", "body": "Blocked"},
                    target_resource=env["notes_res"],
                ),
                choice_tc,
            ),
            "REJECTED_MIXED_BATCH",
        )
        # C. SENSITIVE_WRITE + choice
        _run_rejected_batch(
            (
                ModelToolCall(
                    call_id="c-sens",
                    tool_id=env["sensitive_tool_id"],
                    arguments={"to": "a@example.com"},
                    target_resource=env["notes_res"],
                ),
                choice_tc,
            ),
            "REJECTED_MIXED_BATCH",
        )
        # D. Unknown tool + choice (fail-closed)
        _run_rejected_batch(
            (
                ModelToolCall(
                    call_id="c-unk",
                    tool_id="unknown.dangerous_tool",
                    arguments={},
                ),
                choice_tc,
            ),
            "REJECTED_MIXED_BATCH",
        )
        # E. Multiple interaction.request_choice calls in one step
        _run_rejected_batch(
            (
                choice_tc,
                ModelToolCall(
                    call_id="c-ch-2",
                    tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                    arguments={"prompt": "Second?", "options": [{"label": "A"}, {"label": "B"}]},
                ),
            ),
            "REJECTED_MULTIPLE_CHOICES",
        )
    finally:
        _teardown_env(env)


def test_mod04_pizza_burger_fried_chicken_e2e_lifecycle_authz_replay_and_pagination() -> None:
    """Full E2E: Telegram ingress -> MOD-04 choice -> inline buttons -> authz/replay -> resume -> reply."""
    env = _setup_env()
    try:
        stub = StubModelAdapter(
            responses=[
                # Turn 1: User asks for 3 food options -> model calls interaction.request_choice.
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call_food_1",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "title": "Favourite Food",
                                "prompt": "Which of these is your favourite food?",
                                "options": [
                                    {"label": "Pizza", "value": "Pizza"},
                                    {"label": "Burger", "value": "Burger"},
                                    {"label": "Fried Chicken", "value": "Fried Chicken"},
                                ],
                            },
                        ),
                    ),
                ),
                # Turn 2 (resumed): Inspect paired ToolMessage and produce conversational follow-up.
                lambda req: ModelGenerateResponse(
                    content=(
                        f"Great choice! You selected **{json.loads(req.messages[-1].content)['selected_label']}** — "
                        "crispy and delicious."
                    ),
                    tool_calls=(),
                ),
            ]
        )
        runtime = _make_runtime(env, stub)
        upd_seq = 880000 + int(uuid4().int % 100000)

        # 1. Telegram ingress accepts owner's message and advertises `supports_interactive_choices=True`.
        ing = env["ingress"].handle_update(
            _text_update(
                update_id=upd_seq,
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=42,
                text=(
                    "Can you give me 3 options to choose? Ask my favourite food from "
                    "pizza, burger and fried chicken. I will choose one."
                ),
            )
        )
        assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
        created_task = env["task_manager"].require_task(ing.task_id)
        assert created_task.input_payload["channel_capabilities"] == {
            "supports_interactive_choices": True
        }

        # 2. Worker 1 runs MOD-04 -> suspends task-bound (NOT standalone) with verified checkpoint & TTL.
        out1 = runtime.poll_and_run_once(worker_id="w-food-1")
        assert out1 is not None and out1.status == TaskStatus.WAITING_FOR_USER
        assert out1.interaction_id is not None and out1.checkpoint_id is not None
        assert env["checkpointer"].verify_checkpoint(
            created_task.thread_id, out1.checkpoint_id, require_interrupt=True
        )
        inter = env["task_manager"].get_interaction(out1.interaction_id)
        assert inter is not None
        assert inter.status == InteractionStatus.PENDING
        assert inter.prompt_payload.get("standalone") is not True
        assert inter.prompt_payload["presentation_kind"] == PresentationKind.CHOICE.value
        assert inter.expires_at is not None and inter.expires_at > datetime.now(timezone.utc)

        # 3. MOD-18 + MOD-01 delivers inline keyboard with Pizza / Burger / Fried Chicken.
        deliv1 = env["delivery_service"].deliver_next_pending(worker_id="d-food-1")
        assert deliv1 is not None and deliv1.status == DeliveryStatus.SENT
        assert len(env["fake_bot"].sent) == 1
        sent_prompt = env["fake_bot"].sent[0]
        assert sent_prompt["parse_mode"] == "HTML"
        assert "<b>Favourite Food</b>" in sent_prompt["text"]
        assert "Which of these is your favourite food?" in sent_prompt["text"]
        kb: InlineKeyboardMarkup = sent_prompt["reply_markup"]
        assert isinstance(kb, InlineKeyboardMarkup)
        labels = [row[0].text for row in kb.inline_keyboard]
        assert labels == ["Pizza", "Burger", "Fried Chicken"]
        fried_chicken_cb = kb.inline_keyboard[2][0].callback_data
        assert fried_chicken_cb is not None
        prompt_msg_id = int(sent_prompt["message_id"])

        # 4. Unauthorized user Bob taps Fried Chicken -> denied fail-closed, zero state/UI mutation.
        upd_seq += 1
        bob_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-bob-food",
                user_id=env["bob_tg"],
                chat_id=env["bob_tg"],
                message_id=prompt_msg_id,
                data=fried_chicken_cb,
            )
        )
        assert bob_res.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
        assert env["task_manager"].get_interaction(out1.interaction_id).status == InteractionStatus.PENDING  # type: ignore[union-attr]
        assert env["task_manager"].require_task(ing.task_id).status == TaskStatus.WAITING_FOR_USER
        assert len(env["fake_bot"].edited) == 0

        # 5. Owner Alice taps Fried Chicken -> MOD-03 persists RESPONDED + selected_label + RESUME_TASK.
        upd_seq += 1
        alice_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-alice-food",
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=prompt_msg_id,
                data=fried_chicken_cb,
            )
        )
        assert alice_res.outcome == IngressOutcome.ACCEPTED
        assert env["fake_bot"].callback_acks[-1]["text"] == "Recorded."
        assert len(env["fake_bot"].edited) == 1
        assert env["fake_bot"].edited[0]["reply_markup"] is None
        assert "<b>Recorded: Fried Chicken</b>" in env["fake_bot"].edited[0]["text"]

        responded_inter = env["task_manager"].get_interaction(out1.interaction_id)
        assert responded_inter is not None and responded_inter.status == InteractionStatus.RESPONDED
        assert responded_inter.response_payload == {
            "option_id": "o2",
            "selected_option_id": "o2",
            "selected_label": "Fried Chicken",
            "value": "Fried Chicken",
        }

        # 6. Double-tap replay (new update_id, same button) -> idempotent, zero duplicate RESUME_TASK.
        upd_seq += 1
        replay_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-alice-replay",
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=prompt_msg_id,
                data=fried_chicken_cb,
            )
        )
        assert replay_res.outcome == IngressOutcome.ACCEPTED
        assert env["fake_bot"].callback_acks[-1]["text"] == "Already recorded."
        resume_events = [
            e
            for e in env["task_manager"].list_outbox_events(ing.task_id)
            if e.event_type == OutboxEventType.RESUME_TASK
        ]
        assert len(resume_events) == 1

        # 7. Worker 2 claims RESUME_TASK -> resumes LangGraph with properly paired ToolMessage -> completes!
        out2 = runtime.poll_and_run_once(worker_id="w-food-2")
        assert out2 is not None
        assert out2.status == TaskStatus.COMPLETED
        assert out2.resumed_from_checkpoint is True
        assert out2.claim_epoch == 2
        assert "Fried Chicken" in (out2.final_answer or "")

        # Verify message history passed to model on resume has valid AIMessage(tool_calls) -> ToolMessage pairing
        resumed_req = stub.recorded_requests[1]
        assert resumed_req.messages[-2].role == ModelRole.ASSISTANT
        assert resumed_req.messages[-2].tool_calls[0].call_id == "call_food_1"
        assert resumed_req.messages[-1].role == ModelRole.TOOL
        assert resumed_req.messages[-1].tool_call_id == "call_food_1"
        assert resumed_req.messages[-1].tool_name == INTERACTION_REQUEST_CHOICE_ACTION
        assert json.loads(resumed_req.messages[-1].content) == {
            "status": "SELECTED",
            "selected_option_id": "o2",
            "selected_label": "Fried Chicken",
            "value": "Fried Chicken",
        }
        # Also confirm LangChain message conversion produces valid AIMessage -> ToolMessage sequence
        lc_msgs = _to_langchain_messages(resumed_req.messages)
        assert lc_msgs[-2].tool_calls[0]["id"] == "call_food_1"  # type: ignore[attr-defined]
        assert lc_msgs[-1].tool_call_id == "call_food_1"  # type: ignore[attr-defined]

        # 8. MOD-18 + MOD-01 delivers the agent's follow-up reply to Telegram.
        deliv2 = env["delivery_service"].deliver_next_pending(worker_id="d-food-2")
        assert deliv2 is not None and deliv2.status == DeliveryStatus.SENT
        assert len(env["fake_bot"].sent) == 2
        assert "<b>Fried Chicken</b>" in env["fake_bot"].sent[1]["text"]

        # 9. Pagination variant (>5 options): navigate to page 2, tap option 7, resume cleanly!
        stub_pag = StubModelAdapter(
            responses=[
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id="call_pag_1",
                            tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                            arguments={
                                "prompt": "Pick a cuisine:",
                                "options": [{"label": f"Cuisine {i}"} for i in range(1, 8)],
                            },
                        ),
                    ),
                ),
                lambda req: ModelGenerateResponse(
                    content=f"Selected: {json.loads(req.messages[-1].content)['selected_label']}",
                    tool_calls=(),
                ),
            ]
        )
        rt_pag = _make_runtime(env, stub_pag)
        upd_seq += 1
        ing_pag = env["ingress"].handle_update(
            _text_update(
                update_id=upd_seq,
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=43,
                text="Give me 7 cuisine options to pick from.",
            )
        )
        assert ing_pag.outcome == IngressOutcome.ACCEPTED and ing_pag.task_id is not None
        out_p1 = rt_pag.poll_and_run_once(worker_id="w-pag-1")
        assert out_p1 is not None and out_p1.status == TaskStatus.WAITING_FOR_USER
        env["delivery_service"].deliver_next_pending(worker_id="d-pag-1")
        p1_msg = env["fake_bot"].sent[-1]
        p1_kb: InlineKeyboardMarkup = p1_msg["reply_markup"]
        # 5 options + [Next ▶]
        assert len(p1_kb.inline_keyboard) == 6
        next_cb = p1_kb.inline_keyboard[5][0].callback_data
        assert next_cb is not None

        upd_seq += 1
        page2_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-pag-next",
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=int(p1_msg["message_id"]),
                data=next_cb,
            )
        )
        assert page2_res.outcome == IngressOutcome.ACCEPTED
        p2_kb: InlineKeyboardMarkup = env["fake_bot"].edited[-1]["reply_markup"]
        assert [row[0].text for row in p2_kb.inline_keyboard[:2]] == ["Cuisine 6", "Cuisine 7"]
        cuisine7_cb = p2_kb.inline_keyboard[1][0].callback_data
        assert cuisine7_cb is not None

        upd_seq += 1
        sel_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-pag-sel7",
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=int(p1_msg["message_id"]),
                data=cuisine7_cb,
            )
        )
        assert sel_res.outcome == IngressOutcome.ACCEPTED
        out_p2 = rt_pag.poll_and_run_once(worker_id="w-pag-2")
        assert out_p2 is not None and out_p2.status == TaskStatus.COMPLETED
        assert out_p2.final_answer == "Selected: Cuisine 7"
    finally:
        _teardown_env(env)


def test_mod04_choice_expiry_reconciliation_ui_cleanup_idempotency_and_concurrency() -> None:
    """Verify atomic expiry cascade, proactive UI cleanup, zero resume, concurrency & standalone isolation."""
    env = _setup_env()
    try:
        upd_seq = 910000 + int(uuid4().int % 80000)

        def _create_suspended_choice(*, deliver: bool = True) -> tuple[UUID, UUID, int | None, str | None]:
            nonlocal upd_seq
            stub = StubModelAdapter(
                responses=[
                    ModelGenerateResponse(
                        content="",
                        tool_calls=(
                            ModelToolCall(
                                call_id=f"c-exp-{uuid4().hex[:6]}",
                                tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                                arguments={
                                    "title": "Food Choice",
                                    "prompt": "Pick one:",
                                    "options": [{"label": "Pizza"}, {"label": "Burger"}],
                                },
                            ),
                        ),
                    )
                ]
            )
            rt = _make_runtime(env, stub)
            upd_seq += 1
            ing = env["ingress"].handle_update(
                _text_update(
                    update_id=upd_seq,
                    user_id=env["alice_tg"],
                    chat_id=env["alice_tg"],
                    message_id=upd_seq % 10000,
                    text="Ask me pizza or burger",
                )
            )
            assert ing.outcome == IngressOutcome.ACCEPTED and ing.task_id is not None
            out = rt.poll_and_run_once(worker_id=f"w-exp-{uuid4().hex[:6]}")
            assert out is not None and out.status == TaskStatus.WAITING_FOR_USER
            assert out.interaction_id is not None
            if not deliver:
                return ing.task_id, out.interaction_id, None, None
            deliv = env["delivery_service"].deliver_next_pending(worker_id=f"d-exp-{uuid4().hex[:6]}")
            assert deliv is not None and deliv.status == DeliveryStatus.SENT
            sent = env["fake_bot"].sent[-1]
            kb: InlineKeyboardMarkup = sent["reply_markup"]
            return ing.task_id, out.interaction_id, int(sent["message_id"]), kb.inline_keyboard[0][0].callback_data

        def _backdate_expiry(interaction_id: UUID) -> None:
            with env["pools"].app_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_app.interaction_requests
                    SET expires_at = now() - interval '5 seconds'
                    WHERE interaction_id = %s
                    """,
                    (interaction_id,),
                )

        # --- Path A: Background reconciler expires delivered prompt -> TASK_EXPIRED + UI cleanup + zero resume ---
        tid_a, iid_a, msg_id_a, _ = _create_suspended_choice(deliver=True)
        _backdate_expiry(iid_a)

        rec1 = env["task_manager"].reconcile_stale_state()
        assert rec1.expired_tasks >= 1 and rec1.expired_interactions >= 1
        assert env["task_manager"].get_interaction(iid_a).status == InteractionStatus.EXPIRED  # type: ignore[union-attr]
        task_a = env["task_manager"].require_task(tid_a)
        assert task_a.status == TaskStatus.EXPIRED
        assert task_a.active_interaction_id is None
        outbox_a = env["task_manager"].list_outbox_events(tid_a)
        expired_events_a = [e for e in outbox_a if e.event_type == OutboxEventType.TASK_EXPIRED]
        assert len(expired_events_a) == 1
        assert expired_events_a[0].payload.get("reason") == "INTERACTION_EXPIRED"
        assert expired_events_a[0].payload.get("expired_interaction_id") == str(iid_a)
        assert not any(e.event_type == OutboxEventType.RESUME_TASK for e in outbox_a)
        # No automatic agent resume possible
        assert env["task_manager"].claim_next_task(worker_id="w-should-not-resume") is None

        # Re-running reconciler is strictly idempotent (zero duplicate TASK_EXPIRED)
        rec2 = env["task_manager"].reconcile_stale_state()
        assert rec2.expired_tasks == 0
        assert len([e for e in env["task_manager"].list_outbox_events(tid_a) if e.event_type == OutboxEventType.TASK_EXPIRED]) == 1

        # MOD-18 processes TASK_EXPIRED: clears prior inline keyboard to "Expired." + delivers expiry notice
        edits_before = len(env["fake_bot"].edited)
        deliv_exp = env["delivery_service"].deliver_next_pending(worker_id="d-exp-cleanup")
        assert deliv_exp is not None and deliv_exp.status == DeliveryStatus.SENT
        assert len(env["fake_bot"].edited) == edits_before + 1
        assert env["fake_bot"].edited[-1]["message_id"] == msg_id_a
        assert env["fake_bot"].edited[-1]["reply_markup"] is None
        assert "<b>Expired.</b>" in env["fake_bot"].edited[-1]["text"]
        assert "expired before a selection was made" in env["fake_bot"].sent[-1]["text"]

        # --- Path B: Late button tap before reconciler -> atomic cascade once, reconciler is no-op ---
        tid_b, iid_b, msg_id_b, cb_b = _create_suspended_choice(deliver=True)
        assert msg_id_b is not None and cb_b is not None
        _backdate_expiry(iid_b)

        upd_seq += 1
        late_res = env["ingress"].handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-late-tap",
                user_id=env["alice_tg"],
                chat_id=env["alice_tg"],
                message_id=msg_id_b,
                data=cb_b,
            )
        )
        assert late_res.outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD
        assert env["task_manager"].get_interaction(iid_b).status == InteractionStatus.EXPIRED  # type: ignore[union-attr]
        assert env["task_manager"].require_task(tid_b).status == TaskStatus.EXPIRED
        assert env["fake_bot"].edited[-1]["message_id"] == msg_id_b
        assert env["fake_bot"].edited[-1]["reply_markup"] is None
        assert len([e for e in env["task_manager"].list_outbox_events(tid_b) if e.event_type == OutboxEventType.TASK_EXPIRED]) == 1
        # Subsequent reconciler run is idempotent (still exactly 1 TASK_EXPIRED)
        env["task_manager"].reconcile_stale_state()
        assert len([e for e in env["task_manager"].list_outbox_events(tid_b) if e.event_type == OutboxEventType.TASK_EXPIRED]) == 1
        # Drain TASK_EXPIRED event cleanly
        env["delivery_service"].deliver_next_pending(worker_id="d-exp-b")

        # --- Path C: Undelivered prompt expires before MOD-18 runs -> stale buttons never sent ---
        tid_c, iid_c, _, _ = _create_suspended_choice(deliver=False)
        _backdate_expiry(iid_c)
        env["task_manager"].reconcile_stale_state()
        outbox_c = env["task_manager"].list_outbox_events(tid_c)
        susp_c = [e for e in outbox_c if e.event_type == OutboxEventType.SUSPENDED_WAITING_FOR_USER]
        assert susp_c and susp_c[0].status == OutboxStatus.SUPERSEDED
        sent_before_c = len(env["fake_bot"].sent)
        env["delivery_service"].deliver_next_pending(worker_id="d-exp-c")
        assert len(env["fake_bot"].sent) == sent_before_c + 1
        assert env["fake_bot"].sent[-1].get("reply_markup") is None

        # --- Path D: Concurrent callback + reconciler race on real PostgreSQL (deadlock-free, 1 TASK_EXPIRED) ---
        tid_d, iid_d, _, _ = _create_suspended_choice(deliver=True)
        _backdate_expiry(iid_d)

        barrier = threading.Barrier(2)
        errors: list[Exception] = []
        cb_rejected = False

        def _t_callback() -> None:
            nonlocal cb_rejected
            try:
                barrier.wait(timeout=5.0)
                try:
                    env["task_manager"].submit_interaction_response(
                        interaction_id=iid_d,
                        responder_user_id=env["alice_id"],
                        expected_tenant_id=env["tenant_id"],
                        expected_interaction_version=1,
                        selected_option_id="o0",
                    )
                except InvalidTaskStateTransitionError:
                    cb_rejected = True
            except Exception as exc:
                errors.append(exc)

        def _t_reconcile() -> None:
            try:
                barrier.wait(timeout=5.0)
                env["task_manager"].reconcile_stale_state()
            except Exception as exc:
                errors.append(exc)

        t1 = threading.Thread(target=_t_callback)
        t2 = threading.Thread(target=_t_reconcile)
        t1.start()
        t2.start()
        t1.join(timeout=15.0)
        t2.join(timeout=15.0)
        assert not errors, f"Concurrent expiry race raised unexpected error(s): {errors}"
        assert cb_rejected is True
        assert env["task_manager"].get_interaction(iid_d).status == InteractionStatus.EXPIRED  # type: ignore[union-attr]
        assert env["task_manager"].require_task(tid_d).status == TaskStatus.EXPIRED
        assert len([e for e in env["task_manager"].list_outbox_events(tid_d) if e.event_type == OutboxEventType.TASK_EXPIRED]) == 1
        assert env["task_manager"].claim_next_task(worker_id="w-race-no-resume") is None

        # --- Path E: Standalone interaction expiry remains isolated (anchor task stays COMPLETED, 0 TASK_EXPIRED) ---
        anchor = env["task_manager"].create_task(
            tenant_id=env["tenant_id"],
            owner_user_id=env["alice_id"],
            agent_id=env["agent_id"],
            title="Completed anchor for standalone expiry",
            input_payload={"goal": "Anchor"},
        )
        cl = env["task_manager"].claim_next_task(worker_id="w-anchor")
        assert cl is not None and cl.task.task_id == anchor.task_id
        env["task_manager"].complete_task_turn(
            task_id=anchor.task_id,
            worker_id="w-anchor",
            claim_epoch=cl.claim_epoch,
            result_payload={"final_answer": "Done"},
        )
        standalone = env["task_manager"].create_standalone_interaction(
            task_id=anchor.task_id,
            logical_interaction_key="standalone-exp-isolation",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "presentation_kind": PresentationKind.CHOICE.value,
                "prompt": "Standalone prompt",
                "options": [{"option_id": "a", "label": "A"}, {"option_id": "b", "label": "B"}],
            },
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        env["task_manager"].reconcile_stale_state()
        assert env["task_manager"].get_interaction(standalone.interaction.interaction_id).status == InteractionStatus.EXPIRED  # type: ignore[union-attr]
        assert env["task_manager"].require_task(anchor.task_id).status == TaskStatus.COMPLETED
        assert not any(
            e.event_type == OutboxEventType.TASK_EXPIRED
            for e in env["task_manager"].list_outbox_events(anchor.task_id)
        )
    finally:
        _teardown_env(env)
