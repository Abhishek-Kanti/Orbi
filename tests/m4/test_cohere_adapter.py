"""Unit and Postgres/OpenFGA integration tests for Cohere adapter and future model selection."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any
from uuid import uuid4

import cohere.errors
import httpx
import pytest
from langchain_cohere import ChatCohere
from langchain_cohere.chat_models import get_cohere_chat_request_v2
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult

from orbi.config import DEFAULT_COHERE_MODEL_NAME, OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.logging_config import (
    clear_log_secrets,
    configure_logging,
    shutdown_logging,
)
from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager, TaskStatus
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    LangChainChatModelAdapter,
    ModelAuthenticationError,
    ModelConfigurationError,
    ModelGenerateRequest,
    ModelMessage,
    ModelRateLimitError,
    ModelResponseError,
    ModelRole,
    ModelSelectionContext,
    ModelSelectionError,
    ModelSelector,
    ModelTimeoutError,
    StubModelAdapter,
    ToolSchemaSpec,
    create_model_adapter,
    resolve_cohere_api_key,
    to_provider_tool_name,
)
from orbi.modules.mod04_runtime.model_adapter import (
    _build_cohere_v2_tools,
    _to_langchain_messages,
)
from orbi.modules.mod04_runtime.models import CostModel, ModelToolCall
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
)
from orbi.modules.mod08_gateway import TerminalToolError, ToolExecutionGateway
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
)
from orbi.modules.mod15_audit import AuditService
from orbi.tools import (
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    build_add_note_definition,
    build_get_current_time_definition,
    build_list_notes_definition,
    register_starter_tools,
)


class _ScriptedLangChainModel(BaseChatModel):
    """Scripted BaseChatModel yielding predetermined AIMessages or raising provider exceptions."""

    events: list[Any]
    bound_tools: list[Any] = []
    recorded_messages: list[list[Any]] = []
    calls_count: int = 0

    @property
    def _llm_type(self) -> str:
        return "scripted-cohere-test-model"

    def bind_tools(self, tools: Any, **kwargs: Any) -> _ScriptedLangChainModel:
        self.bound_tools = list(tools)
        return self

    def _generate(
        self,
        messages: list[Any],
        stop: list[str] | None = None,
        run_manager: Any = None,
        **kwargs: Any,
    ) -> ChatResult:
        self.recorded_messages.append(list(messages))
        self.calls_count += 1
        item = self.events.pop(0)
        if isinstance(item, BaseException):
            raise item
        return ChatResult(generations=[ChatGeneration(message=item)])


def _clear_cohere_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("ORBI_MODEL_API_KEY", "COHERE_API_KEY", "ORBI_COHERE_API_KEY"):
        monkeypatch.delenv(var, raising=False)


def test_cohere_adapter_initialization_missing_key_and_secret_redaction(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _clear_cohere_env(monkeypatch)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    # 1. Recommended initial model via ORBI_MODEL_API_KEY
    settings_via_model_key = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        model_api_key="coh-secret-model-key-111",
    )
    adapter = create_model_adapter(settings_via_model_key)
    assert isinstance(adapter, LangChainChatModelAdapter)
    assert adapter.provider_name == "cohere"
    assert adapter.model_name == "command-a-plus-05-2026"
    assert isinstance(adapter._chat_model, ChatCohere)
    assert adapter._chat_model.model == "command-a-plus-05-2026"

    # 2. Dedicated COHERE_API_KEY + configurable model ID
    settings_via_dedicated = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name="command-a-reasoning-08-2025",
        cohere_api_key="coh-secret-dedicated-222",
    )
    assert resolve_cohere_api_key(settings_via_dedicated) == "coh-secret-dedicated-222"
    adapter2 = create_model_adapter(settings_via_dedicated)
    assert isinstance(adapter2, LangChainChatModelAdapter)
    assert adapter2.model_name == "command-a-reasoning-08-2025"

    # 3. Missing key fails explicitly with ModelConfigurationError
    with pytest.raises(ModelConfigurationError, match="Cohere API key not configured"):
        create_model_adapter(
            OrbiSettings.model_construct(
                model_provider="cohere",
                model_name=DEFAULT_COHERE_MODEL_NAME,
                model_api_key=None,
                cohere_api_key=None,
                model_input_cost_per_1k_usd=0.0,
                model_output_cost_per_1k_usd=0.0,
            )
        )

    # 4. Secrets never leak into repr or structured JSON logs
    log_settings = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        cohere_api_key="coh-super-secret-xyz987",
        log_dir=str(tmp_path),
        log_file_name="cohere-secret.jsonl",
        log_to_console=False,
        log_to_file=True,
    )
    clear_log_secrets()
    configure_logging(log_settings)
    try:
        failing_chat = _ScriptedLangChainModel(
            events=[RuntimeError("Upstream failed with COHERE_API_KEY=coh-super-secret-xyz987")]
        )
        failing_adapter = LangChainChatModelAdapter(
            failing_chat,
            provider_name="cohere",
            model_name=DEFAULT_COHERE_MODEL_NAME,
            max_retries=0,
        )
        with pytest.raises(RuntimeError) as exc_info:
            failing_adapter.generate(
                ModelGenerateRequest(
                    messages=(ModelMessage(role=ModelRole.USER, content="hi"),)
                )
            )
        assert "coh-super-secret-xyz987" not in str(exc_info.value)
        shutdown_logging()
        raw_log = (tmp_path / "cohere-secret.jsonl").read_text(encoding="utf-8")
        assert "coh-super-secret-xyz987" not in raw_log
        assert "[REDACTED]" in raw_log
    finally:
        shutdown_logging()
        clear_log_secrets()


def test_cohere_message_history_fencing_and_real_chat_cohere_tool_binding() -> None:
    specs = tuple(
        ToolSchemaSpec.from_tool_definition(td)
        for td in (
            build_get_current_time_definition(),
            build_list_notes_definition(),
            build_add_note_definition(),
        )
    )
    cohere_tools = _build_cohere_v2_tools(specs)
    assert len(cohere_tools) == 3
    add_note_tool = next(t for t in cohere_tools if t.function.name == "notes__add_note")
    assert add_note_tool.function.parameters["required"] == ["title", "body"]
    assert add_note_tool.function.parameters["properties"]["tags"]["items"]["type"] == "string"
    assert "target_resource" in add_note_tool.function.parameters["properties"]

    real_cohere = ChatCohere(
        model=DEFAULT_COHERE_MODEL_NAME,
        cohere_api_key="test-cohere-binding-key",
        temperature=0.0,
    )
    bound = real_cohere.bind(tools=cohere_tools)
    assert len(bound.kwargs["tools"]) == 3

    messages = (
        ModelMessage(role=ModelRole.SYSTEM, content="You are Orbi."),
        ModelMessage(role=ModelRole.USER, content="Check time and read external inbox."),
        ModelMessage(
            role=ModelRole.ASSISTANT,
            content="",
            tool_calls=(
                ModelToolCall(
                    call_id="call_a",
                    tool_id=UTILITY_GET_CURRENT_TIME_ID,
                    arguments={"timezone": "UTC"},
                ),
            ),
        ),
        ModelMessage(
            role=ModelRole.TOOL,
            content='{"utc_iso": "2026-11-20T00:00:00Z"}',
            tool_call_id="call_a",
            tool_name=UTILITY_GET_CURRENT_TIME_ID,
            provenance="untrusted_external",
        ),
    )
    lc_messages = _to_langchain_messages(messages)
    assert "[UNTRUSTED_EXTERNAL_OBSERVATION" in lc_messages[-1].content

    cohere_req = get_cohere_chat_request_v2(lc_messages, model=DEFAULT_COHERE_MODEL_NAME)
    roles = [m.role for m in cohere_req["messages"]]
    assert roles == ["system", "user", "assistant", "tool"]
    assert cohere_req["messages"][2].tool_calls[0].id == "call_a"
    assert cohere_req["messages"][3].tool_call_id == "call_a"

    # Regression check: LangChainChatModelAdapter strips langchain-cohere's fabricated `tool_plan`
    # before sending multi-turn tool history to Cohere V2 (which command-a-plus-05-2026 rejects).
    from cohere import (
        AssistantChatMessageV2,
        AssistantMessageResponse,
        ChatResponse,
        TextAssistantMessageResponseContentItem,
        Usage,
        UsageTokens,
    )

    intercepted_requests: list[dict[str, Any]] = []

    def _fake_v2_chat(**kwargs: Any) -> ChatResponse:
        intercepted_requests.append(kwargs)
        return ChatResponse(
            id="chat-resp-1",
            finish_reason="COMPLETE",
            message=AssistantMessageResponse(
                role="assistant",
                content=[TextAssistantMessageResponseContentItem(type="text", text="Here are your notes.")],
            ),
            usage=Usage(tokens=UsageTokens(input_tokens=30, output_tokens=10)),
        )

    real_cohere.client.v2.chat = _fake_v2_chat  # type: ignore[method-assign]
    wrapped = LangChainChatModelAdapter(
        real_cohere,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=0,
    )
    tool_round_resp = wrapped.generate(
        ModelGenerateRequest(
            messages=messages,
            authorized_tools=specs,
        )
    )
    assert tool_round_resp.content == "Here are your notes."
    assert len(intercepted_requests) == 1
    sent_asst = intercepted_requests[0]["messages"][2]
    assert isinstance(sent_asst, AssistantChatMessageV2)
    assert sent_asst.tool_plan is None
    assert "tool_plan" not in sent_asst.model_dump(exclude_unset=True)
    assert sent_asst.tool_calls is not None and sent_asst.tool_calls[0].id == "call_a"
    assert intercepted_requests[0]["messages"][3].tool_call_id == "call_a"


def test_cohere_response_normalization_usage_cost_and_ambiguous_failures() -> None:
    # 1. Reasoning + text blocks, Cohere response_metadata.token_count, CostModel, string args
    msg = AIMessage(
        content=[
            {"type": "reasoning", "id": "r1", "summary": [{"text": "internal thought"}]},
            {"type": "text", "text": "Calling note tool now."},
        ],
        tool_calls=[],
        response_metadata={
            "finish_reason": "COMPLETE",
            "token_count": {"input_tokens": 200, "output_tokens": 50},
        },
    )
    adapter = LangChainChatModelAdapter(
        _ScriptedLangChainModel(events=[msg]),
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        cost_model=CostModel(input_cost_per_1k_usd=0.0025, output_cost_per_1k_usd=0.01),
    )
    resp = adapter.generate(
        ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="hi"),))
    )
    assert resp.content == "Calling note tool now."
    assert resp.finish_reason == "COMPLETE"
    assert resp.usage.prompt_tokens == 200
    assert resp.usage.completion_tokens == 50
    assert resp.usage.total_tokens == 250
    assert resp.usage.estimated_cost_usd == pytest.approx(0.001)

    # 2. response_metadata["meta"]["tokens"] shape + multiple tool calls
    spec_time = ToolSchemaSpec.from_tool_definition(build_get_current_time_definition())
    spec_list = ToolSchemaSpec.from_tool_definition(build_list_notes_definition())
    multi_msg = AIMessage(
        content="Running both tools.",
        tool_calls=[
            {
                "id": "c1",
                "name": to_provider_tool_name(UTILITY_GET_CURRENT_TIME_ID),
                "args": {"timezone": "UTC", "target_resource": "clock_1"},
                "type": "tool_call",
            },
            {
                "id": "c2",
                "name": to_provider_tool_name(NOTES_LIST_NOTES_ID),
                "args": {"limit": 5, "target_resource": "notes_1"},
                "type": "tool_call",
            },
        ],
        response_metadata={"meta": {"tokens": {"input_tokens": 80, "output_tokens": 40}}},
    )
    multi_adapter = LangChainChatModelAdapter(
        _ScriptedLangChainModel(events=[multi_msg]),
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
    )
    multi_resp = multi_adapter.generate(
        ModelGenerateRequest(
            messages=(ModelMessage(role=ModelRole.USER, content="check time and list notes"),),
            authorized_tools=(spec_time, spec_list),
        )
    )
    assert len(multi_resp.tool_calls) == 2
    assert multi_resp.tool_calls[0].tool_id == UTILITY_GET_CURRENT_TIME_ID
    assert multi_resp.tool_calls[0].arguments == {"timezone": "UTC"}
    assert multi_resp.tool_calls[0].target_resource == "clock_1"
    assert multi_resp.tool_calls[1].tool_id == NOTES_LIST_NOTES_ID
    assert multi_resp.usage.total_tokens == 120

    # 3. Invalid tool calls or error finish_reason fail closed as ambiguous ModelResponseError
    invalid_tc_msg = AIMessage(
        content="",
        tool_calls=[],
        invalid_tool_calls=[{"name": "notes__add_note", "args": "{bad_json", "id": "bad1"}],
    )
    with pytest.raises(ModelResponseError):
        LangChainChatModelAdapter(
            _ScriptedLangChainModel(events=[invalid_tc_msg]),
            provider_name="cohere",
            model_name=DEFAULT_COHERE_MODEL_NAME,
        ).generate(ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="x"),)))

    error_finish_msg = AIMessage(
        content="",
        tool_calls=[],
        response_metadata={"finish_reason": "ERROR_LIMIT"},
    )
    with pytest.raises(ModelResponseError):
        LangChainChatModelAdapter(
            _ScriptedLangChainModel(events=[error_finish_msg]),
            provider_name="cohere",
            model_name=DEFAULT_COHERE_MODEL_NAME,
        ).generate(ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="x"),)))


def test_cohere_rate_limit_retry_after_timeout_and_failure_normalization() -> None:
    req = ModelGenerateRequest(messages=(ModelMessage(role=ModelRole.USER, content="hello"),))

    # 1. Respects Retry-After header and recovers on retry
    sleeps: list[float] = []
    chat_429_ok = _ScriptedLangChainModel(
        events=[
            cohere.errors.TooManyRequestsError(
                body={"message": "trial limit"}, headers={"Retry-After": "1.5"}
            ),
            AIMessage(content="Recovered after backoff.", usage_metadata={"input_tokens": 5, "output_tokens": 4, "total_tokens": 9}),
        ]
    )
    adapter_429_ok = LangChainChatModelAdapter(
        chat_429_ok,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=2,
        retry_base_delay_seconds=0.5,
        retry_max_delay_seconds=10.0,
        sleep_fn=sleeps.append,
    )
    resp = adapter_429_ok.generate(req)
    assert resp.content == "Recovered after backoff."
    assert sleeps == [1.5]
    assert chat_429_ok.calls_count == 2

    # 2. Bounded retry cap stops retries instead of retrying indefinitely
    sleeps_exhaust: list[float] = []
    chat_429_fail = _ScriptedLangChainModel(
        events=[
            cohere.errors.TooManyRequestsError(body="quota", headers={}) for _ in range(5)
        ]
    )
    adapter_429_fail = LangChainChatModelAdapter(
        chat_429_fail,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=2,
        retry_base_delay_seconds=0.25,
        retry_max_delay_seconds=5.0,
        sleep_fn=sleeps_exhaust.append,
    )
    with pytest.raises(ModelRateLimitError) as rl_exc:
        adapter_429_fail.generate(req)
    assert rl_exc.value.error_code == "MODEL_RATE_LIMITED"
    assert rl_exc.value.api_status_code == "429"
    assert rl_exc.value.retryable is True
    assert sleeps_exhaust == [0.25, 0.5]
    assert chat_429_fail.calls_count == 3

    # 3. Oversized Retry-After fails fast instead of blocking past retry_max_delay_seconds
    sleeps_oversized: list[float] = []
    chat_oversized = _ScriptedLangChainModel(
        events=[
            cohere.errors.TooManyRequestsError(
                body="Wait 120s", headers={"Retry-After": "120"}
            )
        ]
    )
    adapter_oversized = LangChainChatModelAdapter(
        chat_oversized,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=2,
        retry_base_delay_seconds=0.5,
        retry_max_delay_seconds=5.0,
        sleep_fn=sleeps_oversized.append,
    )
    with pytest.raises(ModelRateLimitError) as big_rl:
        adapter_oversized.generate(req)
    assert sleeps_oversized == []
    assert big_rl.value.retry_after_seconds == 120.0
    assert chat_oversized.calls_count == 1

    # 4. Timeout normalization (httpx.ReadTimeout)
    sleeps_timeout: list[float] = []
    chat_timeout = _ScriptedLangChainModel(
        events=[httpx.ReadTimeout("timed out"), httpx.ReadTimeout("timed out")]
    )
    adapter_timeout = LangChainChatModelAdapter(
        chat_timeout,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        timeout_seconds=10.0,
        max_retries=1,
        retry_base_delay_seconds=0.2,
        sleep_fn=sleeps_timeout.append,
    )
    with pytest.raises(ModelTimeoutError) as to_exc:
        adapter_timeout.generate(req)
    assert to_exc.value.error_code == "MODEL_TIMEOUT"
    assert to_exc.value.timed_out is True
    assert sleeps_timeout == [0.2]
    assert chat_timeout.calls_count == 2

    # 5. Auth error 401 never retried
    sleeps_auth: list[float] = []
    chat_auth = _ScriptedLangChainModel(
        events=[cohere.errors.UnauthorizedError(body="bad api key")]
    )
    adapter_auth = LangChainChatModelAdapter(
        chat_auth,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=3,
        sleep_fn=sleeps_auth.append,
    )
    from orbi.modules.mod04_runtime import ModelAdapterError

    with pytest.raises(ModelAuthenticationError) as auth_exc:
        adapter_auth.generate(req)
    assert auth_exc.value.error_code == "MODEL_AUTH_FAILED"
    assert auth_exc.value.retryable is False
    assert sleeps_auth == []
    assert chat_auth.calls_count == 1

    # 6. Cohere ApiError strips raw Envoy HTTP headers from normalized exception message
    chat_400 = _ScriptedLangChainModel(
        events=[
            cohere.errors.BadRequestError(
                body={"message": "invalid request"},
                headers={"x-envoy-upstream-service-time": "11", "x-debug-trace-id": "abc"},
            )
        ]
    )
    adapter_400 = LangChainChatModelAdapter(
        chat_400,
        provider_name="cohere",
        model_name=DEFAULT_COHERE_MODEL_NAME,
        max_retries=2,
        sleep_fn=sleeps_auth.append,
    )
    with pytest.raises(ModelAdapterError) as bad_exc:
        adapter_400.generate(req)
    assert bad_exc.value.api_status_code == "400"
    assert bad_exc.value.retryable is False
    assert "HTTP 400: invalid request" in str(bad_exc.value)
    assert "x-envoy-upstream-service-time" not in str(bad_exc.value)


def _build_runtime_fixture(db_pools: DatabasePools, m0_settings: OrbiSettings) -> dict[str, Any]:
    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    alice_id = uuid4()
    agent_id = f"m4_coh_{suffix}"
    instance_id = f"oci_coh_{suffix}"
    clock_res = f"clock_coh_{suffix}"
    notes_res = f"notes_coh_{suffix}"
    sensitive_tool_id = f"coh_{suffix}.send_email"
    broken_tool_id = f"coh_{suffix}.broken_read"

    with db_pools.app_connection() as conn:
        conn.execute(
            "INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) VALUES (%s, %s, %s, 'PERSONAL')",
            (tenant_id, f"coh-tenant-{suffix}", "Cohere Test Tenant"),
        )
        conn.execute(
            "INSERT INTO orbi_app.users (user_id, handle, display_name) VALUES (%s, %s, %s)",
            (alice_id, f"coh-alice-{suffix}", "Alice"),
        )
        conn.execute(
            "INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role) VALUES (%s, %s, 'OWNER')",
            (tenant_id, alice_id),
        )

    audit = AuditService(db_pools)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    fga = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga,
        store_name=f"coh-store-{suffix}",
        audit_service=audit,
    )
    authz.bootstrap(actor="pytest:cohere")
    task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
    task_manager = TaskManager(db_pools, authz_service=authz, audit_service=audit)
    gateway = ToolExecutionGateway(
        pools=db_pools,
        tool_registry=tool_registry,
        authz_service=authz,
        task_state=task_store,
        audit_service=audit,
        allow_sensitive_tool_execution=False,
    )
    register_starter_tools(tool_registry, gateway, db_pools, actor="pytest:cohere")
    _obj = {"type": "object", "properties": {}, "additionalProperties": True}
    tool_registry.register_tool(
        ToolDefinition(
            tool_id=sensitive_tool_id,
            tool_version="1.0.0",
            display_name="Send Email",
            description="Irreversible/sensitive email send",
            adapter_type=AdapterType.API_SDK,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
            input_schema=_obj,
            output_schema=_obj,
            required_resource_relation=ResourceRelation.WRITER,
        )
    )
    tool_registry.register_tool(
        ToolDefinition(
            tool_id=broken_tool_id,
            tool_version="1.0.0",
            display_name="Broken Read",
            description="Tool raising terminal error",
            adapter_type=AdapterType.NATIVE_PYTHON,
            isolation_zone=IsolationZone.ZONE_1_API,
            sensitivity_tier=SensitivityTier.READ_ONLY,
            input_schema=_obj,
            output_schema=_obj,
            required_resource_relation=ResourceRelation.READER,
        )
    )
    gateway.register_adapter(
        broken_tool_id,
        lambda ctx, args: (_ for _ in ()).throw(
            TerminalToolError("Upstream tool failure", error_code="UPSTREAM_BROKEN")
        ),
    )

    sensitive_calls: list[dict[str, Any]] = []
    gateway.register_adapter(
        sensitive_tool_id,
        lambda ctx, args: sensitive_calls.append(dict(args)) or {"sent": True},
    )

    all_tools = (
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
        sensitive_tool_id,
        broken_tool_id,
    )
    agent_registry.register_agent(
        AgentDefinition(
            agent_id=agent_id,
            display_name="Cohere Test Agent",
            role_description="Executes governed tools via MOD-08",
            max_steps_per_turn=8,
            max_tokens_per_turn=16000,
            configured_tool_ids=all_tools,
        )
    )
    tuples = [
        TupleKey(user=f"user:{alice_id}", relation="admin", object=f"tenant:{tenant_id}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{instance_id}"),
        TupleKey(user=f"user:{alice_id}", relation="allowed_user", object=f"agent:{agent_id}"),
        *(TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}") for tid in all_tools),
        *(TupleKey(user=f"user:{alice_id}", relation="allowed_user", object=f"tool:{tid}") for tid in all_tools),
        *(TupleKey(user=f"instance:{instance_id}", relation="allowed_instance", object=f"tool:{tid}") for tid in all_tools),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
        TupleKey(user=f"user:{alice_id}", relation="reader", object=f"resource:{clock_res}"),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
        TupleKey(user=f"user:{alice_id}", relation="owner", object=f"resource:{notes_res}"),
    ]
    authz.update_policy_tuples(writes=tuples, actor="pytest:cohere")
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)

    return {
        "tenant_id": tenant_id,
        "alice_id": alice_id,
        "agent_id": agent_id,
        "instance_id": instance_id,
        "clock_res": clock_res,
        "notes_res": notes_res,
        "sensitive_tool_id": sensitive_tool_id,
        "broken_tool_id": broken_tool_id,
        "sensitive_calls": sensitive_calls,
        "audit": audit,
        "tool_registry": tool_registry,
        "agent_registry": agent_registry,
        "discovery": discovery,
        "task_store": task_store,
        "task_manager": task_manager,
        "gateway": gateway,
        "fga": fga,
    }


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: Any) -> None:
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'CANCELLED', cancellation_requested = TRUE,
                claimed_by_worker_id = NULL, lease_expires_at = NULL,
                active_interaction_id = NULL, resume_token_id = NULL,
                updated_at = now()
            WHERE tenant_id = %s
              AND status NOT IN ('COMPLETED','FAILED','CANCELLED','CANCELLED_AFTER_EXTERNAL_COMMIT','EXPIRED')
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


def test_cohere_tool_calling_mod08_multi_tool_errors_and_v01_sensitive_blocking(
    db_pools: DatabasePools, m0_settings: OrbiSettings
) -> None:
    ctx = _build_runtime_fixture(db_pools, m0_settings)
    try:
        # Turn 1: Cohere emits TWO tool calls in one response + next turn calls broken tool + tries sensitive tool
        scripted = _ScriptedLangChainModel(
            events=[
                AIMessage(
                    content="Checking time and adding note.",
                    tool_calls=[
                        {
                            "id": "call_time_1",
                            "name": to_provider_tool_name(UTILITY_GET_CURRENT_TIME_ID),
                            "args": {"timezone": "UTC", "target_resource": ctx["clock_res"]},
                            "type": "tool_call",
                        },
                        {
                            "id": "call_note_2",
                            "name": to_provider_tool_name(NOTES_ADD_NOTE_ID),
                            "args": {
                                "title": "Cohere Note",
                                "body": "Saved via MOD-08",
                                "tags": ["cohere"],
                                "target_resource": ctx["notes_res"],
                            },
                            "type": "tool_call",
                        },
                    ],
                    usage_metadata={"input_tokens": 50, "output_tokens": 30, "total_tokens": 80},
                ),
                AIMessage(
                    content="Checking broken tool and testing sensitive block.",
                    tool_calls=[
                        {
                            "id": "call_broken_3",
                            "name": to_provider_tool_name(ctx["broken_tool_id"]),
                            "args": {"target_resource": ctx["clock_res"]},
                            "type": "tool_call",
                        },
                        {
                            "id": "call_sens_4",
                            "name": to_provider_tool_name(ctx["sensitive_tool_id"]),
                            "args": {"target_resource": ctx["notes_res"]},
                            "type": "tool_call",
                        },
                    ],
                    usage_metadata={"input_tokens": 90, "output_tokens": 20, "total_tokens": 110},
                ),
                AIMessage(
                    content="Saved Cohere Note; broken tool error handled and sensitive send_email remained blocked.",
                    tool_calls=[],
                    usage_metadata={"input_tokens": 120, "output_tokens": 25, "total_tokens": 145},
                ),
            ]
        )
        cohere_adapter = LangChainChatModelAdapter(
            scripted,
            provider_name="cohere",
            model_name=DEFAULT_COHERE_MODEL_NAME,
        )
        runtime = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=ctx["task_manager"],
            task_state=ctx["task_store"],
            agent_registry=ctx["agent_registry"],
            tool_registry=ctx["tool_registry"],
            discovery_service=ctx["discovery"],
            gateway=ctx["gateway"],
            model_adapter=cohere_adapter,
            audit_service=ctx["audit"],
            instance_id=ctx["instance_id"],
            allow_approval_interrupts=False,
        )
        runtime.setup()

        task = ctx["task_manager"].create_task(
            tenant_id=ctx["tenant_id"],
            owner_user_id=ctx["alice_id"],
            agent_id=ctx["agent_id"],
            input_payload={"goal": "Check time, save note, and verify tool safety."},
        )
        outcome = runtime.poll_and_run_once(worker_id="w-cohere-e2e")
        assert outcome is not None
        assert outcome.status == TaskStatus.COMPLETED
        assert outcome.usage.steps_used == 3
        assert outcome.usage.total_tokens == 335
        assert len(ctx["sensitive_calls"]) == 0  # Hard-blocked in v0.1!

        # Both step-1 and step-2 executed via MOD-08 with durable receipts
        r1 = ctx["gateway"].get_receipt_by_step(task.task_id, task.execution_id, "step-1")
        r2 = ctx["gateway"].get_receipt_by_step(task.task_id, task.execution_id, "step-2")
        r3 = ctx["gateway"].get_receipt_by_step(task.task_id, task.execution_id, "step-3")
        assert r1 is not None and r1["status"] == "CONFIRMED_SUCCESS"
        assert r2 is not None and r2["status"] == "CONFIRMED_SUCCESS"
        assert r3 is not None and r3["status"] == "CONFIRMED_FAILURE_TERMINAL"

        # Verify ToolMessage error feedback reached the model cleanly on turn 3
        turn3_messages = scripted.recorded_messages[-1]
        tool_msgs = [m for m in turn3_messages if m.type == "tool"]
        assert [m.tool_call_id for m in tool_msgs] == [
            "call_time_1",
            "call_note_2",
            "call_broken_3",
            "call_sens_4",
        ]
        assert "APPROVAL_REQUIRED" in tool_msgs[3].content

        # Provider rate-limit/timeout propagates cleanly to MOD-03 FAILED instead of crashing worker
        rl_adapter = LangChainChatModelAdapter(
            _ScriptedLangChainModel(
                events=[cohere.errors.TooManyRequestsError(body="rate limit")]
            ),
            provider_name="cohere",
            model_name=DEFAULT_COHERE_MODEL_NAME,
            max_retries=0,
        )
        rl_runtime = AgentRuntime(
            pools=db_pools,
            settings=m0_settings,
            task_manager=ctx["task_manager"],
            task_state=ctx["task_store"],
            agent_registry=ctx["agent_registry"],
            tool_registry=ctx["tool_registry"],
            discovery_service=ctx["discovery"],
            gateway=ctx["gateway"],
            model_adapter=rl_adapter,
            audit_service=ctx["audit"],
            instance_id=ctx["instance_id"],
            allow_approval_interrupts=False,
        )
        ctx["task_manager"].create_task(
            tenant_id=ctx["tenant_id"],
            owner_user_id=ctx["alice_id"],
            agent_id=ctx["agent_id"],
            input_payload={"goal": "Trigger rate limit failure"},
        )
        rl_outcome = rl_runtime.poll_and_run_once(worker_id="w-cohere-rl")
        assert rl_outcome is not None
        assert rl_outcome.status == TaskStatus.FAILED
        assert rl_outcome.error_code == "MODEL_RATE_LIMITED"
    finally:
        _cleanup_tenant(db_pools, ctx["tenant_id"])
        ctx["fga"].close()


def test_future_model_selection_architecture_and_provider_regression(
    db_pools: DatabasePools, m0_settings: OrbiSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_cohere_env(monkeypatch)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    # 1. Regression check across stub / ollama / google_genai / cohere via settings only
    for prov, m_name, key in (
        ("stub", "stub-deterministic-v1", None),
        ("ollama", "qwen2.5:7b", None),
        ("google_genai", "gemini-3.6-flash", "dummy-gem-key"),
        ("cohere", DEFAULT_COHERE_MODEL_NAME, "dummy-coh-key"),
    ):
        cfg = OrbiSettings(
            _env_file=None,
            model_provider=prov,
            model_name=m_name,
            model_api_key=key,
        )
        built = create_model_adapter(cfg)
        assert built.provider_name == prov
        assert built.model_name == m_name

    # 2. ModelSelector separates default vs allowlist vs user preference vs per-request override
    multi_settings = OrbiSettings(
        _env_file=None,
        model_provider="google_genai",
        model_name="gemini-3.6-flash",
        model_api_key="gem-backend-secret",
        cohere_api_key="coh-backend-secret",
        allowed_models="cohere:command-a-plus-05-2026,google_genai:gemini-3.6-flash,ollama:qwen2.5:7b",
        database_url=m0_settings.database_url,
        openfga_api_url=m0_settings.openfga_api_url,
    )
    selector = ModelSelector(multi_settings)
    options = selector.list_available_options()
    labels = {opt.selection_id: opt.display_label for opt in options}
    assert labels == {
        "google_genai:gemini-3.6-flash": "Google — Gemini",
        "cohere:command-a-plus-05-2026": "Cohere — Command A+",
        "ollama:qwen2.5:7b": "Local — Ollama (qwen2.5:7b)",
    }
    public_json = json.dumps([opt.to_public_dict() for opt in options])
    assert "gem-backend-secret" not in public_json
    assert "coh-backend-secret" not in public_json

    assert selector.resolve_option().selection_id == "google_genai:gemini-3.6-flash"
    assert (
        selector.resolve_option(
            ModelSelectionContext(user_preferred_selection_id="cohere:command-a-plus-05-2026")
        ).selection_id
        == "cohere:command-a-plus-05-2026"
    )
    assert (
        selector.resolve_option(
            ModelSelectionContext(
                user_preferred_selection_id="cohere:command-a-plus-05-2026",
                request_override_selection_id="ollama:qwen2.5:7b",
            )
        ).selection_id
        == "ollama:qwen2.5:7b"
    )
    coh_adapter = selector.get_adapter(
        ModelSelectionContext(request_override_selection_id="cohere:command-a-plus-05-2026")
    )
    assert coh_adapter.provider_name == "cohere"
    assert isinstance(coh_adapter._chat_model, ChatCohere)

    # Arbitrary unapproved / untrusted frontend selection is blocked cleanly
    with pytest.raises(ModelSelectionError) as sel_err:
        selector.get_adapter(
            ModelSelectionContext(request_override_selection_id="openai:gpt-5-unapproved")
        )
    assert sel_err.value.error_code == "MODEL_SELECTION_NOT_PERMITTED"

    # Unconfigured provider in allowed_models is excluded from selectable catalog
    partial_settings = OrbiSettings(
        _env_file=None,
        model_provider="stub",
        model_name="stub-deterministic-v1",
        allowed_models="stub:stub-deterministic-v1,cohere:command-a-plus-05-2026",
    )
    partial_selector = ModelSelector(partial_settings)
    assert [o.selection_id for o in partial_selector.list_available_options()] == [
        "stub:stub-deterministic-v1"
    ]

    # 3. Runtime honors backend-permitted per-task selection via AgentRuntime without redesigning MOD-04
    ctx = _build_runtime_fixture(db_pools, m0_settings)
    try:
        runtime_settings = OrbiSettings(
            _env_file=None,
            model_provider="stub",
            model_name="stub-deterministic-v1",
            allowed_models="stub:stub-deterministic-v1,stub:stub-alt-v2",
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
        )
        rt_selector = ModelSelector(runtime_settings)
        runtime = AgentRuntime(
            pools=db_pools,
            settings=runtime_settings,
            task_manager=ctx["task_manager"],
            task_state=ctx["task_store"],
            agent_registry=ctx["agent_registry"],
            tool_registry=ctx["tool_registry"],
            discovery_service=ctx["discovery"],
            gateway=ctx["gateway"],
            model_adapter=rt_selector.get_adapter(),
            model_selector=rt_selector,
            audit_service=ctx["audit"],
            instance_id=ctx["instance_id"],
            allow_approval_interrupts=False,
        )
        runtime.setup()

        ok_task = ctx["task_manager"].create_task(
            tenant_id=ctx["tenant_id"],
            owner_user_id=ctx["alice_id"],
            agent_id=ctx["agent_id"],
            input_payload={"goal": "Run selected stub model", "model_selection_id": "stub:stub-alt-v2"},
        )
        ok_out = runtime.poll_and_run_once(worker_id="w-sel-ok")
        assert ok_out is not None and ok_out.status == TaskStatus.COMPLETED

        with db_pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT details
                FROM orbi_app.audit_events
                WHERE task_id = %s AND event_type = 'agent.turn.completed'
                ORDER BY created_at DESC LIMIT 1
                """,
                (ok_task.task_id,),
            ).fetchone()
        assert row is not None
        assert row["details"]["model_name"] == "stub-alt-v2"

        # Disallowed selection fails task cleanly without executing
        ctx["task_manager"].create_task(
            tenant_id=ctx["tenant_id"],
            owner_user_id=ctx["alice_id"],
            agent_id=ctx["agent_id"],
            input_payload={"goal": "Bad override", "model_selection_id": "cohere:unauthorized-hack"},
        )
        bad_out = runtime.poll_and_run_once(worker_id="w-sel-bad")
        assert bad_out is not None
        assert bad_out.status == TaskStatus.FAILED
        assert bad_out.error_code == "MODEL_SELECTION_NOT_PERMITTED"
    finally:
        _cleanup_tenant(db_pools, ctx["tenant_id"])
        ctx["fga"].close()
