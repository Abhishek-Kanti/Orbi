"""Minimal live Cohere API smoke tests via ModelAdapter -> AgentRuntime -> MOD-08.

Skipped automatically whenever Cohere API credentials are unavailable.
"""

from __future__ import annotations

import os
from uuid import uuid4

import pytest

from orbi.config import DEFAULT_COHERE_MODEL_NAME, OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager, TaskStatus
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    ModelGenerateRequest,
    ModelMessage,
    ModelRole,
    create_model_adapter,
    resolve_cohere_api_key,
)
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import ToolExecutionGateway
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
)
from orbi.modules.mod15_audit import AuditService
from orbi.tools import UTILITY_GET_CURRENT_TIME_ID, register_starter_tools


def _resolve_live_cohere_key_and_model() -> tuple[str | None, str]:
    key = resolve_cohere_api_key()
    env_settings: OrbiSettings | None = None
    if not key:
        env_settings = OrbiSettings()
        key = resolve_cohere_api_key(env_settings)
    model_name = DEFAULT_COHERE_MODEL_NAME
    if os.environ.get("ORBI_MODEL_PROVIDER", "").strip() == "cohere":
        raw_name = os.environ.get("ORBI_MODEL_NAME", "").strip()
        if raw_name:
            model_name = raw_name
    elif env_settings is not None and env_settings.model_provider == "cohere":
        model_name = env_settings.model_name
    return key, model_name


def test_cohere_live_completion_smoke() -> None:
    """Execute one live plain-text completion via Cohere when credentials exist."""
    api_key, model_name = _resolve_live_cohere_key_and_model()
    if not api_key:
        pytest.skip(
            "Live Cohere API key unavailable (set COHERE_API_KEY or ORBI_MODEL_API_KEY with ORBI_MODEL_PROVIDER=cohere)"
        )

    cohere_settings = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name=model_name,
        cohere_api_key=api_key,
    )
    adapter = create_model_adapter(cohere_settings)
    resp = adapter.generate(
        ModelGenerateRequest(
            messages=(
                ModelMessage(role=ModelRole.SYSTEM, content="Reply in one short sentence."),
                ModelMessage(role=ModelRole.USER, content="Say hello from Orbi."),
            )
        )
    )
    assert resp.provider == "cohere"
    assert resp.model_name == model_name
    assert resp.content.strip()
    assert resp.usage.total_tokens > 0


def test_cohere_live_tool_calling_through_mod08_smoke(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Execute one bounded AgentRuntime turn against live Cohere with MOD-08 tool execution."""
    api_key, model_name = _resolve_live_cohere_key_and_model()
    if not api_key:
        pytest.skip(
            "Live Cohere API key unavailable (set COHERE_API_KEY or ORBI_MODEL_API_KEY with ORBI_MODEL_PROVIDER=cohere)"
        )

    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    user_id = uuid4()
    agent_id = f"m4_cohere_{suffix}"
    instance_id = f"oci_cohere_{suffix}"
    clock_res = f"clock_cohere_{suffix}"

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, f"cohere-tenant-{suffix}", "Cohere Smoke Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"cohere-user-{suffix}", "Cohere Smoke User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )

    audit = AuditService(db_pools)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    try:
        authz = AuthorizationService(
            db_pools,
            client,
            store_name=f"m4-cohere-{suffix}",
            audit_service=audit,
        )
        authz.bootstrap(actor="pytest:cohere_smoke")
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
        register_starter_tools(tool_registry, gateway, db_pools, actor="pytest:cohere_smoke")
        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_id,
                display_name="Cohere Smoke Agent",
                role_description="Reports UTC time using utility.get_current_time.",
                max_steps_per_turn=4,
                max_tokens_per_turn=8000,
                configured_tool_ids=(UTILITY_GET_CURRENT_TIME_ID,),
            )
        )
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=f"user:{user_id}", relation="admin", object=f"tenant:{tenant_id}"),
                TupleKey(
                    user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{instance_id}"
                ),
                TupleKey(
                    user=f"user:{user_id}", relation="allowed_user", object=f"agent:{agent_id}"
                ),
                TupleKey(
                    user=f"agent:{agent_id}",
                    relation="allowed_agent",
                    object=f"tool:{UTILITY_GET_CURRENT_TIME_ID}",
                ),
                TupleKey(
                    user=f"user:{user_id}",
                    relation="allowed_user",
                    object=f"tool:{UTILITY_GET_CURRENT_TIME_ID}",
                ),
                TupleKey(
                    user=f"instance:{instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{UTILITY_GET_CURRENT_TIME_ID}",
                ),
                TupleKey(
                    user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"
                ),
                TupleKey(
                    user=f"user:{user_id}", relation="reader", object=f"resource:{clock_res}"
                ),
            ],
            actor="pytest:cohere_smoke_policy",
        )

        cohere_settings = OrbiSettings(
            _env_file=None,
            model_provider="cohere",
            model_name=model_name,
            cohere_api_key=api_key,
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
        )
        adapter = create_model_adapter(cohere_settings)
        runtime = AgentRuntime(
            pools=db_pools,
            settings=cohere_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=ToolDiscoveryService(agent_registry, tool_registry, authz),
            gateway=gateway,
            model_adapter=adapter,
            audit_service=audit,
            instance_id=instance_id,
            allow_approval_interrupts=False,
        )
        runtime.setup()
        task = task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=user_id,
            agent_id=agent_id,
            input_payload={
                "goal": "Call utility.get_current_time for UTC and reply with the current time in one short sentence.",
                "target_resource": clock_res,
            },
        )
        outcome = runtime.poll_and_run_once(worker_id="w-cohere-smoke")
        assert outcome is not None
        assert outcome.status == TaskStatus.COMPLETED
        assert outcome.usage.total_tokens > 0
        assert outcome.final_answer
        receipt = gateway.get_receipt_by_step(task.task_id, task.execution_id, "step-1")
        assert receipt is not None
        assert receipt["tool_id"] == UTILITY_GET_CURRENT_TIME_ID
        assert receipt["status"] == "CONFIRMED_SUCCESS"
    finally:
        with db_pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'CANCELLED',
                    cancellation_requested = TRUE,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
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
        client.close()
