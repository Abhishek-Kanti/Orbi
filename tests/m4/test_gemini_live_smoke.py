"""Minimal live Gemini API smoke test via ModelAdapter -> AgentRuntime -> MOD-08.

Skipped automatically whenever Google AI Studio credentials are unavailable.
"""

from __future__ import annotations

import os
from uuid import uuid4

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager, TaskStatus
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    create_model_adapter,
    resolve_gemini_api_key,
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


def test_gemini_live_free_tier_smoke(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Execute one bounded turn against Gemini when credentials are configured."""
    api_key = resolve_gemini_api_key()
    if not api_key:
        pytest.skip(
            "Live Gemini API key unavailable (set ORBI_MODEL_API_KEY with ORBI_MODEL_PROVIDER=google_genai, GOOGLE_API_KEY, or GEMINI_API_KEY)"
        )

    suffix = uuid4().hex[:8]
    tenant_id = uuid4()
    user_id = uuid4()
    agent_id = f"m4_gemini_{suffix}"
    instance_id = f"oci_gemini_{suffix}"
    clock_res = f"clock_gemini_{suffix}"

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, f"gemini-tenant-{suffix}", "Gemini Smoke Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"gemini-user-{suffix}", "Gemini Smoke User"),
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
            store_name=f"m4-gemini-{suffix}",
            audit_service=audit,
        )
        authz.bootstrap(actor="pytest:gemini_smoke")
        task_store = PostgresTaskStateStore(db_pools, audit_service=audit)
        task_manager = TaskManager(db_pools, authz_service=authz, audit_service=audit)
        gateway = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tool_registry,
            authz_service=authz,
            task_state=task_store,
            audit_service=audit,
        )
        register_starter_tools(tool_registry, gateway, db_pools, actor="pytest:gemini_smoke")
        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_id,
                display_name="Gemini Smoke Agent",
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
            actor="pytest:gemini_smoke_policy",
        )

        gemini_settings = OrbiSettings(
            _env_file=None,
            model_provider="google_genai",
            model_name=os.environ.get("ORBI_MODEL_NAME", "").strip() or "gemini-3.6-flash",
            model_api_key=api_key,
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
        )
        adapter = create_model_adapter(gemini_settings)
        runtime = AgentRuntime(
            pools=db_pools,
            settings=gemini_settings,
            task_manager=task_manager,
            task_state=task_store,
            agent_registry=agent_registry,
            tool_registry=tool_registry,
            discovery_service=ToolDiscoveryService(agent_registry, tool_registry, authz),
            gateway=gateway,
            model_adapter=adapter,
            audit_service=audit,
            instance_id=instance_id,
        )
        runtime.setup()
        task = task_manager.create_task(
            tenant_id=tenant_id,
            owner_user_id=user_id,
            agent_id=agent_id,
            input_payload={
                "goal": "Check the current UTC time using your available time tool and reply briefly.",
                "target_resource": clock_res,
            },
        )
        outcome = runtime.poll_and_run_once(worker_id="w-gemini-smoke")
        assert outcome is not None
        assert outcome.status == TaskStatus.COMPLETED
        assert outcome.usage.total_tokens > 0
        assert outcome.final_answer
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
        client.close()
