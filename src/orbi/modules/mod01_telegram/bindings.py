"""MOD-01: Channel identity binding repository and idempotent owner bootstrap."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram.models import (
    BindingStatus,
    ChannelBinding,
    OwnerBootstrapResult,
)
from orbi.modules.mod03_tasks import TaskManager
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentKind, AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import ToolExecutionGateway
from orbi.modules.mod09_authz import AuthorizationService, TupleKey
from orbi.modules.mod10_memory import (
    HybridMemoryRetriever,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    MemoryRetrievalPort,
    build_embedding_adapter,
)
from orbi.modules.mod13_browser import (
    ALL_BROWSER_TOOL_IDS,
    PlaywrightBrowserManager,
    default_browser_resource_for_user,
    register_browser_tools,
)
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    ALL_FS_TOOL_IDS,
    ALL_PROCESS_TOOL_IDS,
    ALL_SCREEN_TOOL_IDS,
    WindowsCompanionClient,
    default_desktop_resource_for_user,
    default_fs_resource_for_user,
    default_process_resource_for_user,
    default_screen_resource_for_user,
    register_windows_companion_tools,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    default_memory_resource_for_user,
    register_memory_curation_tools,
    register_memory_search_tool,
    register_starter_tools,
)

_BINDING_COLUMNS = """
    binding_id,
    tenant_id,
    user_id,
    channel,
    external_user_id,
    external_chat_id,
    status,
    metadata,
    created_at,
    updated_at
"""


def _row_to_binding(row: Mapping[str, Any]) -> ChannelBinding:
    return ChannelBinding(
        binding_id=row["binding_id"],
        tenant_id=row["tenant_id"],
        user_id=row["user_id"],
        channel=row["channel"],
        external_user_id=row["external_user_id"],
        external_chat_id=row["external_chat_id"],
        status=BindingStatus(row["status"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def default_notes_resource_for_user(user_id: UUID) -> str:
    """Return user-scoped personal notes resource ID (preserves multi-user isolation)."""
    return f"notes_user_{user_id.hex[:12]}"


def default_clock_resource_for_tenant(tenant_id: UUID) -> str:
    """Return tenant-scoped clock resource ID."""
    return f"clock_tenant_{tenant_id.hex[:12]}"


class ChannelBindingRepository:
    """PostgreSQL store for numeric channel identity bindings (no auto-creation on ingress)."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def get_binding(
        self,
        *,
        channel: str = "telegram",
        external_user_id: str,
    ) -> ChannelBinding | None:
        """Fetch binding regardless of status."""
        if not external_user_id or not external_user_id.strip():
            return None
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_BINDING_COLUMNS}
                FROM orbi_app.channel_bindings
                WHERE channel = %s AND external_user_id = %s
                """,
                (channel.strip().lower(), external_user_id.strip()),
            ).fetchone()
            return _row_to_binding(row) if row is not None else None

    def get_active_binding(
        self,
        *,
        channel: str = "telegram",
        external_user_id: str,
    ) -> ChannelBinding | None:
        """Fetch binding iff binding, user account, and tenant membership are active."""
        if not external_user_id or not external_user_id.strip():
            return None
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT
                    b.binding_id,
                    b.tenant_id,
                    b.user_id,
                    b.channel,
                    b.external_user_id,
                    b.external_chat_id,
                    b.status,
                    b.metadata,
                    b.created_at,
                    b.updated_at
                FROM orbi_app.channel_bindings AS b
                JOIN orbi_app.users AS u
                  ON u.user_id = b.user_id
                JOIN orbi_app.tenant_memberships AS tm
                  ON tm.tenant_id = b.tenant_id AND tm.user_id = b.user_id
                WHERE b.channel = %s
                  AND b.external_user_id = %s
                  AND b.status = 'ACTIVE'
                  AND u.status = 'ACTIVE'
                """,
                (channel.strip().lower(), external_user_id.strip()),
            ).fetchone()
            return _row_to_binding(row) if row is not None else None

    def upsert_binding(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        channel: str = "telegram",
        external_user_id: str,
        external_chat_id: str | None = None,
        status: BindingStatus = BindingStatus.ACTIVE,
        metadata: Mapping[str, Any] | None = None,
    ) -> ChannelBinding:
        """Idempotently bind an external numeric user ID to an Orbi user and tenant."""
        clean_channel = channel.strip().lower()
        clean_ext_user = external_user_id.strip()
        if clean_channel == "telegram" and not clean_ext_user.lstrip("-").isdigit():
            raise ValueError(
                f"Telegram external_user_id must be a numeric user ID, got {external_user_id!r}"
            )
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                INSERT INTO orbi_app.channel_bindings (
                    binding_id,
                    tenant_id,
                    user_id,
                    channel,
                    external_user_id,
                    external_chat_id,
                    status,
                    metadata
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (channel, external_user_id) DO UPDATE
                    SET tenant_id = EXCLUDED.tenant_id,
                        user_id = EXCLUDED.user_id,
                        external_chat_id = COALESCE(
                            EXCLUDED.external_chat_id,
                            orbi_app.channel_bindings.external_chat_id
                        ),
                        status = EXCLUDED.status,
                        metadata = orbi_app.channel_bindings.metadata || EXCLUDED.metadata,
                        updated_at = now()
                RETURNING {_BINDING_COLUMNS}
                """,
                (
                    uuid4(),
                    tenant_id,
                    user_id,
                    clean_channel,
                    clean_ext_user,
                    external_chat_id,
                    status.value,
                    Jsonb(dict(metadata or {})),
                ),
            ).fetchone()
            assert row is not None
            return _row_to_binding(row)

    def set_binding_status(
        self,
        binding_id: UUID,
        status: BindingStatus,
    ) -> ChannelBinding | None:
        """Update lifecycle status (ACTIVE/SUSPENDED/REVOKED) of an existing binding."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.channel_bindings
                SET status = %s,
                    updated_at = now()
                WHERE binding_id = %s
                RETURNING {_BINDING_COLUMNS}
                """,
                (status.value, binding_id),
            ).fetchone()
            return _row_to_binding(row) if row is not None else None


def provision_user_memory_search_access(
    authz_service: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    actor: str = "system:owner_bootstrap",
    correlation_id: UUID | None = None,
) -> str:
    """Provision per-user memory resource and OpenFGA tuples for ``memory.search`` ONLY.

    Deliberately does NOT grant ``memory.remember`` or ``memory.forget`` in M6.4.
    """
    mem_res = default_memory_resource_for_user(user_id)
    tuples = [
        TupleKey(
            user=f"agent:{agent_id}",
            relation="allowed_agent",
            object=f"tool:{MEMORY_SEARCH_ID}",
        ),
        TupleKey(
            user=f"user:{user_id}",
            relation="allowed_user",
            object=f"tool:{MEMORY_SEARCH_ID}",
        ),
        TupleKey(
            user=f"instance:{instance_id}",
            relation="allowed_instance",
            object=f"tool:{MEMORY_SEARCH_ID}",
        ),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"resource:{mem_res}",
        ),
        TupleKey(
            user=f"user:{user_id}",
            relation="owner",
            object=f"resource:{mem_res}",
        ),
    ]
    authz_service.register_entity_tuples(
        writes=tuples,
        actor=actor,
        correlation_id=correlation_id,
    )
    return mem_res


def provision_user_memory_curation_access(
    authz_service: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    actor: str = "system:owner_bootstrap",
    correlation_id: UUID | None = None,
) -> str:
    """Provision per-user memory resource and OpenFGA tuples for search + explicit curation tools."""
    mem_res = provision_user_memory_search_access(
        authz_service,
        tenant_id=tenant_id,
        user_id=user_id,
        agent_id=agent_id,
        instance_id=instance_id,
        actor=actor,
        correlation_id=correlation_id,
    )
    curation_tuples = [
        TupleKey(
            user=f"agent:{agent_id}",
            relation="allowed_agent",
            object=f"tool:{tid}",
        )
        for tid in (MEMORY_REMEMBER_ID, MEMORY_FORGET_ID)
    ] + [
        TupleKey(
            user=f"user:{user_id}",
            relation="allowed_user",
            object=f"tool:{tid}",
        )
        for tid in (MEMORY_REMEMBER_ID, MEMORY_FORGET_ID)
    ] + [
        TupleKey(
            user=f"instance:{instance_id}",
            relation="allowed_instance",
            object=f"tool:{tid}",
        )
        for tid in (MEMORY_REMEMBER_ID, MEMORY_FORGET_ID)
    ]
    authz_service.register_entity_tuples(
        writes=curation_tuples,
        actor=actor,
        correlation_id=correlation_id,
    )
    return mem_res


def provision_user_browser_access(
    authz_service: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    actor: str = "system:owner_bootstrap",
    correlation_id: UUID | None = None,
) -> str:
    """Provision per-user browser resource and OpenFGA tuples for all MOD-13 browser tools."""
    browser_res = default_browser_resource_for_user(user_id)
    tuples: list[TupleKey] = [
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"resource:{browser_res}",
        ),
        TupleKey(
            user=f"user:{user_id}",
            relation="owner",
            object=f"resource:{browser_res}",
        ),
    ]
    for tid in ALL_BROWSER_TOOL_IDS:
        tuples.extend(
            [
                TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}"),
                TupleKey(user=f"user:{user_id}", relation="allowed_user", object=f"tool:{tid}"),
                TupleKey(
                    user=f"instance:{instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{tid}",
                ),
            ]
        )
    authz_service.register_entity_tuples(
        writes=tuples,
        actor=actor,
        correlation_id=correlation_id,
    )
    return browser_res


def provision_user_desktop_access(
    authz_service: AuthorizationService,
    *,
    tenant_id: UUID,
    user_id: UUID,
    agent_id: str,
    instance_id: str,
    actor: str = "system:owner_bootstrap",
    correlation_id: UUID | None = None,
) -> str:
    """Provision per-user desktop, filesystem, process, & screen resources and OpenFGA tuples for MOD-14 tools."""
    desktop_res = default_desktop_resource_for_user(user_id)
    fs_res = default_fs_resource_for_user(user_id)
    process_res = default_process_resource_for_user(user_id)
    screen_res = default_screen_resource_for_user(user_id)
    # Provision each capability family in bounded batches so each OpenFGA /write stays well under
    # OpenFGA's 100-operation per-request entity limit.
    max_batch_size = 80
    for res_id, tool_ids in (
        (desktop_res, ALL_DESKTOP_TOOL_IDS),
        (fs_res, ALL_FS_TOOL_IDS),
        (process_res, ALL_PROCESS_TOOL_IDS),
        (screen_res, ALL_SCREEN_TOOL_IDS),
    ):
        batch_tuples: list[TupleKey] = [
            TupleKey(
                user=f"tenant:{tenant_id}",
                relation="tenant",
                object=f"resource:{res_id}",
            ),
            TupleKey(
                user=f"user:{user_id}",
                relation="owner",
                object=f"resource:{res_id}",
            ),
        ]
        for tid in tool_ids:
            batch_tuples.extend(
                [
                    TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{tid}"),
                    TupleKey(user=f"user:{user_id}", relation="allowed_user", object=f"tool:{tid}"),
                    TupleKey(
                        user=f"instance:{instance_id}",
                        relation="allowed_instance",
                        object=f"tool:{tid}",
                    ),
                ]
            )
        for offset in range(0, len(batch_tuples), max_batch_size):
            authz_service.register_entity_tuples(
                writes=batch_tuples[offset : offset + max_batch_size],
                actor=actor,
                correlation_id=correlation_id,
            )
    return desktop_res


def bootstrap_initial_owner(
    *,
    pools: DatabasePools,
    settings: OrbiSettings,
    authz_service: AuthorizationService,
    agent_registry: AgentRegistry,
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    binding_repo: ChannelBindingRepository,
    audit_service: AuditService,
    memory_retriever: MemoryRetrievalPort | None = None,
    memory_resolution_engine: MemoryResolutionEngine | None = None,
    browser_manager: PlaywrightBrowserManager | None = None,
    windows_companion_client: WindowsCompanionClient | None = None,
    task_manager: TaskManager | None = None,
    telegram_owner_user_id: int | None = None,
    correlation_id: UUID | None = None,
) -> OwnerBootstrapResult:
    """Idempotently provision owner tenant/user, Telegram binding, starter tools, agent & OpenFGA tuples."""
    corr_id = correlation_id or uuid4()
    resolved_tg_owner_id = (
        telegram_owner_user_id
        if telegram_owner_user_id is not None
        else settings.telegram_owner_user_id
    )

    with pools.app_connection() as conn:
        t_row = conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            ON CONFLICT (slug) DO UPDATE SET updated_at = orbi_app.tenants.updated_at
            RETURNING tenant_id
            """,
            (uuid4(), settings.owner_tenant_slug, f"{settings.owner_display_name} Household"),
        ).fetchone()
        assert t_row is not None
        tenant_id: UUID = t_row["tenant_id"]

        u_row = conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name, status)
            VALUES (%s, %s, %s, 'ACTIVE')
            ON CONFLICT (handle) DO UPDATE SET updated_at = orbi_app.users.updated_at
            RETURNING user_id
            """,
            (uuid4(), settings.owner_user_handle, settings.owner_display_name),
        ).fetchone()
        assert u_row is not None
        owner_user_id: UUID = u_row["user_id"]

        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            ON CONFLICT (tenant_id, user_id) DO NOTHING
            """,
            (tenant_id, owner_user_id),
        )

    register_starter_tools(
        tool_registry,
        gateway,
        pools,
        actor="system:owner_bootstrap",
    )

    configured_tool_ids: list[str] = [
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
    ]
    curation_enabled = bool(settings.memory_tools_enabled and settings.memory_curation_enabled)
    if settings.memory_tools_enabled:
        effective_retriever = memory_retriever
        effective_resolution_engine = memory_resolution_engine
        if effective_retriever is None or (curation_enabled and effective_resolution_engine is None):
            try:
                emb_adapter = build_embedding_adapter(settings)
            except Exception:
                emb_adapter = None
            mem_store = (
                effective_resolution_engine.store
                if effective_resolution_engine is not None
                else MemoryFoundationStore(
                    pools,
                    authz_service=authz_service,
                    audit_service=audit_service,
                    embedding_adapter=emb_adapter,
                )
            )
            if effective_retriever is None:
                effective_retriever = HybridMemoryRetriever.from_store(
                    pools,
                    store=mem_store,
                    embedding_adapter=emb_adapter,
                    vector_min_cosine_similarity=settings.memory_vector_min_cosine_similarity,
                )
            if curation_enabled and effective_resolution_engine is None:
                effective_resolution_engine = MemoryResolutionEngine(
                    pools,
                    store=mem_store,
                    authz_service=authz_service,
                    audit_service=audit_service,
                )
        if curation_enabled:
            assert effective_resolution_engine is not None
            register_memory_curation_tools(
                tool_registry,
                gateway,
                effective_resolution_engine,
                retriever=effective_retriever,
                task_manager=task_manager,
                audit_service=audit_service,
                clarification_ttl_seconds=settings.memory_clarification_ttl_seconds,
                actor="system:owner_bootstrap",
            )
            configured_tool_ids.extend([MEMORY_SEARCH_ID, MEMORY_REMEMBER_ID, MEMORY_FORGET_ID])
        else:
            register_memory_search_tool(
                tool_registry,
                gateway,
                retriever=effective_retriever,
                actor="system:owner_bootstrap",
            )
            configured_tool_ids.append(MEMORY_SEARCH_ID)

    browser_enabled = bool(settings.browser_tools_enabled and browser_manager is not None)
    if browser_enabled:
        assert browser_manager is not None
        register_browser_tools(
            tool_registry,
            gateway,
            browser_manager,
            actor="system:owner_bootstrap",
            correlation_id=corr_id,
        )
        configured_tool_ids.extend(ALL_BROWSER_TOOL_IDS)

    desktop_enabled = bool(
        settings.windows_companion_enabled and windows_companion_client is not None
    )
    if desktop_enabled:
        assert windows_companion_client is not None
        register_windows_companion_tools(
            tool_registry,
            gateway,
            windows_companion_client,
            actor="system:owner_bootstrap",
            correlation_id=corr_id,
        )
        configured_tool_ids.extend(ALL_DESKTOP_TOOL_IDS)
        configured_tool_ids.extend(ALL_FS_TOOL_IDS)
        configured_tool_ids.extend(ALL_PROCESS_TOOL_IDS)
        configured_tool_ids.extend(ALL_SCREEN_TOOL_IDS)

    agent_registry.register_agent(
        AgentDefinition(
            agent_id=settings.default_agent_id,
            display_name="Orbi Assistant",
            role_description="Personal AI assistant executing authorized tools via MOD-08",
            agent_kind=AgentKind.MANAGER,
            max_steps_per_turn=settings.default_max_steps_per_task,
            max_tokens_per_turn=settings.default_max_tokens_per_task,
            configured_tool_ids=tuple(configured_tool_ids),
        )
    )

    clock_res = default_clock_resource_for_tenant(tenant_id)
    notes_res = default_notes_resource_for_user(owner_user_id)
    memory_res: str | None = None
    browser_res: str | None = None
    desktop_res: str | None = None

    starter_tool_ids = (
        UTILITY_GET_CURRENT_TIME_ID,
        NOTES_LIST_NOTES_ID,
        NOTES_ADD_NOTE_ID,
    )
    owner_tuples = [
        TupleKey(user=f"user:{owner_user_id}", relation="admin", object=f"tenant:{tenant_id}"),
        TupleKey(
            user=f"tenant:{tenant_id}",
            relation="tenant",
            object=f"instance:{settings.instance_id}",
        ),
        TupleKey(
            user=f"user:{owner_user_id}",
            relation="allowed_user",
            object=f"agent:{settings.default_agent_id}",
        ),
        *(
            TupleKey(
                user=f"agent:{settings.default_agent_id}",
                relation="allowed_agent",
                object=f"tool:{tid}",
            )
            for tid in starter_tool_ids
        ),
        *(
            TupleKey(
                user=f"user:{owner_user_id}",
                relation="allowed_user",
                object=f"tool:{tid}",
            )
            for tid in starter_tool_ids
        ),
        *(
            TupleKey(
                user=f"instance:{settings.instance_id}",
                relation="allowed_instance",
                object=f"tool:{tid}",
            )
            for tid in starter_tool_ids
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{clock_res}"),
        TupleKey(
            user=f"tenant:{tenant_id}#member",
            relation="reader",
            object=f"resource:{clock_res}",
        ),
        TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{notes_res}"),
        TupleKey(user=f"user:{owner_user_id}", relation="owner", object=f"resource:{notes_res}"),
    ]
    authz_service.register_entity_tuples(
        writes=owner_tuples,
        actor="system:owner_bootstrap",
        correlation_id=corr_id,
    )
    if settings.memory_tools_enabled:
        if curation_enabled:
            memory_res = provision_user_memory_curation_access(
                authz_service,
                tenant_id=tenant_id,
                user_id=owner_user_id,
                agent_id=settings.default_agent_id,
                instance_id=settings.instance_id,
                actor="system:owner_bootstrap",
                correlation_id=corr_id,
            )
        else:
            memory_res = provision_user_memory_search_access(
                authz_service,
                tenant_id=tenant_id,
                user_id=owner_user_id,
                agent_id=settings.default_agent_id,
                instance_id=settings.instance_id,
                actor="system:owner_bootstrap",
                correlation_id=corr_id,
            )

    if browser_enabled:
        browser_res = provision_user_browser_access(
            authz_service,
            tenant_id=tenant_id,
            user_id=owner_user_id,
            agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            actor="system:owner_bootstrap",
            correlation_id=corr_id,
        )

    if desktop_enabled:
        desktop_res = provision_user_desktop_access(
            authz_service,
            tenant_id=tenant_id,
            user_id=owner_user_id,
            agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            actor="system:owner_bootstrap",
            correlation_id=corr_id,
        )

    owner_binding_id: UUID | None = None
    if resolved_tg_owner_id is not None:
        ext_id = str(int(resolved_tg_owner_id))
        binding = binding_repo.upsert_binding(
            tenant_id=tenant_id,
            user_id=owner_user_id,
            channel="telegram",
            external_user_id=ext_id,
            external_chat_id=ext_id,
            status=BindingStatus.ACTIVE,
            metadata={"bootstrap_source": "env"},
        )
        owner_binding_id = binding.binding_id

    audit_service.record_event(
        correlation_id=corr_id,
        tenant_id=tenant_id,
        event_type="bootstrap.owner_initialized",
        actor="system:owner_bootstrap",
        outcome=AuditOutcome.SUCCESS,
        details={
            "owner_user_id": str(owner_user_id),
            "owner_binding_id": str(owner_binding_id) if owner_binding_id else None,
            "telegram_owner_bound": owner_binding_id is not None,
            "agent_id": settings.default_agent_id,
            "instance_id": settings.instance_id,
            "memory_tools_enabled": settings.memory_tools_enabled,
            "memory_curation_enabled": curation_enabled,
        },
    )

    return OwnerBootstrapResult(
        tenant_id=tenant_id,
        owner_user_id=owner_user_id,
        owner_binding_id=owner_binding_id,
        agent_id=settings.default_agent_id,
        clock_resource_id=clock_res,
        notes_resource_id=notes_res,
        memory_resource_id=memory_res,
        browser_resource_id=browser_res,
        desktop_resource_id=desktop_res,
    )
