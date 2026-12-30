"""Application lifecycle container orchestrating M0–M5 subsystems without Redis."""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4

from aiogram import Bot, Dispatcher

from orbi.app.local_chat import LocalChatService
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event, register_log_secrets
from orbi.modules.mod01_telegram import (
    AiogramTelegramSender,
    ChannelBindingRepository,
    OwnerBootstrapResult,
    TelegramIngressService,
    bootstrap_initial_owner,
    build_aiogram_dispatcher,
    resolve_telegram_bot_token,
    validate_telegram_bot,
)
from orbi.modules.mod03_tasks import PostgresTaskStateStore, StaleWorkerClaimError, TaskManager
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    ConversationSummaryWorker,
    ModelAdapterPort,
    ModelSelector,
    OrbiPostgresCheckpointer,
    StartupMemoryBudget,
    StartupMemoryContextProvider,
    resolve_cohere_api_key,
    resolve_gemini_api_key,
)
from orbi.modules.mod06_agent_registry import AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import StaleClaimEpochFencedError, ToolExecutionGateway
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, ToolDiscoveryService
from orbi.modules.mod10_memory import (
    BranchAuthzFilter,
    DerivedGraphProjectionSyncPort,
    EmbeddingPort,
    EntityResolver,
    GraphProjectionDecommissionService,
    GraphProjectionSyncWorker,
    HybridMemoryRetriever,
    MemoryExtractionWorker,
    MemoryExtractorPort,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    ProjectionDriftAuditor,
    ProjectionLifecycleService,
    ProjectionRebuildCoordinator,
    ShadowGraphQueryAdapter,
    build_embedding_adapter,
    build_memory_extractor,
)
from orbi.modules.mod13_browser import BrowserNetworkPolicy, PlaywrightBrowserManager
from orbi.modules.mod14_windows import WindowsCompanionClient
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.modules.mod18_delivery import (
    ChannelSenderPort,
    DeliveryService,
    DeliveryStatus,
    LocalChannelSender,
)
from orbi.modules.mod19_noca import (
    NocaAuthorizer,
    NocaCommandTransport,
    NocaEmergencyStopRecoveryWorker,
    NocaExternalCliMode,
    NocaGrantKeyring,
    NocaPrivilegeDriftMonitor,
    NocaProtocolClient,
    NocaQueueDispatcher,
    NocaReconciler,
    NocaService,
    NocaStopRecoveryState,
    NocaStopRecoverySupervisor,
    PostgresDesktopOwnershipStore,
    PostgresNocaIdentityLookup,
    PostgresNocaStore,
    RuntimeShutdownFence,
    SubprocessNocaTransport,
    TransportSource,
    canonicalize_desktop_target_identity,
)

_LOGGER = logging.getLogger("orbi.app")


class OrbiRuntimeContainer:
    """Single-process lifecycle owner for FastAPI, DB pools, OpenFGA, workers, and MOD-01/18."""

    def __init__(
        self,
        settings: OrbiSettings,
        *,
        model_adapter: ModelAdapterPort | None = None,
        summary_model_adapter: ModelAdapterPort | None = None,
        channel_sender: ChannelSenderPort | None = None,
        embedding_adapter: EmbeddingPort | None = None,
        memory_extractor: MemoryExtractorPort | None = None,
        graph_projection_adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        browser_manager: PlaywrightBrowserManager | None = None,
        windows_companion_client: WindowsCompanionClient | None = None,
        noca_transport: NocaCommandTransport | None = None,
    ) -> None:
        self.settings = settings
        self._injected_model_adapter = model_adapter
        self._injected_summary_model_adapter = summary_model_adapter
        self._injected_channel_sender = channel_sender
        self._injected_embedding_adapter = embedding_adapter
        self._injected_memory_extractor = memory_extractor
        self._injected_graph_projection_adapters = (
            dict(graph_projection_adapters) if graph_projection_adapters else None
        )
        self._injected_browser_manager = browser_manager
        self._injected_windows_companion_client = windows_companion_client
        self._injected_noca_transport = noca_transport

        self.pools: DatabasePools | None = None
        self.checkpointer: OrbiPostgresCheckpointer | None = None
        self.openfga_client: OpenFGAClient | None = None
        self.audit_service: AuditService | None = None
        self.authz_service: AuthorizationService | None = None
        self.tool_registry: ToolRegistry | None = None
        self.agent_registry: AgentRegistry | None = None
        self.discovery_service: ToolDiscoveryService | None = None
        self.task_store: PostgresTaskStateStore | None = None
        self.task_manager: TaskManager | None = None
        self.gateway: ToolExecutionGateway | None = None
        self.embedding_adapter: EmbeddingPort | None = None
        self.memory_store: MemoryFoundationStore | None = None
        self.graph_projection_worker: GraphProjectionSyncWorker | None = None
        self.graph_projection_decommission_service: GraphProjectionDecommissionService | None = None
        self.projection_lifecycle_service: ProjectionLifecycleService | None = None
        self.projection_rebuild_coordinator: ProjectionRebuildCoordinator | None = None
        self.projection_drift_auditor: ProjectionDriftAuditor | None = None
        self.shadow_graph_query_adapter: ShadowGraphQueryAdapter | None = None
        self.memory_resolution_engine: MemoryResolutionEngine | None = None
        self.memory_retriever: HybridMemoryRetriever | None = None
        self.entity_resolver: EntityResolver | None = None
        self.memory_extractor: MemoryExtractorPort | None = None
        self.memory_extraction_worker: MemoryExtractionWorker | None = None
        self.browser_manager: PlaywrightBrowserManager | None = None
        self.windows_companion_client: WindowsCompanionClient | None = None
        self.binding_repo: ChannelBindingRepository | None = None
        self.owner_bootstrap: OwnerBootstrapResult | None = None
        self.model_selector: ModelSelector | None = None
        self.model_adapter: ModelAdapterPort | None = None
        self.conversation_summary_worker: ConversationSummaryWorker | None = None
        self.agent_runtime: AgentRuntime | None = None
        self.delivery_service: DeliveryService | None = None
        self.local_chat_service: LocalChatService | None = None
        self.telegram_ingress: TelegramIngressService | None = None
        self.bot: Bot | None = None
        self.dispatcher: Dispatcher | None = None
        self.bot_info: dict[str, Any] | None = None
        self.noca_transport: NocaCommandTransport | None = None
        self.noca_protocol: NocaProtocolClient | None = None
        self.noca_store: PostgresNocaStore | None = None
        self.noca_privilege_monitor: NocaPrivilegeDriftMonitor | None = None
        self.noca_keyring: NocaGrantKeyring | None = None
        self.noca_authorizer: NocaAuthorizer | None = None
        self.noca_stop_recovery_worker: NocaEmergencyStopRecoveryWorker | None = None
        self.noca_stop_recovery_supervisor: NocaStopRecoverySupervisor | None = None
        self.noca_reconciler: NocaReconciler | None = None
        self.noca_queue_dispatcher: NocaQueueDispatcher | None = None
        self.noca_service: NocaService | None = None
        self.desktop_ownership_store: PostgresDesktopOwnershipStore | None = None
        self.noca_shutdown_fence: RuntimeShutdownFence | None = None
        self.last_noca_shutdown_state: NocaStopRecoveryState | None = None
        self.last_shutdown_unclean: bool = False

        self._started = False
        self._stop_event: asyncio.Event | None = None
        self._bg_tasks: list[asyncio.Task[None]] = []
        self._polling_task: asyncio.Task[None] | None = None
        self._worker_id = f"orbi-worker-{uuid4().hex[:8]}"
        self._memory_reconcile_lock = threading.Lock()
        self._memory_extraction_lock = threading.Lock()
        self._conversation_summary_lock = threading.Lock()
        self._noca_reconcile_lock = threading.Lock()

    @property
    def is_started(self) -> bool:
        """Return ``True`` while runtime container is initialized and running."""
        return self._started

    async def start(self) -> None:
        """Initialize pools, OpenFGA, checkpointer, registries, owner bootstrap, and workers."""
        hmac_secret_val = self.settings.approval_hmac_secret.get_secret_value().strip()
        if self.settings.allow_sensitive_tool_approvals and len(hmac_secret_val) < 16:
            raise RuntimeError(
                "Refusing to start Orbi with allow_sensitive_tool_approvals=True: "
                "ORBI_APPROVAL_HMAC_SECRET must be at least 16 non-whitespace characters"
            )
        if self._started:
            return
        self.last_noca_shutdown_state = None
        self.last_shutdown_unclean = False
        try:
            self.pools = DatabasePools(self.settings)
            await asyncio.to_thread(self.pools.open, wait=True, timeout=15.0)
            if not await asyncio.to_thread(self.pools.healthcheck):
                raise RuntimeError("PostgreSQL pool healthcheck failed during startup")

            self.checkpointer = OrbiPostgresCheckpointer(self.pools)
            await asyncio.to_thread(self.checkpointer.setup_once)

            self.audit_service = AuditService(self.pools)
            self.openfga_client = OpenFGAClient(
                self.settings.openfga_api_url,
                timeout_seconds=self.settings.openfga_timeout_seconds,
            )
            self.authz_service = AuthorizationService(
                self.pools,
                self.openfga_client,
                store_name=self.settings.openfga_store_name,
                audit_service=self.audit_service,
            )
            if not await asyncio.to_thread(self.authz_service.healthcheck):
                raise RuntimeError(
                    f"OpenFGA is not serving at {self.settings.openfga_api_url}"
                )
            await asyncio.to_thread(self.authz_service.bootstrap, actor="system:app_startup")

            self.tool_registry = ToolRegistry(self.pools, audit_service=self.audit_service)
            self.agent_registry = AgentRegistry(self.pools, audit_service=self.audit_service)
            self.discovery_service = ToolDiscoveryService(
                self.agent_registry,
                self.tool_registry,
                self.authz_service,
            )

            hmac_secret = self.settings.approval_hmac_secret.get_secret_value()
            self.task_store = PostgresTaskStateStore(
                self.pools, audit_service=self.audit_service
            )
            extraction_enabled = bool(
                self.settings.memory_tools_enabled and self.settings.memory_extraction_enabled
            )
            self.task_manager = TaskManager(
                self.pools,
                authz_service=self.authz_service,
                audit_service=self.audit_service,
                approval_hmac_secret=hmac_secret,
                lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                default_approval_ttl_seconds=self.settings.default_approval_ttl_seconds,
                emit_memory_extraction_events=extraction_enabled,
                emit_conversation_summary_events=bool(
                    self.settings.conversation_memory_enabled
                    and self.settings.conversation_summary_enabled
                ),
                conversation_summary_trigger_tokens=self.settings.conversation_summary_trigger_tokens,
                conversation_summary_trigger_turns=self.settings.conversation_summary_trigger_turns,
                conversation_summary_keep_recent_turns=self.settings.conversation_summary_keep_recent_turns,
            )
            self.gateway = ToolExecutionGateway(
                pools=self.pools,
                tool_registry=self.tool_registry,
                authz_service=self.authz_service,
                task_state=self.task_store,
                audit_service=self.audit_service,
                approval_hmac_secret=hmac_secret,
                allow_sensitive_tool_execution=self.settings.allow_sensitive_tool_approvals,
                max_verification_probes_per_task=self.settings.max_verification_probes_per_task,
                tool_output_max_string_chars=self.settings.tool_output_max_string_chars,
                tool_output_max_bytes=self.settings.tool_output_max_bytes,
            )

            if self.settings.memory_tools_enabled:
                if self._injected_embedding_adapter is not None:
                    self.embedding_adapter = self._injected_embedding_adapter
                else:
                    try:
                        self.embedding_adapter = build_embedding_adapter(self.settings)
                    except Exception as exc:
                        self.embedding_adapter = None
                        log_event(
                            _LOGGER,
                            logging.WARNING,
                            "memory.embedding_adapter.init_failed",
                            f"Proceeding without embedding adapter ({type(exc).__name__})",
                            module="APP",
                            metadata={
                                "embedding_provider": self.settings.embedding_provider,
                                "error_type": type(exc).__name__,
                            },
                        )
                self.memory_store = MemoryFoundationStore(
                    self.pools,
                    authz_service=self.authz_service,
                    audit_service=self.audit_service,
                    embedding_adapter=self.embedding_adapter,
                    derived_projection_adapters=self._injected_graph_projection_adapters,
                    openfga_acl_write_timeout_seconds=self.settings.openfga_acl_write_timeout_seconds,
                    projection_verify_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                    deletion_propagation_sla_seconds=self.settings.memory_deletion_propagation_sla_seconds,
                    deletion_projection_deferral_max_backoff_seconds=self.settings.memory_deletion_projection_deferral_max_backoff_seconds,
                    hygiene_batch_size=self.settings.memory_openfga_hygiene_batch_size,
                    hygiene_repair_quota=self.settings.memory_openfga_hygiene_repair_quota,
                    hygiene_fast_tier_hours=self.settings.memory_openfga_hygiene_fast_tier_hours,
                    hygiene_fast_interval_minutes=self.settings.memory_openfga_hygiene_fast_interval_minutes,
                    hygiene_steady_interval_hours=self.settings.memory_openfga_hygiene_steady_interval_hours,
                    outbox_terminal_retention_days=self.settings.memory_outbox_terminal_retention_days,
                )
                if self._injected_graph_projection_adapters:
                    self.graph_projection_worker = GraphProjectionSyncWorker(
                        self.pools,
                        store=self.memory_store,
                        adapters=self._injected_graph_projection_adapters,
                        audit_service=self.audit_service,
                        lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                        adapter_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                    )
                if self.settings.projection_global_operator_hmac_secret is not None:
                    global_secret_val = (
                        self.settings.projection_global_operator_hmac_secret.get_secret_value()
                    )
                    self.graph_projection_decommission_service = GraphProjectionDecommissionService(
                        self.pools,
                        authz_service=self.authz_service,
                        audit_service=self.audit_service,
                        adapters=self._injected_graph_projection_adapters,
                        hmac_secret=global_secret_val,
                        adapter_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                    )
                    self.projection_lifecycle_service = ProjectionLifecycleService(
                        self.pools,
                        authz_service=self.authz_service,
                        audit_service=self.audit_service,
                        adapters=self._injected_graph_projection_adapters,
                        hmac_secret=global_secret_val,
                        adapter_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                    )
                    if self.graph_projection_worker is not None:
                        self.projection_rebuild_coordinator = ProjectionRebuildCoordinator(
                            self.pools,
                            store=self.memory_store,
                            worker=self.graph_projection_worker,
                            authz_service=self.authz_service,
                            audit_service=self.audit_service,
                            adapters=self._injected_graph_projection_adapters,
                            hmac_secret=global_secret_val,
                            lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                            adapter_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                            barrier_timeout_seconds=self.settings.memory_graph_rebuild_barrier_timeout_seconds,
                            snapshot_batch_size=self.settings.memory_graph_rebuild_snapshot_batch_size,
                        )
                if self._injected_graph_projection_adapters:
                    self.projection_drift_auditor = ProjectionDriftAuditor(
                        self.pools,
                        store=self.memory_store,
                        audit_service=self.audit_service,
                        adapters=self._injected_graph_projection_adapters,
                        adapter_timeout_seconds=self.settings.memory_graph_projection_adapter_timeout_seconds,
                        tombstone_batch_size=self.settings.memory_graph_drift_tombstone_batch_size,
                        tenant_batch_size=self.settings.memory_graph_drift_tenant_batch_size,
                    )

                effective_graph_query_port = self.memory_store.graph_query_port
                if (
                    self.settings.memory_graph_shadow_read_enabled
                    and self.settings.memory_graph_shadow_read_projection_name
                    and self._injected_graph_projection_adapters
                ):
                    shadow_pname = self.settings.memory_graph_shadow_read_projection_name.strip()
                    shadow_adapter = self._injected_graph_projection_adapters.get(shadow_pname)
                    query_view_fn = getattr(shadow_adapter, "query_view", None)
                    if shadow_adapter is not None and callable(query_view_fn):
                        def _resolve_live_shadow_target() -> Any:
                            if self.pools is None:
                                return None
                            with self.pools.memory_connection() as conn:
                                trow = conn.execute(
                                    """
                                    SELECT status, serving_generation_id
                                    FROM orbi_memory.memory_projection_targets
                                    WHERE projection_name = %s
                                    """,
                                    (shadow_pname,),
                                ).fetchone()
                            if (
                                trow is None
                                or str(trow["status"]) not in ("SHADOW", "ACTIVE")
                                or trow.get("serving_generation_id") is None
                            ):
                                return None
                            sg = int(trow["serving_generation_id"])
                            return (
                                shadow_pname,
                                sg,
                                query_view_fn(projection_name=shadow_pname, generation_id=sg),
                            )

                        self.shadow_graph_query_adapter = ShadowGraphQueryAdapter(
                            primary=self.memory_store.graph_query_port,
                            shadow_resolver=_resolve_live_shadow_target,
                            pools=self.pools,
                            audit_service=self.audit_service,
                            enabled=True,
                            sample_rate=self.settings.memory_graph_shadow_read_sample_rate,
                            timeout_ms=self.settings.memory_graph_shadow_read_timeout_ms,
                        )
                        effective_graph_query_port = self.shadow_graph_query_adapter

                self.memory_resolution_engine = MemoryResolutionEngine(
                    self.pools,
                    store=self.memory_store,
                    authz_service=self.authz_service,
                    audit_service=self.audit_service,
                )
                self.memory_retriever = HybridMemoryRetriever.from_store(
                    self.pools,
                    store=self.memory_store,
                    embedding_adapter=self.embedding_adapter,
                    graph_query_port=effective_graph_query_port,
                    vector_min_cosine_similarity=self.settings.memory_vector_min_cosine_similarity,
                )

            if self.settings.browser_tools_enabled:
                self.browser_manager = self._injected_browser_manager or PlaywrightBrowserManager(
                    network_policy=BrowserNetworkPolicy(
                        allowed_domains=self.settings.browser_allowed_domains,
                    ),
                    headless=self.settings.browser_headless,
                    navigation_timeout_ms=self.settings.browser_navigation_timeout_ms,
                    action_timeout_ms=self.settings.browser_action_timeout_ms,
                    max_sessions_per_user=self.settings.browser_max_sessions_per_user,
                    session_idle_ttl_seconds=self.settings.browser_session_idle_ttl_seconds,
                    screenshot_dir=self.settings.browser_screenshot_dir,
                )

            self.desktop_ownership_store = PostgresDesktopOwnershipStore(self.pools)
            self.noca_shutdown_fence = RuntimeShutdownFence()

            if self.settings.windows_companion_enabled:
                if self._injected_windows_companion_client is not None:
                    self.windows_companion_client = self._injected_windows_companion_client
                else:
                    comp_secret = (
                        self.settings.windows_companion_secret.get_secret_value()
                        if self.settings.windows_companion_secret is not None
                        else ""
                    )
                    self.windows_companion_client = WindowsCompanionClient(
                        base_url=self.settings.windows_companion_url,
                        secret=comp_secret,
                        timeout_seconds=self.settings.windows_companion_timeout_seconds,
                    )
                if getattr(self.windows_companion_client, "desktop_ownership", None) is None and hasattr(
                    self.windows_companion_client, "configure_desktop_ownership"
                ):
                    comp_canonical_id = canonicalize_desktop_target_identity(
                        self.settings.windows_companion_desktop_id or self.settings.windows_companion_url
                    )
                    self.windows_companion_client.configure_desktop_ownership(
                        self.desktop_ownership_store,
                        canonical_desktop_id=comp_canonical_id,
                    )

            self.binding_repo = ChannelBindingRepository(self.pools)
            self.owner_bootstrap = await asyncio.to_thread(
                bootstrap_initial_owner,
                pools=self.pools,
                settings=self.settings,
                authz_service=self.authz_service,
                agent_registry=self.agent_registry,
                tool_registry=self.tool_registry,
                gateway=self.gateway,
                binding_repo=self.binding_repo,
                audit_service=self.audit_service,
                memory_retriever=self.memory_retriever,
                memory_resolution_engine=self.memory_resolution_engine,
                browser_manager=self.browser_manager,
                windows_companion_client=self.windows_companion_client,
                task_manager=self.task_manager,
            )

            self.model_selector = ModelSelector(self.settings)
            self.model_adapter = self._injected_model_adapter or self.model_selector.get_adapter()

            if (
                self.settings.conversation_memory_enabled
                and self.settings.conversation_summary_enabled
            ):
                summary_adapter = self._injected_summary_model_adapter or self.model_adapter
                self.conversation_summary_worker = ConversationSummaryWorker(
                    self.pools,
                    model_adapter=summary_adapter,
                    audit_service=self.audit_service,
                    trigger_tokens=self.settings.conversation_summary_trigger_tokens,
                    trigger_turns=self.settings.conversation_summary_trigger_turns,
                    keep_recent_turns=self.settings.conversation_summary_keep_recent_turns,
                    summary_max_tokens=self.settings.conversation_summary_max_tokens,
                    max_attempts=self.settings.conversation_summary_max_attempts,
                    lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                )

            if (
                extraction_enabled
                and self.memory_store is not None
                and self.memory_resolution_engine is not None
            ):
                self.entity_resolver = EntityResolver(
                    self.pools,
                    authz_filter=BranchAuthzFilter(
                        self.pools,
                        authz_service=self.authz_service,
                    ),
                    graph_fact_store=self.memory_store.graph_fact_store,
                )
                if self._injected_memory_extractor is not None:
                    self.memory_extractor = self._injected_memory_extractor
                else:
                    extraction_model_adapter: ModelAdapterPort | None = None
                    if self.settings.memory_extraction_mode == "model":
                        if self._injected_model_adapter is not None:
                            extraction_model_adapter = self._injected_model_adapter
                        else:
                            # Reuse existing ModelSelector/ModelAdapterPort with effective
                            # provider-level HTTP timeout <= memory_extraction_timeout_seconds
                            # and zero inner retries (durable worker handles backoff retries).
                            extraction_settings = self.settings.model_copy(
                                update={
                                    "model_timeout_seconds": min(
                                        self.settings.model_timeout_seconds,
                                        self.settings.memory_extraction_timeout_seconds,
                                    ),
                                    "model_max_retries": 0,
                                }
                            )
                            extraction_model_adapter = ModelSelector(
                                extraction_settings
                            ).get_adapter()
                    self.memory_extractor = build_memory_extractor(
                        self.settings,
                        model_adapter=extraction_model_adapter,
                    )
                self.memory_extraction_worker = MemoryExtractionWorker(
                    self.pools,
                    task_manager=self.task_manager,
                    extractor=self.memory_extractor,
                    entity_resolver=self.entity_resolver,
                    resolution_engine=self.memory_resolution_engine,
                    audit_service=self.audit_service,
                    max_snapshot_chars=self.settings.memory_extraction_max_snapshot_chars,
                    snapshot_ttl_seconds=self.settings.memory_extraction_snapshot_ttl_seconds,
                    max_attempts=self.settings.memory_extraction_max_attempts,
                    lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                    terminal_retention_days=self.settings.memory_extraction_terminal_retention_days,
                    sensitive_policy=self.settings.memory_extraction_sensitive_policy,
                )

            startup_memory_provider: StartupMemoryContextProvider | None = None
            if (
                self.settings.memory_tools_enabled
                and self.settings.memory_startup_context_enabled
                and (self.memory_store is not None or self.memory_retriever is not None)
            ):
                startup_memory_provider = StartupMemoryContextProvider(
                    memory_store=self.memory_store,
                    memory_retriever=self.memory_retriever,
                    budget=StartupMemoryBudget.from_settings(self.settings),
                    enabled=True,
                )

            self.agent_runtime = AgentRuntime(
                pools=self.pools,
                settings=self.settings,
                task_manager=self.task_manager,
                task_state=self.task_store,
                agent_registry=self.agent_registry,
                tool_registry=self.tool_registry,
                discovery_service=self.discovery_service,
                gateway=self.gateway,
                model_adapter=self.model_adapter,
                model_selector=None if self._injected_model_adapter is not None else self.model_selector,
                startup_memory_provider=startup_memory_provider,
                audit_service=self.audit_service,
                instance_id=self.settings.instance_id,
                checkpointer=self.checkpointer,
                allow_approval_interrupts=self.settings.allow_sensitive_tool_approvals,
            )

            tg_token = resolve_telegram_bot_token(self.settings)
            model_key = (
                self.settings.model_api_key.get_secret_value()
                if self.settings.model_api_key
                else None
            )
            cohere_key = resolve_cohere_api_key(self.settings)
            gemini_key = resolve_gemini_api_key(self.settings)
            webhook_secret = (
                self.settings.telegram_webhook_secret.get_secret_value()
                if self.settings.telegram_webhook_secret
                else None
            )
            global_op_secret = (
                self.settings.projection_global_operator_hmac_secret.get_secret_value()
                if self.settings.projection_global_operator_hmac_secret
                else None
            )
            local_api_token = (
                self.settings.local_api_token.get_secret_value()
                if self.settings.local_api_token
                else None
            )
            windows_companion_secret = (
                self.settings.windows_companion_secret.get_secret_value()
                if self.settings.windows_companion_secret
                else None
            )
            noca_grant_secret = (
                self.settings.noca_grant_hmac_master_secret.get_secret_value()
                if self.settings.noca_grant_hmac_master_secret
                else None
            )
            noca_grant_prev_secret = (
                self.settings.noca_grant_previous_hmac_master_secret.get_secret_value()
                if self.settings.noca_grant_previous_hmac_master_secret
                else None
            )
            extra_secrets = tuple(
                dict.fromkeys(
                    s
                    for s in (
                        tg_token,
                        model_key,
                        cohere_key,
                        gemini_key,
                        webhook_secret,
                        hmac_secret,
                        global_op_secret,
                        local_api_token,
                        windows_companion_secret,
                        noca_grant_secret,
                        noca_grant_prev_secret,
                    )
                    if s
                )
            )
            register_log_secrets(extra_secrets)

            self.delivery_service = DeliveryService(
                self.pools,
                task_manager=self.task_manager,
                audit_service=self.audit_service,
                max_attempts=self.settings.delivery_max_attempts,
                extra_secrets=extra_secrets,
            )
            self.delivery_service.register_sender(LocalChannelSender())
            active_channel_sender: ChannelSenderPort | None = self._injected_channel_sender
            if active_channel_sender is not None:
                self.delivery_service.register_sender(active_channel_sender)

            self.local_chat_service = LocalChatService(
                self.pools,
                owner=self.owner_bootstrap,
                authz_service=self.authz_service,
                task_manager=self.task_manager,
                delivery_service=self.delivery_service,
                audit_service=self.audit_service,
                instance_id=self.settings.instance_id,
                memory_tools_enabled=self.settings.memory_tools_enabled,
                memory_curation_enabled=bool(
                    self.settings.memory_tools_enabled and self.settings.memory_curation_enabled
                ),
                conversation_memory_enabled=self.settings.conversation_memory_enabled,
                browser_tools_enabled=bool(
                    self.settings.browser_tools_enabled and self.browser_manager is not None
                ),
                windows_companion_enabled=bool(
                    self.settings.windows_companion_enabled
                    and self.windows_companion_client is not None
                ),
            )

            self.telegram_ingress = TelegramIngressService(
                self.pools,
                binding_repo=self.binding_repo,
                authz_service=self.authz_service,
                task_manager=self.task_manager,
                audit_service=self.audit_service,
                default_agent_id=self.settings.default_agent_id,
                instance_id=self.settings.instance_id,
                memory_tools_enabled=self.settings.memory_tools_enabled,
                memory_curation_enabled=bool(
                    self.settings.memory_tools_enabled and self.settings.memory_curation_enabled
                ),
                conversation_memory_enabled=self.settings.conversation_memory_enabled,
                browser_tools_enabled=bool(
                    self.settings.browser_tools_enabled and self.browser_manager is not None
                ),
                windows_companion_enabled=bool(
                    self.settings.windows_companion_enabled
                    and self.windows_companion_client is not None
                ),
                delivery_service=self.delivery_service,
                channel_sender=active_channel_sender,
            )

            if self.settings.telegram_enabled:
                if not tg_token:
                    raise RuntimeError(
                        "telegram_enabled=True requires ORBI_TELEGRAM_BOT_TOKEN"
                    )
                self.bot = Bot(token=tg_token)
                self.bot_info = await validate_telegram_bot(self.bot)
                if self._injected_channel_sender is None:
                    tg_sender = AiogramTelegramSender(
                        self.bot,
                        bot_token=tg_token,
                        loop=asyncio.get_running_loop(),
                    )
                    self.delivery_service.register_sender(tg_sender)
                    self.telegram_ingress.set_channel_sender(tg_sender)
                self.dispatcher = build_aiogram_dispatcher(self.telegram_ingress)

            # MOD-19 NOCA Three-Plane Initialization (v7.2 §3):
            # Plane 1 (management/reads) and Plane 2 (emergency stop recovery + F-02 drift audit)
            # ALWAYS start regardless of enable_background_workers or noca_enabled.
            # Live new-task execution remains hard-disabled in Phase 2 (allow_live_execution=False).
            if self._injected_noca_transport is not None:
                self.noca_transport = self._injected_noca_transport
                noca_emergency_transport_live = True
                noca_required_source = self._injected_noca_transport.transport_source
            else:
                self.noca_transport = SubprocessNocaTransport(
                    allow_live_execution=False,
                    allow_emergency_control=self.settings.noca_emergency_control_enabled,
                    wsl_distro=self.settings.noca_wsl_distro,
                )
                noca_emergency_transport_live = bool(self.settings.noca_emergency_control_enabled)
                noca_required_source = TransportSource.SUBPROCESS_NOCA_CLI

            self.noca_protocol = NocaProtocolClient(
                self.noca_transport,
                cli_binary=self.settings.noca_cli_binary,
                default_timeout_seconds=self.settings.noca_command_timeout_seconds,
            )
            self.noca_store = PostgresNocaStore(self.pools)
            self.noca_privilege_monitor = NocaPrivilegeDriftMonitor(
                self.pools,
                enforce=self.settings.noca_enforce_least_privilege_db_role,
                interval_seconds=self.settings.noca_privilege_audit_interval_seconds,
                audit_service=self.audit_service,
                shutdown_fence=self.noca_shutdown_fence,
            )
            self.noca_keyring = (
                NocaGrantKeyring.from_settings(self.settings)
                if self.settings.noca_grant_hmac_master_secret is not None
                else None
            )
            self.noca_authorizer = NocaAuthorizer(
                identity_lookup=PostgresNocaIdentityLookup(self.pools),
                authz_service=self.authz_service,
                keyring=self.noca_keyring,
                audit_service=self.audit_service,
            )
            noca_ext_cli_mode = NocaExternalCliMode(self.settings.noca_external_cli_mode)
            self.noca_stop_recovery_worker = NocaEmergencyStopRecoveryWorker(
                store=self.noca_store,
                protocol=self.noca_protocol,
                batch_size=self.settings.noca_reconcile_batch_size,
                lease_ttl_seconds=float(self.settings.noca_reconcile_lease_ttl_seconds),
                stop_command_timeout_seconds=self.settings.noca_stop_command_timeout_seconds,
                reconcile_command_timeout_seconds=self.settings.noca_reconcile_command_timeout_seconds,
                observation_ttl_seconds=self.settings.noca_observation_ttl_seconds,
                grace_seconds=self.settings.noca_launch_visibility_grace_seconds,
                required_transport_source=noca_required_source,
                desktop_ownership=self.desktop_ownership_store,
                shutdown_fence=self.noca_shutdown_fence,
            )
            self.noca_stop_recovery_supervisor = NocaStopRecoverySupervisor(
                worker=self.noca_stop_recovery_worker,
                poll_interval_seconds=self.settings.noca_stop_recovery_interval_seconds,
                max_restarts=self.settings.noca_stop_recovery_max_restarts,
                shutdown_join_timeout_seconds=self.settings.noca_stop_recovery_shutdown_join_timeout_seconds,
                audit_service=self.audit_service,
                shutdown_fence=self.noca_shutdown_fence,
            )
            self.noca_reconciler = NocaReconciler(
                store=self.noca_store,
                protocol=self.noca_protocol,
                enabled=bool(self.settings.noca_enabled and self.settings.noca_reconcile_enabled),
                privilege_monitor=self.noca_privilege_monitor,
                batch_size=self.settings.noca_reconcile_batch_size,
                lease_ttl_seconds=float(self.settings.noca_reconcile_lease_ttl_seconds),
                reconcile_command_timeout_seconds=self.settings.noca_reconcile_command_timeout_seconds,
                observation_ttl_seconds=self.settings.noca_observation_ttl_seconds,
                grace_seconds=self.settings.noca_launch_visibility_grace_seconds,
                max_lookup_failures=self.settings.noca_max_lookup_failures,
                required_transport_source=noca_required_source,
                shutdown_fence=self.noca_shutdown_fence,
            )
            self.noca_queue_dispatcher = NocaQueueDispatcher(
                store=self.noca_store,
                protocol=self.noca_protocol,
                enabled=bool(self.settings.noca_enabled),
                allow_live_execution=False,
                privilege_monitor=self.noca_privilege_monitor,
                batch_size=self.settings.noca_dispatch_batch_size,
                lease_ttl_seconds=float(self.settings.noca_reconcile_lease_ttl_seconds),
                launch_command_timeout_seconds=self.settings.noca_command_timeout_seconds,
                reconcile_command_timeout_seconds=self.settings.noca_reconcile_command_timeout_seconds,
                observation_ttl_seconds=self.settings.noca_observation_ttl_seconds,
                required_transport_source=noca_required_source,
                desktop_ownership=self.desktop_ownership_store,
                external_cli_mode=noca_ext_cli_mode,
                shutdown_fence=self.noca_shutdown_fence,
            )
            self.noca_service = NocaService(
                store=self.noca_store,
                authorizer=self.noca_authorizer,
                stop_supervisor=self.noca_stop_recovery_supervisor,
                reconciler=self.noca_reconciler,
                dispatcher=self.noca_queue_dispatcher,
                privilege_monitor=self.noca_privilege_monitor,
                audit_service=self.audit_service,
                noca_enabled=self.settings.noca_enabled,
                emergency_stop_transport_live=noca_emergency_transport_live,
                enforce_least_privilege_db_role=self.settings.noca_enforce_least_privilege_db_role,
                lease_ttl_seconds=float(self.settings.noca_reconcile_lease_ttl_seconds),
                desktop_ownership=self.desktop_ownership_store,
                approval_hmac_secret=hmac_secret,
                external_cli_mode=noca_ext_cli_mode,
                shutdown_fence=self.noca_shutdown_fence,
            )
            await self.noca_service.start_plane2()

            if self.settings.enable_background_workers:
                self._stop_event = asyncio.Event()
                self._bg_tasks = [
                    asyncio.create_task(self._worker_loop(), name="orbi-task-worker"),
                    asyncio.create_task(self._delivery_loop(), name="orbi-delivery-worker"),
                    asyncio.create_task(self._reconcile_loop(), name="orbi-reconciler"),
                ]
                if (
                    self.settings.telegram_enabled
                    and self.settings.telegram_mode == "polling"
                    and self.bot is not None
                    and self.dispatcher is not None
                ):
                    self._polling_task = asyncio.create_task(
                        self._run_telegram_polling(),
                        name="orbi-telegram-polling",
                    )

            if (
                self.settings.windows_companion_enabled
                and self.windows_companion_client is not None
            ):
                if not self.settings.allow_sensitive_tool_approvals:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "windows_companion.approvals_disabled",
                        (
                            "Windows Companion is enabled but ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS "
                            "is false; sensitive desktop writes (launch_app, set_control_value, "
                            "click_control, etc.) will be blocked until approvals are enabled"
                        ),
                        module="APP",
                        metadata={
                            "windows_companion_url": self.settings.windows_companion_url,
                        },
                    )
                if self._injected_windows_companion_client is None:
                    try:
                        await asyncio.to_thread(self.windows_companion_client.healthz)
                    except Exception as exc:
                        log_event(
                            _LOGGER,
                            logging.WARNING,
                            "windows_companion.unreachable_at_startup",
                            (
                                f"Windows Companion is enabled but unreachable at "
                                f"{self.settings.windows_companion_url} ({type(exc).__name__}); "
                                "start standalone `orbi-companion` before invoking desktop.* tools"
                            ),
                            module="APP",
                            metadata={
                                "windows_companion_url": self.settings.windows_companion_url,
                                "error_type": type(exc).__name__,
                            },
                        )

            self._started = True
            start_corr_id = uuid4()
            await asyncio.to_thread(
                self.audit_service.record_event,
                correlation_id=start_corr_id,
                tenant_id=self.owner_bootstrap.tenant_id,
                event_type="app.started",
                actor="system:app_lifecycle",
                outcome=AuditOutcome.SUCCESS,
                details={
                    "instance_id": self.settings.instance_id,
                    "telegram_enabled": self.settings.telegram_enabled,
                    "telegram_mode": self.settings.telegram_mode,
                    "model_provider": self.settings.model_provider,
                    "allow_sensitive_tool_approvals": self.settings.allow_sensitive_tool_approvals,
                    "browser_tools_enabled": bool(
                        self.settings.browser_tools_enabled and self.browser_manager is not None
                    ),
                    "windows_companion_enabled": bool(
                        self.settings.windows_companion_enabled
                        and self.windows_companion_client is not None
                    ),
                    "memory_tools_enabled": self.settings.memory_tools_enabled,
                    "memory_curation_enabled": bool(
                        self.settings.memory_tools_enabled and self.settings.memory_curation_enabled
                    ),
                    "memory_extraction_enabled": extraction_enabled,
                    "conversation_memory_enabled": self.settings.conversation_memory_enabled,
                    "noca_enabled": self.settings.noca_enabled,
                    "noca_emergency_control_enabled": self.settings.noca_emergency_control_enabled,
                    "noca_enforce_least_privilege_db_role": self.settings.noca_enforce_least_privilege_db_role,
                },
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "app.started",
                "Orbi v0.1 runtime started",
                module="APP",
                correlation_id=start_corr_id,
                metadata={
                    "instance_id": self.settings.instance_id,
                    "telegram_enabled": self.settings.telegram_enabled,
                    "telegram_mode": self.settings.telegram_mode,
                    "model_provider": self.settings.model_provider,
                    "model_name": self.settings.model_name,
                    "allow_sensitive_tool_approvals": self.settings.allow_sensitive_tool_approvals,
                    "browser_tools_enabled": bool(
                        self.settings.browser_tools_enabled and self.browser_manager is not None
                    ),
                    "windows_companion_enabled": bool(
                        self.settings.windows_companion_enabled
                        and self.windows_companion_client is not None
                    ),
                    "memory_tools_enabled": self.settings.memory_tools_enabled,
                    "memory_curation_enabled": bool(
                        self.settings.memory_tools_enabled and self.settings.memory_curation_enabled
                    ),
                    "memory_extraction_enabled": extraction_enabled,
                    "conversation_memory_enabled": self.settings.conversation_memory_enabled,
                    "memory_extraction_mode": (
                        self.settings.memory_extraction_mode if extraction_enabled else None
                    ),
                    "embedding_provider": (
                        self.settings.embedding_provider
                        if self.settings.memory_tools_enabled
                        else None
                    ),
                    "prompt_version": self.agent_runtime.core_prompt.version,
                    "prompt_content_hash": self.agent_runtime.core_prompt.content_hash,
                    "background_workers": self.settings.enable_background_workers,
                },
            )
        except BaseException:
            await self.stop()
            raise

    async def stop(self) -> None:
        """Gracefully shut down background workers, Telegram sessions, OpenFGA client, and DB pools."""
        if self._stop_event is not None:
            self._stop_event.set()

        if self.dispatcher is not None and self._polling_task is not None and not self._polling_task.done():
            try:
                await self.dispatcher.stop_polling()
            except Exception:
                _LOGGER.debug("Ignoring stop_polling error during shutdown", exc_info=True)

        tasks_to_cancel = list(self._bg_tasks)
        if self._polling_task is not None:
            tasks_to_cancel.append(self._polling_task)
        for task in tasks_to_cancel:
            if not task.done():
                task.cancel()
        if tasks_to_cancel:
            await asyncio.gather(*tasks_to_cancel, return_exceptions=True)

        self._bg_tasks = []
        self._polling_task = None

        # Stop MOD-19 Plane 2 supervisor and F-02 drift monitor BEFORE closing DB pools (§3.2)
        noca_shutdown_state: NocaStopRecoveryState | None = None
        noca_unclean = False
        if self.noca_service is not None:
            try:
                await self.noca_service.stop_plane2()
            except Exception:
                noca_unclean = True
                _LOGGER.debug("Ignoring NocaService Plane 2 shutdown error", exc_info=True)
            if self.noca_stop_recovery_supervisor is not None:
                noca_shutdown_state = getattr(self.noca_stop_recovery_supervisor, "state", None)
            noca_unclean = noca_unclean or bool(getattr(self.noca_service, "unclean_shutdown", False))
        else:
            if self.noca_stop_recovery_supervisor is not None:
                try:
                    await self.noca_stop_recovery_supervisor.stop()
                except Exception:
                    noca_unclean = True
                    _LOGGER.debug("Ignoring NocaStopRecoverySupervisor stop error", exc_info=True)
                noca_shutdown_state = getattr(self.noca_stop_recovery_supervisor, "state", None)
                if noca_shutdown_state == NocaStopRecoveryState.STOPPED_UNCLEAN:
                    noca_unclean = True
            if self.noca_privilege_monitor is not None:
                try:
                    await self.noca_privilege_monitor.stop()
                except Exception:
                    noca_unclean = True
                    _LOGGER.debug("Ignoring NocaPrivilegeDriftMonitor stop error", exc_info=True)
                if getattr(self.noca_privilege_monitor, "unclean_shutdown", False):
                    noca_unclean = True
        self.last_noca_shutdown_state = noca_shutdown_state
        self.last_shutdown_unclean = noca_unclean

        # Invalidate shutdown fence BEFORE closing DB pools so any late-waking orphaned
        # thread immediately skips pool/audit/desktop-ownership access (P3-0B).
        if self.noca_shutdown_fence is not None:
            self.noca_shutdown_fence.invalidate(
                reason="unclean_shutdown" if noca_unclean else "clean_shutdown"
            )

        if self.bot is not None:
            try:
                await self.bot.session.close()
            except Exception:
                _LOGGER.debug("Ignoring Bot session close error during shutdown", exc_info=True)
            self.bot = None

        if self.memory_extractor is not None:
            close_ext_fn = getattr(self.memory_extractor, "close", None)
            if callable(close_ext_fn):
                try:
                    await asyncio.to_thread(close_ext_fn)
                except Exception:
                    _LOGGER.debug("Ignoring MemoryExtractor close error", exc_info=True)
            self.memory_extractor = None
        self.memory_extraction_worker = None
        self.entity_resolver = None

        if self.shadow_graph_query_adapter is not None:
            try:
                self.shadow_graph_query_adapter.close()
            except Exception:
                _LOGGER.debug("Ignoring ShadowGraphQueryAdapter close error", exc_info=True)
            self.shadow_graph_query_adapter = None
        self.projection_lifecycle_service = None
        self.projection_rebuild_coordinator = None
        self.projection_drift_auditor = None

        if self.embedding_adapter is not None:
            close_fn = getattr(self.embedding_adapter, "close", None)
            if callable(close_fn):
                try:
                    await asyncio.to_thread(close_fn)
                except Exception:
                    _LOGGER.debug("Ignoring EmbeddingAdapter close error", exc_info=True)
            self.embedding_adapter = None
        if self.browser_manager is not None:
            try:
                await asyncio.to_thread(self.browser_manager.close_all)
            except Exception:
                _LOGGER.debug("Ignoring PlaywrightBrowserManager close error", exc_info=True)
            self.browser_manager = None

        self.local_chat_service = None
        self.memory_retriever = None
        self.memory_resolution_engine = None
        self.memory_store = None
        self.noca_service = None
        self.noca_queue_dispatcher = None
        self.noca_reconciler = None
        self.noca_stop_recovery_supervisor = None
        self.noca_stop_recovery_worker = None
        self.noca_authorizer = None
        self.noca_keyring = None
        self.noca_privilege_monitor = None
        self.noca_store = None
        self.noca_protocol = None
        self.noca_transport = None
        self.desktop_ownership_store = None

        if self.openfga_client is not None:
            try:
                await asyncio.to_thread(self.openfga_client.close)
            except Exception:
                _LOGGER.debug("Ignoring OpenFGAClient close error", exc_info=True)
            self.openfga_client = None

        if self.pools is not None:
            try:
                await asyncio.to_thread(self.pools.close, timeout=5.0)
            except Exception:
                _LOGGER.debug("Ignoring DatabasePools close error", exc_info=True)
            self.pools = None

        self._started = False
        log_event(
            _LOGGER,
            logging.WARNING if self.last_shutdown_unclean else logging.INFO,
            "app.stopped_unclean" if self.last_shutdown_unclean else "app.stopped",
            (
                "Orbi v0.1 runtime stopped uncleanly (unresponsive MOD-19 thread exceeded shutdown bound)"
                if self.last_shutdown_unclean
                else "Orbi v0.1 runtime stopped"
            ),
            module="APP",
            metadata={
                "instance_id": self.settings.instance_id,
                "unclean_shutdown": self.last_shutdown_unclean,
                "noca_stop_recovery_state": (
                    self.last_noca_shutdown_state.value
                    if self.last_noca_shutdown_state is not None
                    else None
                ),
            },
        )

    def reconcile_memory_once(self, *, batch_size: int = 10) -> dict[str, Any]:
        """Run one bounded, non-overlapping pass of ACL, embedding, and deletion reconciliation.

        Each reconciler fails independently: errors are logged without memory content or
        embeddings and retried on subsequent passes without blocking task execution or ingress.
        """
        if self.memory_store is None:
            return {"enabled": False}
        if not self._memory_reconcile_lock.acquire(blocking=False):
            return {"enabled": True, "skipped_busy": True}
        try:
            summary: dict[str, Any] = {
                "enabled": True,
                "skipped_busy": False,
                "acl": None,
                "embeddings": None,
                "deletions": None,
                "clarifications": None,
                "clarification_dispatch": None,
                "openfga_hygiene": None,
                "outbox_pruner": None,
                "errors": [],
            }
            # 1. ACL outbox reconciliation (independent failure boundary).
            try:
                summary["acl"] = self.memory_store.reconcile_pending_acl_sync(
                    worker_id=f"{self._worker_id}-acl",
                    batch_size=batch_size,
                    lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                )
            except Exception as exc:
                summary["errors"].append(f"acl:{type(exc).__name__}")
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.reconcile.acl_failed",
                    f"Memory ACL reconciliation failed ({type(exc).__name__}); will retry",
                    module="APP",
                    metadata={
                        "worker_id": self._worker_id,
                        "error_type": type(exc).__name__,
                    },
                )

            # 2. Embedding outbox reconciliation (independent failure boundary).
            if self.embedding_adapter is not None:
                try:
                    emb = self.memory_store.reconcile_pending_embeddings(
                        embedding_adapter=self.embedding_adapter,
                        worker_id=f"{self._worker_id}-emb",
                        batch_size=batch_size,
                        lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                    )
                    summary["embeddings"] = {
                        "claimed": emb.claimed,
                        "indexed": emb.indexed,
                        "skipped_stale_or_deleted": emb.skipped_stale_or_deleted,
                        "failed": emb.failed,
                        "dead_lettered": emb.dead_lettered,
                        "cancelled": emb.cancelled,
                        "swept_cancelled": emb.swept_cancelled,
                        "swept_dead_lettered": emb.swept_dead_lettered,
                    }
                except Exception as exc:
                    summary["errors"].append(f"embeddings:{type(exc).__name__}")
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.embeddings_failed",
                        f"Memory embedding reconciliation failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={
                            "worker_id": self._worker_id,
                            "embedding_provider": self.settings.embedding_provider,
                            "error_type": type(exc).__name__,
                        },
                    )

            # 2b. Derived graph projection sync & deletion receipt reconciliation (independent failure boundary).
            if self.graph_projection_worker is not None:
                try:
                    gp = self.graph_projection_worker.reconcile_once(
                        worker_id=f"{self._worker_id}-gproj",
                        batch_size=min(
                            batch_size, self.settings.memory_graph_projection_batch_size
                        ),
                        lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                        receipt_batch_size=self.settings.memory_graph_projection_receipt_batch_size,
                    )
                    summary["graph_projections"] = {
                        "claimed": gp.claimed,
                        "processed": gp.processed,
                        "stale_rejected": gp.stale_rejected,
                        "cancelled_draining_or_deleted": gp.cancelled_draining_or_deleted,
                        "retried": gp.retried,
                        "dead_lettered": gp.dead_lettered,
                        "stale_lease": gp.stale_lease,
                        "swept_cancelled": gp.swept_cancelled,
                        "swept_dead_lettered": gp.swept_dead_lettered,
                        "receipts_verified_absent": gp.receipts_verified_absent,
                        "receipts_blocked_dead_lettered": gp.receipts_blocked_dead_lettered,
                        "receipts_pending": gp.receipts_pending,
                    }
                except Exception as exc:
                    summary["errors"].append(f"graph_projections:{type(exc).__name__}")
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.graph_projections_failed",
                        f"Derived graph projection reconciliation failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={
                            "worker_id": self._worker_id,
                            "error_type": type(exc).__name__,
                        },
                    )

            # 2c. Optional bounded derived graph projection drift auditing (independent failure boundary).
            if (
                self.settings.memory_graph_drift_audit_enabled
                and self.projection_drift_auditor is not None
            ):
                try:
                    drift_reports = self.projection_drift_auditor.audit_all_serving_targets()
                    summary["graph_projection_drift"] = [
                        {
                            "projection_name": r.projection_name,
                            "generation_id": r.generation_id,
                            "classification": r.classification,
                            "total_drift_count": r.total_drift_count,
                            "graph_delete_repairs_enqueued": r.graph_delete_repairs_enqueued,
                        }
                        for r in drift_reports
                    ]
                except Exception as exc:
                    summary["errors"].append(f"graph_projection_drift:{type(exc).__name__}")
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.graph_projection_drift_failed",
                        f"Derived graph projection drift audit failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={
                            "worker_id": self._worker_id,
                            "error_type": type(exc).__name__,
                        },
                    )

            # 3. Pending memory deletion reconciliation (independent failure boundary).
            try:
                dels = self.memory_store.reconcile_pending_deletions(
                    worker_id=f"{self._worker_id}-del",
                    batch_size=batch_size,
                    lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                )
                summary["deletions"] = {
                    "advanced_from_requested": dels.advanced_from_requested,
                    "claimed": dels.claimed,
                    "completed": dels.completed,
                    "retried": dels.retried,
                    "failed_reconciliation": dels.failed_reconciliation,
                    "deferred_for_active_acl": dels.deferred_for_active_acl,
                    "swept_cancelled": dels.swept_cancelled,
                    "swept_dead_lettered": dels.swept_dead_lettered,
                }
            except Exception as exc:
                summary["errors"].append(f"deletions:{type(exc).__name__}")
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.reconcile.deletions_failed",
                    f"Memory deletion reconciliation failed ({type(exc).__name__}); will retry",
                    module="APP",
                    metadata={
                        "worker_id": self._worker_id,
                        "error_type": type(exc).__name__,
                    },
                )

            # 4. Memory clarification decision reconciliation (independent failure boundary).
            if self.memory_resolution_engine is not None and self.task_manager is not None:
                try:
                    summary["clarifications"] = (
                        self.memory_resolution_engine.reconcile_pending_clarification_decisions(
                            task_manager=self.task_manager,
                            worker_id=f"{self._worker_id}-clar",
                            batch_size=batch_size,
                        )
                    )
                except Exception as exc:
                    summary["errors"].append(f"clarifications:{type(exc).__name__}")
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.clarifications_failed",
                        f"Memory clarification reconciliation failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={
                            "worker_id": self._worker_id,
                            "error_type": type(exc).__name__,
                        },
                    )

                # 5. Bounded async standalone clarification prompt dispatch (independent failure boundary).
                try:
                    summary["clarification_dispatch"] = (
                        self.memory_resolution_engine.dispatch_pending_clarification_prompts(
                            task_manager=self.task_manager,
                            ttl_seconds=self.settings.memory_clarification_ttl_seconds,
                            max_open_per_user=self.settings.memory_clarification_max_open_per_user,
                            batch_size=batch_size,
                        )
                    )
                except Exception as exc:
                    summary["errors"].append(f"clarification_dispatch:{type(exc).__name__}")
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.clarification_dispatch_failed",
                        f"Memory clarification prompt dispatch failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={
                            "worker_id": self._worker_id,
                            "error_type": type(exc).__name__,
                        },
                    )

            # 6. Fair recurring OpenFGA tombstone hygiene (independent failure boundary).
            try:
                hyg = self.memory_store.reconcile_openfga_tombstone_hygiene(
                    actor=f"system:{self._worker_id}-hygiene",
                )
                summary["openfga_hygiene"] = {
                    "checked": hyg.checked,
                    "repair_checked": hyg.repair_checked,
                    "ordinary_checked": hyg.ordinary_checked,
                    "late_tuples_repaired": hyg.late_tuples_repaired,
                    "repair_failures": hyg.repair_failures,
                    "repair_pending_remaining": hyg.repair_pending_remaining,
                }
            except Exception as exc:
                summary["errors"].append(f"openfga_hygiene:{type(exc).__name__}")
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.reconcile.openfga_hygiene_failed",
                    f"Memory OpenFGA tombstone hygiene failed ({type(exc).__name__}); will retry",
                    module="APP",
                    metadata={
                        "worker_id": self._worker_id,
                        "error_type": type(exc).__name__,
                    },
                )

            # 7. Guarded terminal outbox retention pruning (independent failure boundary).
            try:
                pruned = self.memory_store.prune_terminal_outbox_events()
                summary["outbox_pruner"] = {
                    "pruned": pruned.pruned,
                    "retention_days": pruned.retention_days,
                }
            except Exception as exc:
                summary["errors"].append(f"outbox_pruner:{type(exc).__name__}")
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.reconcile.outbox_pruner_failed",
                    f"Memory outbox retention pruning failed ({type(exc).__name__}); will retry",
                    module="APP",
                    metadata={
                        "worker_id": self._worker_id,
                        "error_type": type(exc).__name__,
                    },
                )

            return summary
        finally:
            self._memory_reconcile_lock.release()

    def reconcile_memory_extraction_once(self, *, batch_size: int = 5) -> dict[str, Any]:
        """Run one bounded, non-overlapping pass of post-turn memory extraction & snapshot cleanup."""
        if self.memory_extraction_worker is None:
            return {"enabled": False}
        if not self._memory_extraction_lock.acquire(blocking=False):
            return {"enabled": True, "skipped_busy": True}
        try:
            summary = self.memory_extraction_worker.reconcile_once(
                worker_id=f"{self._worker_id}-extract",
                batch_size=batch_size,
            )
            return {
                "enabled": True,
                "skipped_busy": False,
                "outbox_drained": summary.outbox_drained,
                "jobs_created": summary.jobs_created,
                "jobs_skipped_at_enqueue": summary.jobs_skipped_at_enqueue,
                "jobs_claimed": summary.jobs_claimed,
                "jobs_completed": summary.jobs_completed,
                "jobs_skipped": summary.jobs_skipped,
                "jobs_retried": summary.jobs_retried,
                "jobs_expired": summary.jobs_expired,
                "jobs_dead_lettered": summary.jobs_dead_lettered,
                "stale_leases_reclaimed": summary.stale_leases_reclaimed,
                "terminal_rows_pruned": summary.terminal_rows_pruned,
                "candidates_committed": summary.candidates_committed,
                "candidates_clarification": summary.candidates_clarification,
                "candidates_skipped_sensitive": summary.candidates_skipped_sensitive,
            }
        finally:
            self._memory_extraction_lock.release()

    def reconcile_conversation_summaries_once(self, *, batch_size: int = 5) -> dict[str, Any]:
        """Run one bounded, non-overlapping pass of Stage B rolling conversation summarization."""
        if self.conversation_summary_worker is None:
            return {"enabled": False}
        if not self._conversation_summary_lock.acquire(blocking=False):
            return {"enabled": True, "skipped_busy": True}
        try:
            summary = self.conversation_summary_worker.reconcile_once(
                worker_id=f"{self._worker_id}-convsum",
                batch_size=batch_size,
            )
            return {
                "enabled": True,
                "skipped_busy": False,
                "reclaimed_leases": summary.reclaimed_leases,
                "lease_dead_lettered": summary.lease_dead_lettered,
                "outbox_drained": summary.outbox_drained,
                "jobs_enqueued": summary.jobs_enqueued,
                "jobs_processed": summary.jobs_processed,
                "jobs_completed": summary.jobs_completed,
                "jobs_superseded": summary.jobs_superseded,
                "jobs_retried": summary.jobs_retried,
                "jobs_dead_lettered": summary.jobs_dead_lettered,
                "stale_lease_rejected": summary.stale_lease_rejected,
            }
        finally:
            self._conversation_summary_lock.release()

    def process_once(self, *, max_deliveries: int = 20) -> dict[str, int]:
        """Run one synchronous pass of reconcile + worker turn + single delivery pass."""
        if not self._started or self.task_manager is None or self.agent_runtime is None or self.delivery_service is None:
            raise RuntimeError("OrbiRuntimeContainer is not started")

        reconcile = self.task_manager.reconcile_stale_state()
        if self.memory_store is not None:
            try:
                self.reconcile_memory_once()
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.reconcile.pass_failed",
                    f"Memory reconcile pass failed ({type(exc).__name__}); continuing task processing",
                    module="APP",
                    metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                )
        executed = 0
        while True:
            outcome = self.agent_runtime.poll_and_run_once(
                worker_id=self._worker_id,
                lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
            )
            if outcome is None:
                break
            executed += 1

        delivered = 0
        seen_outbox_events: set[UUID] = set()
        for _ in range(max_deliveries):
            receipt = self.delivery_service.deliver_next_pending(worker_id=f"{self._worker_id}-deliv")
            if receipt is None:
                break
            delivered += 1
            if receipt.outbox_event_id in seen_outbox_events:
                break
            seen_outbox_events.add(receipt.outbox_event_id)
            if receipt.status == DeliveryStatus.PENDING:
                # Yield before retrying an event that was just released back to PENDING
                break

        if self.memory_extraction_worker is not None:
            try:
                self.reconcile_memory_extraction_once()
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.extraction.pass_failed",
                    f"Memory extraction pass failed ({type(exc).__name__}); continuing",
                    module="APP",
                    metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                )

        return {
            "tasks_executed": executed,
            "deliveries_processed": delivered,
            "expired_tasks": reconcile.expired_tasks,
            "released_leases": reconcile.released_stale_task_leases,
        }

    def check_readiness(self) -> dict[str, Any]:
        """Inspect health of Postgres, checkpointer tables, OpenFGA, and workers cleanly."""
        pg_ok = bool(self.pools is not None and self.pools.healthcheck())
        ckpt_ok = False
        if pg_ok and self.pools is not None:
            try:
                with self.pools.checkpoint_connection() as conn:
                    row = conn.execute(
                        "SELECT to_regclass('langgraph_checkpoints.checkpoints') AS tbl"
                    ).fetchone()
                    ckpt_ok = row is not None and row["tbl"] is not None
            except Exception:
                ckpt_ok = False

        openfga_ok = bool(self.authz_service is not None and self.authz_service.healthcheck())
        workers_ok = (
            True
            if not self.settings.enable_background_workers
            else (bool(self._bg_tasks) and all(not t.done() for t in self._bg_tasks))
        )
        polling_expected = (
            self.settings.enable_background_workers
            and self.settings.telegram_enabled
            and self.settings.telegram_mode == "polling"
        )
        polling_ok = (not polling_expected) or (
            self._polling_task is not None and not self._polling_task.done()
        )
        noca_report: dict[str, Any] | None = None
        noca_ok = True
        degraded_components: list[str] = []
        if self.noca_service is not None:
            noca_snap = self.noca_service.get_readiness_snapshot(db_available=pg_ok)
            noca_report = noca_snap.to_dict()
            noca_ok = noca_snap.noca_service_ready
            degraded_components.extend(noca_snap.degraded_components)

        ready = (
            self._started
            and pg_ok
            and ckpt_ok
            and openfga_ok
            and workers_ok
            and polling_ok
            and noca_ok
        )
        hygiene_repair_pending_count: int | None = 0
        if pg_ok and self.memory_store is not None:
            try:
                hygiene_repair_pending_count = (
                    self.memory_store.count_openfga_hygiene_repair_pending()
                )
            except Exception:
                hygiene_repair_pending_count = None

        components: dict[str, Any] = {
            "started": self._started,
            "postgres": pg_ok,
            "checkpointer": ckpt_ok,
            "openfga": openfga_ok,
            "workers": workers_ok,
            "telegram_enabled": self.settings.telegram_enabled,
            "telegram_polling": polling_ok,
            "local_chat_ready": self.local_chat_service is not None,
            "sensitive_tool_approvals_enabled": self.settings.allow_sensitive_tool_approvals,
            "browser_tools_enabled": self.settings.browser_tools_enabled,
            "browser_ready": self.browser_manager is not None,
            "windows_companion_enabled": self.settings.windows_companion_enabled,
            "windows_companion_ready": self.windows_companion_client is not None,
            "local_memory_profile": self.settings.local_memory_profile,
            "conversation_memory_enabled": self.settings.conversation_memory_enabled,
            "memory_tools_enabled": self.settings.memory_tools_enabled,
            "memory_curation_enabled": self.settings.memory_curation_enabled,
            "memory_retriever_ready": self.memory_retriever is not None,
            "memory_extraction_enabled": bool(
                self.settings.memory_tools_enabled and self.settings.memory_extraction_enabled
            ),
            "memory_extraction_worker_ready": self.memory_extraction_worker is not None,
            "graph_projection_worker_ready": self.graph_projection_worker is not None,
            "graph_projection_adapters": (
                list(self.graph_projection_worker.registered_projection_names)
                if self.graph_projection_worker is not None
                else []
            ),
            "openfga_hygiene_repair_pending_count": hygiene_repair_pending_count,
            "noca": noca_report,
        }
        return {
            "ready": ready,
            "degraded_components": degraded_components,
            "components": components,
        }

    def get_status_report(self) -> dict[str, Any]:
        """Return a safe, non-secret status summary for ``GET /api/v1/status`` and ``orbi status``."""
        readiness = self.check_readiness()
        pending_interactions_count: int | None = None
        if self.local_chat_service is not None and readiness["components"].get("postgres"):
            try:
                pending_interactions_count = len(
                    self.local_chat_service.list_pending_interactions(limit=50)
                )
            except Exception:
                pending_interactions_count = None

        return {
            "service": "orbi",
            "version": "0.1.0",
            "ready": readiness["ready"],
            "instance_id": self.settings.instance_id,
            "agent_id": self.settings.default_agent_id,
            "owner": {
                "tenant_slug": self.settings.owner_tenant_slug,
                "user_handle": self.settings.owner_user_handle,
                "bootstrapped": self.owner_bootstrap is not None,
            },
            "model": {
                "provider": self.settings.model_provider,
                "name": self.settings.model_name,
            },
            "memory": {
                "local_profile": self.settings.local_memory_profile,
                "conversation_memory_enabled": self.settings.conversation_memory_enabled,
                "memory_tools_enabled": self.settings.memory_tools_enabled,
                "memory_curation_enabled": bool(
                    self.settings.memory_tools_enabled and self.settings.memory_curation_enabled
                ),
                "memory_extraction_enabled": bool(
                    self.settings.memory_tools_enabled and self.settings.memory_extraction_enabled
                ),
                "memory_extraction_mode": (
                    self.settings.memory_extraction_mode
                    if (
                        self.settings.memory_tools_enabled
                        and self.settings.memory_extraction_enabled
                    )
                    else None
                ),
                "embedding_provider": (
                    self.settings.embedding_provider if self.settings.memory_tools_enabled else None
                ),
                "embedding_model": (
                    self.settings.embedding_model if self.settings.memory_tools_enabled else None
                ),
            },
            "runtime": {
                "background_workers": self.settings.enable_background_workers,
                "worker_lease_ttl_seconds": self.settings.worker_lease_ttl_seconds,
                "sensitive_tool_approvals_enabled": self.settings.allow_sensitive_tool_approvals,
                "pending_interactions_count": pending_interactions_count,
                "local_api_token_configured": self.settings.local_api_token is not None,
            },
            "noca": readiness["components"].get("noca"),
            "degraded_components": readiness.get("degraded_components", []),
            "components": readiness["components"],
        }

    def reconcile_noca_once(self) -> dict[str, Any]:
        """Run one bounded, non-overlapping pass of MOD-19 Plane 3 reconciliation & grant pruning."""
        if self.noca_store is None:
            return {"enabled": False}
        if not self._noca_reconcile_lock.acquire(blocking=False):
            return {"enabled": True, "skipped_busy": True}
        try:
            reconciled = 0
            if self.noca_reconciler is not None and self.noca_reconciler.is_ready:
                reconciled = self.noca_reconciler.run_once(
                    worker_id=f"{self._worker_id}-noca-rec"
                )
            pruned_grants = 0
            try:
                pruned_grants = self.noca_store.prune_expired_consumed_grants()
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "noca.grants.prune_failed",
                    f"Expired NOCA consumed-grant pruning failed ({type(exc).__name__}); will retry",
                    module="APP",
                    metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                )
            return {
                "enabled": bool(self.noca_reconciler is not None and self.noca_reconciler.is_ready),
                "skipped_busy": False,
                "reconciled": reconciled,
                "pruned_consumed_grants": pruned_grants,
            }
        finally:
            self._noca_reconcile_lock.release()

    async def _run_telegram_polling(self) -> None:
        assert self.dispatcher is not None and self.bot is not None
        allowed_updates = self.dispatcher.resolve_used_update_types()
        log_event(
            _LOGGER,
            logging.INFO,
            "telegram.polling.started",
            "Starting Telegram polling",
            module="APP",
            metadata={"allowed_updates": allowed_updates},
        )
        try:
            await self.dispatcher.start_polling(
                self.bot,
                handle_signals=False,
                allowed_updates=allowed_updates,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.ERROR,
                "telegram.polling.failed",
                f"Telegram polling task failed: {type(exc).__name__}",
                module="APP",
                exc_info=True,
            )
            raise

    async def _worker_loop(self) -> None:
        assert self._stop_event is not None and self.agent_runtime is not None
        while not self._stop_event.is_set():
            try:
                outcome = await asyncio.to_thread(
                    self.agent_runtime.poll_and_run_once,
                    worker_id=self._worker_id,
                    lease_ttl_seconds=self.settings.worker_lease_ttl_seconds,
                )
                if outcome is not None:
                    log_event(
                        _LOGGER,
                        logging.INFO,
                        "worker.turn.finished",
                        "Background worker finished task turn",
                        module="APP",
                        task_id=outcome.task_id,
                        trace_id=outcome.trace_id,
                        correlation_id=outcome.correlation_id,
                        metadata={
                            "worker_id": outcome.worker_id,
                            "status": outcome.status.value,
                            "error_code": outcome.error_code,
                        },
                    )
                    continue
            except asyncio.CancelledError:
                raise
            except (StaleWorkerClaimError, StaleClaimEpochFencedError) as exc:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "worker.turn.lease_lost",
                    f"Background worker stopped turn after losing lease ({type(exc).__name__})",
                    module="APP",
                    metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                )
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "worker.iteration.failed",
                    f"Background task worker iteration failed: {type(exc).__name__}",
                    module="APP",
                    metadata={"worker_id": self._worker_id},
                    exc_info=True,
                )
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.worker_poll_interval_seconds,
                )
            except TimeoutError:
                pass

    async def _delivery_loop(self) -> None:
        assert self._stop_event is not None and self.delivery_service is not None
        while not self._stop_event.is_set():
            try:
                receipt = await asyncio.to_thread(
                    self.delivery_service.deliver_next_pending,
                    worker_id=f"{self._worker_id}-delivery",
                )
                if receipt is not None:
                    log_event(
                        _LOGGER,
                        logging.INFO,
                        "delivery.iteration.finished",
                        "Background delivery worker processed receipt",
                        module="APP",
                        task_id=receipt.task_id,
                        trace_id=receipt.trace_id,
                        correlation_id=receipt.correlation_id,
                        metadata={
                            "delivery_id": str(receipt.delivery_id),
                            "status": receipt.status.value,
                            "external_message_id": receipt.external_message_id,
                        },
                    )
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "delivery.iteration.failed",
                    f"Background delivery worker iteration failed: {type(exc).__name__}",
                    module="APP",
                    exc_info=True,
                )
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.worker_poll_interval_seconds,
                )
            except TimeoutError:
                pass

    async def _reconcile_loop(self) -> None:
        assert self._stop_event is not None and self.task_manager is not None
        while not self._stop_event.is_set():
            try:
                await asyncio.to_thread(self.task_manager.reconcile_stale_state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "reconciler.iteration.failed",
                    f"Background reconciler iteration failed: {type(exc).__name__}",
                    module="APP",
                    exc_info=True,
                )
            if self.gateway is not None and self.settings.tool_output_retention_days > 0:
                try:
                    await asyncio.to_thread(
                        self.gateway.prune_expired_tool_outputs,
                        retention_days=self.settings.tool_output_retention_days,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "gateway.tool_outputs.prune_failed",
                        f"Tool output retention pruning failed ({type(exc).__name__}); will retry",
                        module="APP",
                        metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                    )
            if self.memory_store is not None:
                try:
                    await asyncio.to_thread(self.reconcile_memory_once)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.reconcile.loop_failed",
                        f"Memory reconciliation loop iteration failed: {type(exc).__name__}",
                        module="APP",
                        metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                    )
            if self.memory_extraction_worker is not None:
                try:
                    await asyncio.to_thread(self.reconcile_memory_extraction_once)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "memory.extraction.loop_failed",
                        f"Memory extraction loop iteration failed: {type(exc).__name__}",
                        module="APP",
                        metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                    )
            if self.conversation_summary_worker is not None:
                try:
                    await asyncio.to_thread(self.reconcile_conversation_summaries_once)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "conversation.summary.loop_failed",
                        f"Conversation summary loop iteration failed: {type(exc).__name__}",
                        module="APP",
                        metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                    )
            if self.noca_store is not None:
                try:
                    await asyncio.to_thread(self.reconcile_noca_once)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "noca.reconcile.loop_failed",
                        f"NOCA reconciliation loop iteration failed: {type(exc).__name__}",
                        module="APP",
                        metadata={"worker_id": self._worker_id, "error_type": type(exc).__name__},
                    )
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.reconcile_interval_seconds,
                )
            except TimeoutError:
                pass
