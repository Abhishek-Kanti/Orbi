"""Typed application settings for Orbi."""

from __future__ import annotations

from functools import lru_cache
import re
import sys
from typing import Literal, get_args

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ModelProvider = Literal[
    "stub",
    "ollama",
    "google_genai",
    "cohere",
    "groq",
    "openai",
    "anthropic",
]

EmbeddingProvider = Literal["stub", "ollama", "cohere"]
MemoryExtractionMode = Literal["model", "deterministic"]
MemoryExtractionSensitivePolicy = Literal["skip"]

DEFAULT_COHERE_MODEL_NAME = "command-a-plus-05-2026"
DEFAULT_EMBEDDING_DIMENSIONS = 1024

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
LogRotationMode = Literal["size", "time"]
LogConsoleFormat = Literal["pretty", "json"]

HOSTED_KEY_REQUIRED_PROVIDERS: frozenset[str] = frozenset(
    {"google_genai", "cohere", "groq", "openai", "anthropic"}
)


class OrbiSettings(BaseSettings):
    """Configuration loaded from environment variables (prefixed with ``ORBI_``) and `.env`."""

    model_config = SettingsConfigDict(
        env_prefix="ORBI_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql://orbi:orbi_dev_pass@127.0.0.1:54329/orbi",
        description="Primary PostgreSQL connection URI for the `orbi` database.",
    )
    db_pool_min_size: int = Field(default=1, ge=1)
    db_pool_max_size: int = Field(default=10, ge=1)
    memory_pool_min_size: int = Field(default=1, ge=1)
    memory_pool_max_size: int = Field(default=5, ge=1)
    checkpoint_pool_min_size: int = Field(default=1, ge=1)
    checkpoint_pool_max_size: int = Field(default=5, ge=1)

    openfga_api_url: str = Field(
        default="http://127.0.0.1:8080",
        description="OpenFGA HTTP API base URL.",
    )
    openfga_store_name: str = Field(
        default="orbi",
        description="Logical OpenFGA store name managed by MOD-09 bootstrap.",
    )
    openfga_store_id: str | None = Field(default=None)
    openfga_model_id: str | None = Field(default=None)
    openfga_timeout_seconds: float = Field(
        default=10.0,
        gt=0.0,
        description="Strict HTTP timeout in seconds for OpenFGA authorization checks.",
    )
    openfga_acl_write_timeout_seconds: float = Field(
        default=5.0,
        gt=0.0,
        le=5.0,
        description=(
            "Strict maximum per-request HTTP timeout in seconds for OpenFGA ACL writes and "
            "revocations (hard upper bound <= 5.0s for M6.7 lease-deadline safety)."
        ),
    )

    # M6.7 Stage 2: Durable recurring OpenFGA tombstone hygiene & outbox retention pruning
    memory_openfga_hygiene_batch_size: int = Field(
        default=20,
        ge=1,
        le=200,
        description="Maximum number of COMPLETED tombstones checked per OpenFGA hygiene pass.",
    )
    memory_openfga_hygiene_repair_quota: int = Field(
        default=15,
        ge=0,
        le=200,
        description=(
            "Maximum slots per hygiene batch reserved for REPAIR_PENDING tombstones "
            "(leaving batch_size - repair_quota guaranteed slots for ordinary CLEAN tombstones)."
        ),
    )
    memory_openfga_hygiene_fast_tier_hours: int = Field(
        default=24,
        ge=1,
        le=168,
        description="Age threshold (hours since deletion_completed_at) for fast hygiene cadence.",
    )
    memory_openfga_hygiene_fast_interval_minutes: int = Field(
        default=15,
        ge=1,
        le=1440,
        description="Minimum re-check interval in minutes for tombstones younger than fast_tier_hours.",
    )
    memory_openfga_hygiene_steady_interval_hours: int = Field(
        default=24,
        ge=1,
        le=168,
        description="Minimum re-check interval in hours for steady-state tombstones.",
    )
    memory_outbox_terminal_retention_days: int = Field(
        default=30,
        ge=1,
        le=365,
        description="Retention window in days before pruning eligible terminal PROCESSED/CANCELLED outbox rows.",
    )

    # M6.7 Stage 3: Derived graph projection sync worker settings (no external graph DB wired by default)
    memory_graph_projection_batch_size: int = Field(
        default=20,
        ge=1,
        le=200,
        description="Maximum number of GRAPH_PROJECTION outbox events claimed per projection generation pass.",
    )
    memory_graph_projection_adapter_timeout_seconds: float = Field(
        default=5.0,
        gt=0.0,
        le=30.0,
        description="Maximum per-operation timeout in seconds for DerivedGraphProjectionSyncPort calls.",
    )
    memory_graph_projection_receipt_batch_size: int = Field(
        default=25,
        ge=1,
        le=200,
        description="Maximum number of non-terminal deletion receipts reconciled per periodic sweep.",
    )

    # M6.7 Stage 4: Live verification SLA, bounded projection-lag deferral, and global decommission capability secret
    memory_deletion_propagation_sla_seconds: float = Field(
        default=300.0,
        gt=0.0,
        le=86400.0,
        description=(
            "Durable wall-clock SLA (seconds) after entering PENDING_PROPAGATION before expected "
            "derived-projection lag exposes FAILED_REQUIRES_RECONCILIATION while keeping DELETE recoverable."
        ),
    )
    memory_deletion_projection_deferral_max_backoff_seconds: float = Field(
        default=30.0,
        gt=0.0,
        le=300.0,
        description="Maximum bounded backoff (seconds) when deferring DELETE due to expected projection lag.",
    )
    projection_global_operator_hmac_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Optional dedicated HMAC master secret (>= 16 chars) for signing short-lived global "
            "platform-operator projection decommission capabilities."
        ),
    )

    # M6.7 Stage 5: Resumable rebuild, bounded drift auditing, and opt-in shadow reads (default OFF)
    memory_graph_rebuild_snapshot_batch_size: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Units per keyset snapshot chunk during derived graph projection rebuilds.",
    )
    memory_graph_rebuild_barrier_timeout_seconds: float = Field(
        default=30.0,
        gt=0.0,
        le=300.0,
        description="Non-blocking PostgreSQL xid8 Barrier A / Barrier C wait timeout in seconds.",
    )
    memory_graph_drift_audit_enabled: bool = Field(
        default=False,
        description="Enable periodic bounded drift auditing for serving derived graph projections (default OFF).",
    )
    memory_graph_drift_tombstone_batch_size: int = Field(
        default=50,
        ge=1,
        le=500,
        description="Maximum COMPLETED tombstones scanned per bounded drift audit pass.",
    )
    memory_graph_drift_tenant_batch_size: int = Field(
        default=50,
        ge=1,
        le=500,
        description="Maximum tenants compared for structural digest parity per drift audit pass.",
    )
    memory_graph_shadow_read_enabled: bool = Field(
        default=False,
        description="Enable read-only timeout-bounded shadow graph queries alongside PostgreSQL primary (default OFF).",
    )
    memory_graph_shadow_read_projection_name: str | None = Field(
        default=None,
        description="Optional derived projection target name sampled when shadow graph reads are enabled.",
    )
    memory_graph_shadow_read_sample_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Fraction [0.0, 1.0] of graph queries mirrored to the read-only shadow target.",
    )
    memory_graph_shadow_read_timeout_ms: float = Field(
        default=250.0,
        gt=0.0,
        le=5000.0,
        description="Hard timeout (ms) for read-only shadow graph queries; timeouts never affect primary results.",
    )

    model_provider: ModelProvider = Field(
        default="stub",
        description="Free-first model provider (`stub` default for tests; `ollama` for local).",
    )
    model_name: str = Field(default="stub-deterministic-v1")
    ollama_base_url: str = Field(default="http://127.0.0.1:11434")
    model_api_key: SecretStr | None = Field(default=None)
    cohere_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices("ORBI_COHERE_API_KEY", "COHERE_API_KEY", "cohere_api_key"),
        description="Dedicated Cohere API key (alternative to ORBI_MODEL_API_KEY).",
    )
    model_timeout_seconds: float = Field(
        default=30.0,
        gt=0.0,
        le=300.0,
        description="Per-request HTTP timeout in seconds for hosted model API calls.",
    )
    model_max_retries: int = Field(
        default=2,
        ge=0,
        le=5,
        description="Bounded retry attempts for transient/rate-limit model errors.",
    )
    model_retry_base_delay_seconds: float = Field(
        default=1.0,
        gt=0.0,
        le=30.0,
        description="Base exponential backoff delay in seconds between model retries.",
    )
    model_retry_max_delay_seconds: float = Field(
        default=20.0,
        gt=0.0,
        le=120.0,
        description="Maximum capped backoff or Retry-After delay in seconds for a single retry.",
    )
    allowed_models: str | None = Field(
        default=None,
        description=(
            "Optional comma-separated backend allowlist of selectable '<provider>:<model_name>' entries."
        ),
    )
    core_system_prompt_path: str | None = Field(
        default=None,
        description=(
            "Optional filesystem path overriding the default version-controlled core system prompt Markdown file."
        ),
    )

    # M6.3: Provider-independent memory embeddings (standardized to vector(1024))
    embedding_provider: EmbeddingProvider = Field(
        default="stub",
        description="Memory embedding provider (`stub` offline default, `ollama`, or `cohere`).",
    )
    embedding_model: str = Field(
        default="stub-hash-v1",
        description="Embedding model identifier scoped into memory_embeddings space identity.",
    )
    embedding_dimensions: int = Field(
        default=DEFAULT_EMBEDDING_DIMENSIONS,
        ge=1,
        description="Embedding vector dimensionality (strictly 1024 for M6.3 vector(1024)).",
    )
    embedding_config_version: str = Field(
        default="v1",
        min_length=1,
        description="Version tag mixed into embedding_config_hash to prevent cross-space collisions.",
    )
    embedding_timeout_seconds: float = Field(
        default=15.0,
        gt=0.0,
        le=120.0,
        description="Per-request HTTP timeout in seconds for embedding provider calls.",
    )
    embedding_max_retries: int = Field(
        default=2,
        ge=0,
        le=5,
        description="Bounded retries for transient embedding provider errors.",
    )
    memory_vector_min_cosine_similarity: float | None = Field(
        default=None,
        ge=-1.0,
        le=1.0,
        description=(
            "Optional override for PgVectorBranch minimum cosine similarity relevance floor. "
            "When None, uses the provider-calibrated default (0.32 for neural embeddings, 0.12 for stub)."
        ),
    )

    # M6.4: Agent Runtime Memory Integration & Bounded Memory Context
    memory_tools_enabled: bool = Field(
        default=False,
        description=(
            "Explicit opt-in flag (ORBI_MEMORY_TOOLS_ENABLED) enabling read-only memory search "
            "on the default live Telegram agent and runtime container."
        ),
    )
    memory_curation_enabled: bool = Field(
        default=False,
        description=(
            "Dedicated opt-in flag (ORBI_MEMORY_CURATION_ENABLED) gating explicit memory write "
            "curation tools (`memory.remember`, `memory.forget`). Requires memory_tools_enabled=True; "
            "remains False and inactive during M7 Stage 2A."
        ),
    )
    memory_clarification_ttl_seconds: int = Field(
        default=86400,
        ge=60,
        le=604800,
        description=(
            "Default TTL in seconds for async standalone memory clarification prompts "
            "(default 24 hours; bounded between 60s and 7 days)."
        ),
    )
    memory_clarification_max_open_per_user: int = Field(
        default=1,
        ge=1,
        le=5,
        description=(
            "Maximum number of concurrent open async standalone memory clarification prompts "
            "per user (default 1; bounded between 1 and 5)."
        ),
    )
    memory_context_max_results: int = Field(
        default=5,
        ge=1,
        le=25,
        description="Maximum number of retrieved memory items injected into model context per search.",
    )
    memory_context_max_chars: int = Field(
        default=3000,
        ge=256,
        le=32000,
        description="Hard total character limit for formatted memory-search context supplied to the model.",
    )
    memory_context_max_approx_tokens: int = Field(
        default=750,
        ge=64,
        le=8000,
        description="Approximate token budget (1 token ~= 4 chars) enforced alongside memory_context_max_chars.",
    )
    memory_context_max_item_chars: int = Field(
        default=600,
        ge=80,
        le=4000,
        description="Maximum character length for a single memory item's text inside model context.",
    )

    # Stage A: Channel-Independent Conversational Context (disabled by default; Stage B summaries deferred)
    conversation_memory_enabled: bool = Field(
        default=False,
        description=(
            "Explicit opt-in flag (ORBI_CONVERSATION_MEMORY_ENABLED) enabling Stage A "
            "channel-independent persistent recent conversational context across turns."
        ),
    )
    conversation_recent_budget_tokens: int = Field(
        default=2400,
        ge=64,
        le=32000,
        description="Token budget for recent completed conversation turns packed into MOD-04.",
    )
    conversation_max_single_message_tokens: int = Field(
        default=800,
        ge=32,
        le=16000,
        description="Maximum token ceiling for an individual persisted history message during packing.",
    )
    conversation_tool_digest_max_chars: int = Field(
        default=800,
        ge=120,
        le=8000,
        description="Maximum characters retained per tool-result digest in persisted conversation history.",
    )
    conversation_include_historical_tool_transcripts: bool = Field(
        default=False,
        description=(
            "Whether prior completed turns include raw ASSISTANT(tool_calls)+TOOL transcripts "
            "during conversation context assembly (default False in CM-1; keeps USER + final ASSISTANT)."
        ),
    )
    tool_output_max_string_chars: int = Field(
        default=65536,
        ge=4096,
        le=262144,
        description=(
            "Maximum per-string character length retained in sanitized MOD-08 step_execution_receipts "
            "after secret redaction (default 65536)."
        ),
    )
    tool_output_max_bytes: int = Field(
        default=262144,
        ge=16384,
        le=1048576,
        description=(
            "Maximum total UTF-8 serialized JSON payload size stored in MOD-08 "
            "step_execution_receipts.sanitized_output (default 256 KiB)."
        ),
    )
    tool_output_retention_days: int = Field(
        default=14,
        ge=0,
        le=365,
        description=(
            "Retention window in days for step_execution_receipts.sanitized_output payloads on "
            "terminal tasks before pruning payload bodies while preserving receipt rows and "
            "idempotency keys (0 disables pruning)."
        ),
    )

    # CM-2: Progressive tool-family discovery & Stage B rolling conversation summaries
    progressive_tool_discovery_enabled: bool = Field(
        default=True,
        description=(
            "Enable progressive OpenFGA-filtered tool-family discovery so deferred tool families "
            "are loaded on demand via runtime.discover_tools (default True)."
        ),
    )
    initial_tool_families: str = Field(
        default="utility,notes,memory",
        description=(
            "Comma-separated baseline lightweight tool families exposed immediately at task startup "
            "when authorized by OpenFGA."
        ),
    )
    max_tool_discovery_calls_per_task: int = Field(
        default=4,
        ge=1,
        le=12,
        description="Per-task upper bound on runtime.discover_tools calls to prevent discovery loops.",
    )
    conversation_summary_enabled: bool = Field(
        default=True,
        description=(
            "Enable Stage B asynchronous rolling conversation summaries when conversation memory "
            "is enabled and unsummarized history exceeds configured thresholds."
        ),
    )
    conversation_summary_trigger_tokens: int = Field(
        default=1600,
        ge=128,
        le=32000,
        description=(
            "Minimum estimated unsummarized conversation tokens before enqueuing an async "
            "Stage B rolling summary job."
        ),
    )
    conversation_summary_trigger_turns: int = Field(
        default=6,
        ge=2,
        le=100,
        description=(
            "Minimum unsummarized completed turns before enqueuing an async Stage B rolling summary job."
        ),
    )
    conversation_summary_keep_recent_turns: int = Field(
        default=2,
        ge=1,
        le=20,
        description=(
            "Number of most recent completed turns always kept raw (unsummarized) after a rolling "
            "summary updates."
        ),
    )
    conversation_summary_max_tokens: int = Field(
        default=500,
        ge=64,
        le=2000,
        description="Maximum token budget allocated to the rolling Stage B [Conversation Summary] section.",
    )
    conversation_summary_max_attempts: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Maximum retry attempts for a Stage B conversation summary job before DEAD_LETTERED.",
    )

    # CM-3: Long-Term Memory Startup Context & Categorization
    memory_startup_context_enabled: bool = Field(
        default=True,
        description=(
            "Enable bounded MOD-10 startup preference and task-relevant memory injection "
            "during task startup when memory_tools_enabled is True (default True)."
        ),
    )
    memory_startup_pref_max_items: int = Field(
        default=5,
        ge=1,
        le=20,
        description="Maximum number of startup preference/profile memories injected into context.",
    )
    memory_startup_pref_max_tokens: int = Field(
        default=300,
        ge=64,
        le=1500,
        description="Approximate token ceiling for injected startup preference/profile memories.",
    )
    memory_task_relevant_max_items: int = Field(
        default=5,
        ge=1,
        le=20,
        description="Maximum number of task-relevant hybrid memories injected into context.",
    )
    memory_task_relevant_max_tokens: int = Field(
        default=450,
        ge=64,
        le=2000,
        description="Approximate token ceiling for injected task-relevant hybrid memories.",
    )

    # M6.5: Automatic Post-Turn Memory Extraction (disabled by default; strictly bounded)
    memory_extraction_enabled: bool = Field(
        default=False,
        description=(
            "Explicit opt-in flag (ORBI_MEMORY_EXTRACTION_ENABLED) enabling asynchronous post-turn "
            "memory extraction after COMPLETED tasks. Requires memory_tools_enabled=True."
        ),
    )
    memory_extraction_mode: MemoryExtractionMode = Field(
        default="model",
        description=(
            "Extractor backend (`model` reusing configured ModelAdapterPort, or `deterministic` "
            "for offline/testing deployments)."
        ),
    )
    memory_extraction_sensitive_policy: MemoryExtractionSensitivePolicy = Field(
        default="skip",
        description=(
            "Policy for Tier-B sensitive personal data during automatic extraction "
            "(locked to `skip`: never auto-persisted)."
        ),
    )
    memory_extraction_auto_supersede: bool = Field(
        default=False,
        description=(
            "Must remain False in M6.5: all automatic corrections, refinements, successions, "
            "and conflicts must route to NEEDS_CLARIFICATION with zero silent overwrites."
        ),
    )
    memory_extraction_max_input_chars: int = Field(
        default=4000,
        ge=256,
        le=4000,
        description="Maximum character length of authenticated user turn text sent to the extractor.",
    )
    memory_extraction_max_snapshot_chars: int = Field(
        default=4000,
        ge=256,
        le=4000,
        description="Hard maximum character length of temporary pre-scrubbed extraction snapshots.",
    )
    memory_extraction_max_output_tokens: int = Field(
        default=1600,
        ge=128,
        le=4096,
        description="Maximum output token budget for a single model extraction call.",
    )
    memory_extraction_timeout_seconds: float = Field(
        default=15.0,
        gt=0.0,
        le=60.0,
        description="Strict per-call timeout in seconds for model extraction requests.",
    )
    memory_extraction_max_candidates_per_turn: int = Field(
        default=5,
        ge=1,
        le=10,
        description="Hard ceiling on extracted candidate memories processed per completed turn.",
    )
    memory_extraction_max_attempts: int = Field(
        default=3,
        ge=1,
        le=5,
        description="Maximum extraction retry attempts before transitioning to DEAD_LETTERED + scrub.",
    )
    memory_extraction_snapshot_ttl_seconds: int = Field(
        default=3600,
        ge=60,
        le=86400,
        description=(
            "Maximum lifetime (in seconds, measured from original job creation) of temporary "
            "turn snapshots before forced EXPIRED scrub."
        ),
    )
    memory_extraction_terminal_retention_days: int = Field(
        default=30,
        ge=1,
        le=365,
        description="Retention window in days for scrubbed terminal extraction job metadata rows.",
    )

    enable_langsmith_tracing: bool = Field(default=False)

    approval_hmac_secret: SecretStr = Field(
        default=SecretStr("orbi-dev-local-hmac-secret-change-in-production"),
        description="HMAC-SHA256 secret used to sign and verify ADR-004 ApprovalRequest bindings.",
    )
    worker_lease_ttl_seconds: float = Field(
        default=30.0,
        gt=0.0,
        description="Default worker lease duration in seconds for MOD-03 task claims.",
    )
    default_approval_ttl_seconds: int = Field(
        default=900,
        ge=1,
        description="Default TTL in seconds for newly issued ADR-004 approval requests.",
    )
    default_clarification_ttl_seconds: int = Field(
        default=900,
        ge=60,
        le=86400,
        description=(
            "Default TTL in seconds for active in-turn clarification/choice interactions (OQ-08: 15m)."
        ),
    )
    max_user_interactions_per_task: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Maximum number of conversational structured user choices allowed per task.",
    )
    max_verification_probes_per_task: int = Field(
        default=6,
        ge=0,
        le=6,
        description=(
            "Hard per-task ceiling on READ_ONLY verification probes (reserved separately from "
            "reasoning max_steps and persisted across executions of the same task)."
        ),
    )
    default_max_steps_per_task: int = Field(
        default=8,
        ge=1,
        description="Default maximum model reasoning steps per task when unset on agent/task.",
    )
    default_max_tokens_per_task: int = Field(
        default=28000,
        ge=1,
        description="Default cumulative token limit per task when unset on agent/task.",
    )
    default_max_tokens_per_call: int = Field(
        default=12000,
        ge=256,
        description="Default single-model-call token ceiling per task to bound oversized prompts/outputs.",
    )
    default_max_execution_seconds: float = Field(
        default=120.0,
        gt=0.0,
        description="Default wall-clock runtime budget in seconds per task.",
    )
    max_inference_spend_usd_per_task: float = Field(
        default=0.0,
        ge=0.0,
        description="Maximum configured inference spend (USD) allowed per task (0.0 for free tiers).",
    )
    model_input_cost_per_1k_usd: float = Field(
        default=0.0,
        ge=0.0,
        description="Configured USD price per 1k input tokens (0.0 for stub/local/free tiers).",
    )
    model_output_cost_per_1k_usd: float = Field(
        default=0.0,
        ge=0.0,
        description="Configured USD price per 1k output tokens (0.0 for stub/local/free tiers).",
    )

    # M5: Runtime Identity, Owner Bootstrap, Telegram Channel & FastAPI Entry Point
    instance_id: str = Field(
        default="orbi-core-local",
        min_length=1,
        description="Logical Orbi Core instance identifier used in OpenFGA checks.",
    )
    default_agent_id: str = Field(
        default="orbi_assistant",
        min_length=1,
        description="Default MOD-06 agent_id bound to Telegram ingress tasks.",
    )
    owner_tenant_slug: str = Field(
        default="personal-owner",
        min_length=1,
        description="Initial owner tenant slug created idempotently on startup.",
    )
    owner_user_handle: str = Field(
        default="owner",
        min_length=1,
        description="Initial owner handle created idempotently on startup.",
    )
    owner_display_name: str = Field(
        default="Orbi Owner",
        min_length=1,
        description="Display name for the initial owner account.",
    )
    telegram_enabled: bool = Field(
        default=False,
        description="Enable live Telegram Bot API adapter on startup.",
    )
    telegram_bot_token: SecretStr | None = Field(
        default=None,
        description="Backend-only Telegram Bot API token.",
    )
    telegram_mode: Literal["polling", "webhook", "manual"] = Field(
        default="polling",
        description="Telegram update ingestion mode when telegram_enabled=True.",
    )
    telegram_webhook_secret: SecretStr | None = Field(
        default=None,
        description="Optional X-Telegram-Bot-Api-Secret-Token expected on webhook requests.",
    )
    telegram_owner_user_id: int | None = Field(
        default=None,
        gt=0,
        description="Numeric Telegram sender ID (from.id) bound idempotently to the owner.",
    )
    worker_poll_interval_seconds: float = Field(
        default=0.25,
        gt=0.0,
        description="Polling interval in seconds for background worker and delivery loops.",
    )
    reconcile_interval_seconds: float = Field(
        default=5.0,
        gt=0.0,
        description="Interval in seconds for MOD-03 stale lease & TTL reconciliation.",
    )
    delivery_max_attempts: int = Field(
        default=5,
        ge=1,
        description="Maximum MOD-18 delivery attempts per outbox notification event.",
    )
    enable_background_workers: bool = Field(
        default=True,
        description="Run background MOD-03/MOD-04 worker and MOD-18 delivery loops inside FastAPI.",
    )
    allow_sensitive_tool_approvals: bool = Field(
        default=False,
        description=(
            "Opt-in flag (ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS) enabling ADR-004 human-in-the-loop "
            "approvals for SENSITIVE_WRITE and IRREVERSIBLE tools (requires approval_hmac_secret >= 16 chars)."
        ),
    )
    api_host: str = Field(default="127.0.0.1")
    api_port: int = Field(default=8000, ge=1, le=65535)
    local_api_token: SecretStr | None = Field(
        default=None,
        description=(
            "Optional bearer token required on owner-scoped /api/v1/* local endpoints "
            "(mandatory if api_host is bound to a non-loopback address)."
        ),
    )
    local_memory_profile: bool = Field(
        default=False,
        description=(
            "Convenience local v0.1 profile flag (ORBI_LOCAL_MEMORY_PROFILE=true). "
            "When enabled, activates conversation memory, memory search, memory curation, "
            "and post-turn memory extraction unless individually overridden."
        ),
    )

    # I3 / MOD-13: Playwright Browser Automation (Zone 2, opt-in)
    browser_tools_enabled: bool = Field(
        default=False,
        description=(
            "Opt-in flag (ORBI_BROWSER_TOOLS_ENABLED) enabling MOD-13 Playwright Chromium "
            "browser tools on the default agent and runtime container."
        ),
    )
    browser_headless: bool = Field(
        default=True,
        description="Run Chromium in headless mode (True by default; set False for visible local takeover).",
    )
    browser_navigation_timeout_ms: int = Field(
        default=20000,
        ge=1000,
        le=120000,
        description="Navigation timeout in milliseconds for MOD-13 browser page loads.",
    )
    browser_action_timeout_ms: int = Field(
        default=10000,
        ge=500,
        le=60000,
        description="Element action timeout in milliseconds for MOD-13 click/fill operations.",
    )
    browser_max_sessions_per_user: int = Field(
        default=2,
        ge=1,
        le=10,
        description="Maximum concurrent isolated Chromium contexts permitted per user.",
    )
    browser_session_idle_ttl_seconds: float = Field(
        default=900.0,
        ge=30.0,
        le=7200.0,
        description="Idle lifetime in seconds before a browser session is automatically closed.",
    )
    browser_allowed_domains: str | None = Field(
        default=None,
        description=(
            "Optional comma-separated allowlist of bare domain names (e.g. 'example.com,docs.python.org') "
            "enforced across browser navigations and redirects."
        ),
    )
    browser_screenshot_dir: str = Field(
        default="artifacts/browser_screenshots",
        min_length=1,
        description="Local directory where MOD-13 stores owner-scoped browser screenshots.",
    )

    # Desktop Automation Backend Selection (NOCA default; MOD-14 preserved as opt-in legacy)
    desktop_automation_backend: Literal["noca", "windows_companion", "none"] = Field(
        default="noca",
        description=(
            "Default desktop automation backend selection ('noca' default, 'windows_companion' "
            "legacy opt-in, or 'none'). Selecting 'noca' is strictly distinct from permitting "
            "live execution (ORBI_NOCA_ALLOW_LIVE_EXECUTION remains False by default)."
        ),
    )

    # I4 / MOD-14: Standalone Windows Companion (Zone 3: Native + UIA, optional legacy backend; disabled by default)
    windows_companion_enabled: bool = Field(
        default=False,
        description=(
            "Opt-in flag (ORBI_WINDOWS_COMPANION_ENABLED) enabling MOD-14 Windows Companion "
            "desktop tools over authenticated localhost RPC."
        ),
    )
    windows_companion_url: str = Field(
        default="http://127.0.0.1:8765",
        min_length=1,
        description="Localhost-only base URL of the standalone `orbi-companion` process.",
    )
    windows_companion_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Shared HMAC secret (>=16 non-whitespace chars) authenticating requests to "
            "`orbi-companion`. Required when windows_companion_enabled=True."
        ),
    )
    windows_companion_timeout_seconds: float = Field(
        default=15.0,
        ge=1.0,
        le=60.0,
        description="HTTP request timeout in seconds for Zone-1 -> Zone-3 companion RPC calls.",
    )
    windows_companion_desktop_id: str | None = Field(
        default=None,
        description=(
            "Optional canonical desktop target identity override for MOD-14 Windows Companion "
            "(defaults to canonicalization of windows_companion_url)."
        ),
    )

    # MOD-19: NVIDIA NOCA Execution Bridge (ADR-015; live execution hard-disabled in Phase 2/P3-0B)
    noca_enabled: bool = Field(
        default=False,
        description=(
            "Opt-in flag (ORBI_NOCA_ENABLED) for the MOD-19 NOCA execution bridge. "
            "Must remain False by default; live new-task execution stays hard-disabled in Phase 2."
        ),
    )
    noca_external_cli_mode: Literal[
        "separate_target_isolated",
        "same_desktop_cooperative_detect",
    ] = Field(
        default="separate_target_isolated",
        description=(
            "Coexistence mode for standalone native NOCA CLI usage: "
            "'separate_target_isolated' (default/recommended) or 'same_desktop_cooperative_detect'."
        ),
    )
    noca_allow_live_execution: bool = Field(
        default=False,
        description=(
            "Hard-locked False in NOCA Phase 2 (ORBI_NOCA_ALLOW_LIVE_EXECUTION). "
            "Setting True is rejected fail-closed until Phase 3 authorization."
        ),
    )
    noca_emergency_control_enabled: bool = Field(
        default=False,
        description=(
            "Opt-in flag (ORBI_NOCA_EMERGENCY_CONTROL_ENABLED) enabling closed-grammar "
            "emergency stop/observation subprocess transport while live execution remains disabled."
        ),
    )
    noca_enforce_least_privilege_db_role: bool = Field(
        default=True,
        description=(
            "Enforce startup and periodic PostgreSQL least-privilege contract verification "
            "(v7.2 F-02). Explicit local-dev override False emits a startup warning."
        ),
    )
    noca_privilege_audit_interval_seconds: float = Field(
        default=30.0,
        ge=10.0,
        le=60.0,
        description="Periodic interval in seconds for MOD-19 PostgreSQL privilege-drift audits (F-02).",
    )
    noca_cli_binary: str = Field(
        default="noca",
        min_length=1,
        description="NOCA CLI binary name or path invoked inside WSL2/Linux.",
    )
    noca_wsl_distro: str | None = Field(
        default="Ubuntu-24.04" if sys.platform == "win32" else None,
        description=(
            "WSL2 Linux distribution name used when invoking NOCA from Windows "
            "(defaults to 'Ubuntu-24.04' on Windows, None on native Linux)."
        ),
    )
    noca_command_timeout_seconds: float = Field(
        default=30.0,
        ge=1.0,
        le=300.0,
        description="Bounded subprocess timeout in seconds for NOCA CLI invocations.",
    )
    noca_stop_command_timeout_seconds: float = Field(
        default=65.0,
        ge=30.0,
        le=180.0,
        description="Bounded subprocess timeout in seconds for NOCA stop CLI invocations (F-01).",
    )
    noca_reconcile_command_timeout_seconds: float = Field(
        default=15.0,
        ge=5.0,
        le=60.0,
        description="Bounded subprocess timeout in seconds for NOCA read/reconcile CLI invocations (F-01).",
    )
    noca_stop_recovery_interval_seconds: float = Field(
        default=5.0,
        ge=1.0,
        le=60.0,
        description="Poll interval in seconds for the Plane 2 NOCA emergency stop-recovery worker.",
    )
    noca_stop_recovery_max_restarts: int = Field(
        default=5,
        ge=1,
        le=20,
        description="Maximum consecutive crash-restarts allowed for NocaStopRecoverySupervisor.",
    )
    noca_stop_recovery_shutdown_join_timeout_seconds: float = Field(
        default=10.0,
        ge=5.0,
        le=30.0,
        description="Bounded await in seconds for Plane 2 stop-recovery thread completion on shutdown (F-01).",
    )
    noca_observation_ttl_seconds: float = Field(
        default=60.0,
        ge=15.0,
        le=120.0,
        description="Freshness TTL in seconds for verified NOCA observations (v7.2 §5.1).",
    )
    noca_reconcile_enabled: bool = Field(
        default=True,
        description="Enable Plane 3 NOCA background reconciliation when noca_enabled=True.",
    )
    noca_reconcile_batch_size: int = Field(
        default=10,
        ge=1,
        le=100,
        description="Maximum NOCA executions claimed per reconciliation sweep.",
    )
    noca_reconcile_lease_ttl_seconds: int = Field(
        default=60,
        ge=30,
        le=120,
        description="Lease TTL in seconds for claimed NOCA reconciliation/stop-recovery workers (F-01).",
    )
    noca_dispatch_batch_size: int = Field(
        default=5,
        ge=1,
        le=50,
        description="Maximum queued NOCA executions inspected per queue-dispatch sweep.",
    )
    noca_launch_visibility_grace_seconds: float = Field(
        default=45.0,
        ge=30.0,
        le=300.0,
        description="Immutable visibility grace window in seconds before corroborated absence may release slots.",
    )
    noca_max_lookup_failures: int = Field(
        default=5,
        ge=1,
        le=50,
        description="Maximum consecutive transient lookup failures before escalating a NOCA execution.",
    )
    noca_queued_query_max_retention_hours: int = Field(
        default=24,
        ge=1,
        le=168,
        description="Maximum retention window in hours for queued_query before operator/retention scrub.",
    )
    noca_grant_hmac_master_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Optional master secret (>=16 non-whitespace chars) for HKDF-SHA256 derived "
            "MOD-19 single-use authorization grants."
        ),
    )
    noca_grant_active_key_id: str = Field(
        default="k1",
        min_length=1,
        description="Active key identifier for MOD-19 authorization grant signing.",
    )
    noca_grant_previous_hmac_master_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Optional previous master secret (>=16 non-whitespace chars) accepted during "
            "MOD-19 authorization grant key rotation."
        ),
    )
    noca_grant_previous_key_id: str | None = Field(
        default=None,
        description="Key identifier paired with noca_grant_previous_hmac_master_secret during rotation.",
    )
    noca_grant_ttl_seconds: int = Field(
        default=60,
        ge=5,
        le=300,
        description="Lifetime in seconds for single-use MOD-19 authorization grants (<=300s).",
    )
    noca_stale_runner_seconds: float = Field(
        default=120.0,
        ge=5.0,
        le=3600.0,
        description=(
            "Seconds without new NOCA event progress while status=='running' before "
            "Orbi independently flags a stale runner (ADR-015 §5)."
        ),
    )
    noca_target_is_local_host: bool = Field(
        default=False,
        description=(
            "Set True when NOCA target controllers are co-hosted on this same machine. "
            "Used to detect the ADR-015 §6 localhost port 8000 conflict with api_port."
        ),
    )
    noca_local_controller_port: int = Field(
        default=8000,
        ge=1,
        le=65535,
        description=(
            "Hardcoded NOCA computer_controller port (8000 in NOCA v0.0.2). "
            "Conflicts with Orbi's default api_port=8000 when co-hosted locally."
        ),
    )

    # Operational JSON Logging (separate from MOD-15 security audit log)
    log_level: LogLevel = Field(
        default="INFO",
        description="Operational log level (DEBUG, INFO, WARNING, ERROR, CRITICAL).",
    )
    log_dir: str = Field(
        default="logs",
        min_length=1,
        description="Directory for persistent operational JSONL logs.",
    )
    log_file_name: str = Field(
        default="orbi.jsonl",
        min_length=1,
        description="Operational log file name inside log_dir.",
    )
    log_rotation_mode: LogRotationMode = Field(
        default="size",
        description="Log rotation strategy ('size' or 'time').",
    )
    log_max_bytes: int = Field(
        default=10 * 1024 * 1024,
        ge=1024,
        description="Max bytes per log file before size rotation.",
    )
    log_backup_count: int = Field(
        default=7,
        ge=1,
        le=100,
        description="Number of rotated log files retained.",
    )
    log_to_console: bool = Field(
        default=True,
        description="Emit operational logs to console (stderr).",
    )
    log_console_format: LogConsoleFormat = Field(
        default="pretty",
        description="Console log format ('pretty' for human-readable terminal output, 'json' for raw JSON).",
    )
    log_to_file: bool = Field(
        default=True,
        description="Emit structured JSON logs to rotating file in log_dir.",
    )

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("log_console_format", mode="before")
    @classmethod
    def _normalize_log_console_format(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @model_validator(mode="after")
    def _validate_consistency(self) -> OrbiSettings:
        if self.local_memory_profile:
            fields_set = self.model_fields_set
            if "conversation_memory_enabled" not in fields_set:
                object.__setattr__(self, "conversation_memory_enabled", True)
            if "memory_tools_enabled" not in fields_set:
                object.__setattr__(self, "memory_tools_enabled", True)
            if "memory_curation_enabled" not in fields_set and self.memory_tools_enabled:
                object.__setattr__(self, "memory_curation_enabled", True)
            if "memory_extraction_enabled" not in fields_set and self.memory_tools_enabled:
                object.__setattr__(self, "memory_extraction_enabled", True)
        if not self.model_name.strip():
            raise ValueError("model_name must not be empty")
        if not self.embedding_model.strip():
            raise ValueError("embedding_model must not be empty")
        if self.embedding_dimensions != DEFAULT_EMBEDDING_DIMENSIONS:
            raise ValueError(
                f"embedding_dimensions must equal {DEFAULT_EMBEDDING_DIMENSIONS} for M6.3 vector(1024)"
            )
        if self.embedding_provider == "cohere":
            generic_key = self.model_api_key.get_secret_value().strip() if self.model_api_key else ""
            dedicated_key = (
                self.cohere_api_key.get_secret_value().strip() if self.cohere_api_key else ""
            )
            if not (generic_key or dedicated_key):
                raise ValueError(
                    "Cohere API key is required when embedding_provider='cohere' "
                    "(set ORBI_COHERE_API_KEY, COHERE_API_KEY, or ORBI_MODEL_API_KEY)"
                )
        if self.model_retry_max_delay_seconds < self.model_retry_base_delay_seconds:
            raise ValueError(
                "model_retry_max_delay_seconds must be >= model_retry_base_delay_seconds"
            )
        if self.db_pool_max_size < self.db_pool_min_size:
            raise ValueError("db_pool_max_size must be >= db_pool_min_size")
        if self.memory_pool_max_size < self.memory_pool_min_size:
            raise ValueError("memory_pool_max_size must be >= memory_pool_min_size")
        if self.checkpoint_pool_max_size < self.checkpoint_pool_min_size:
            raise ValueError("checkpoint_pool_max_size must be >= checkpoint_pool_min_size")
        if (
            self.memory_openfga_hygiene_batch_size > 1
            and self.memory_openfga_hygiene_repair_quota >= self.memory_openfga_hygiene_batch_size
        ):
            raise ValueError(
                "memory_openfga_hygiene_repair_quota must be < memory_openfga_hygiene_batch_size "
                "when batch_size > 1 to guarantee non-starvation of ordinary tombstones"
            )
        if self.memory_openfga_hygiene_repair_quota > self.memory_openfga_hygiene_batch_size:
            raise ValueError(
                "memory_openfga_hygiene_repair_quota must be <= memory_openfga_hygiene_batch_size"
            )
        hmac_val = self.approval_hmac_secret.get_secret_value().strip()
        if not hmac_val:
            raise ValueError("approval_hmac_secret must not be empty")
        if self.allow_sensitive_tool_approvals and len(hmac_val) < 16:
            raise ValueError(
                "allow_sensitive_tool_approvals=True requires approval_hmac_secret "
                "to be at least 16 non-whitespace characters"
            )
        if self.memory_extraction_auto_supersede:
            raise ValueError(
                "memory_extraction_auto_supersede=True is not permitted in M6.5: "
                "automatic corrections, refinements, successions, and conflicts must route "
                "to NEEDS_CLARIFICATION with zero silent overwrites"
            )
        if self.memory_curation_enabled and not self.memory_tools_enabled:
            raise ValueError(
                "memory_curation_enabled=True requires memory_tools_enabled=True"
            )
        if self.memory_extraction_enabled and not self.memory_tools_enabled:
            raise ValueError(
                "memory_extraction_enabled=True requires memory_tools_enabled=True"
            )
        if self.browser_allowed_domains is not None and self.browser_allowed_domains.strip():
            from orbi.modules.mod13_browser.security import normalize_domain_allowlist

            normalize_domain_allowlist(self.browser_allowed_domains)
        if self.desktop_automation_backend == "none" and (
            self.windows_companion_enabled or self.noca_enabled
        ):
            raise ValueError(
                "desktop_automation_backend='none' cannot be combined with "
                "windows_companion_enabled=True or noca_enabled=True"
            )
        if self.windows_companion_enabled:
            from orbi.modules.mod14_windows.security import (
                validate_companion_secret,
                validate_loopback_base_url,
            )

            validate_loopback_base_url(self.windows_companion_url)
            comp_secret = (
                self.windows_companion_secret.get_secret_value()
                if self.windows_companion_secret is not None
                else ""
            )
            validate_companion_secret(comp_secret)
        if self.noca_allow_live_execution:
            raise ValueError(
                "noca_allow_live_execution=True is prohibited in NOCA Phase 2; "
                "live new-task execution remains hard-disabled"
            )
        if self.noca_wsl_distro is not None:
            cleaned_distro = self.noca_wsl_distro.strip()
            if not cleaned_distro:
                object.__setattr__(self, "noca_wsl_distro", None)
            elif not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", cleaned_distro):
                raise ValueError(
                    "noca_wsl_distro must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$"
                )
            else:
                object.__setattr__(self, "noca_wsl_distro", cleaned_distro)
        active_noca_kid = self.noca_grant_active_key_id.strip()
        if not active_noca_kid:
            raise ValueError("noca_grant_active_key_id must not be blank")
        active_noca_secret = (
            self.noca_grant_hmac_master_secret.get_secret_value().strip()
            if self.noca_grant_hmac_master_secret is not None
            else ""
        )
        if self.noca_grant_hmac_master_secret is not None and len(active_noca_secret) < 16:
            raise ValueError(
                "noca_grant_hmac_master_secret must be at least 16 non-whitespace characters when set"
            )
        prev_noca_secret_set = self.noca_grant_previous_hmac_master_secret is not None
        prev_noca_kid = (
            self.noca_grant_previous_key_id.strip()
            if self.noca_grant_previous_key_id is not None
            else ""
        )
        if prev_noca_secret_set != bool(prev_noca_kid):
            raise ValueError(
                "noca_grant_previous_hmac_master_secret and noca_grant_previous_key_id "
                "must both be set together when key rotation is configured"
            )
        if prev_noca_secret_set:
            if not active_noca_secret:
                raise ValueError(
                    "noca_grant_hmac_master_secret must be set when "
                    "noca_grant_previous_hmac_master_secret is configured"
                )
            prev_noca_secret = (
                self.noca_grant_previous_hmac_master_secret.get_secret_value().strip()
                if self.noca_grant_previous_hmac_master_secret is not None
                else ""
            )
            if len(prev_noca_secret) < 16:
                raise ValueError(
                    "noca_grant_previous_hmac_master_secret must be at least 16 non-whitespace characters"
                )
            if prev_noca_kid == active_noca_kid:
                raise ValueError(
                    "noca_grant_previous_key_id must differ from noca_grant_active_key_id"
                )
        if self.noca_enabled:
            self.check_noca_port_compatibility()
        if self.telegram_enabled:
            token = (
                self.telegram_bot_token.get_secret_value().strip()
                if self.telegram_bot_token
                else ""
            )
            bot_id, sep, secret_part = token.partition(":")
            if not token or not sep or not bot_id.isdigit() or not secret_part:
                raise ValueError(
                    "telegram_bot_token must be a valid '<numeric_id>:<secret>' token when telegram_enabled=True"
                )
        if self.model_provider == "cohere":
            generic_key = self.model_api_key.get_secret_value().strip() if self.model_api_key else ""
            dedicated_key = (
                self.cohere_api_key.get_secret_value().strip() if self.cohere_api_key else ""
            )
            if not (generic_key or dedicated_key):
                raise ValueError(
                    "model_api_key is required when model_provider='cohere' "
                    "(set ORBI_MODEL_API_KEY or COHERE_API_KEY)"
                )
        elif self.model_provider in HOSTED_KEY_REQUIRED_PROVIDERS:
            key = self.model_api_key.get_secret_value().strip() if self.model_api_key else ""
            if not key:
                raise ValueError(
                    f"model_api_key is required when model_provider={self.model_provider!r}"
                )
        if self.allowed_models is not None and self.allowed_models.strip():
            valid_providers = set(get_args(ModelProvider))
            parsed_count = 0
            for raw_entry in self.allowed_models.split(","):
                entry = raw_entry.strip()
                if not entry:
                    continue
                parsed_count += 1
                provider_part, sep, model_part = entry.partition(":")
                provider_clean = provider_part.strip()
                model_clean = model_part.strip()
                if not sep or provider_clean not in valid_providers or not model_clean:
                    raise ValueError(
                        f"Invalid allowed_models entry {entry!r}; expected '<provider>:<model_name>' "
                        f"with provider in {sorted(valid_providers)}"
                    )
            if parsed_count == 0:
                raise ValueError(
                    "allowed_models must contain at least one '<provider>:<model_name>' entry when set"
                )
        return self

    def check_noca_port_compatibility(self) -> None:
        """Fail closed when co-hosted NOCA computer_controller collides with Orbi api_port.

        Per ADR-015 §6 and Phase 0 fixture p0_07_stop_latency_frames.json, NOCA v0.0.2
        hardcodes computer_controller on port 8000 and refuses startup with state='conflict'
        if another executable listens on that port. Existing defaults (api_port=8000,
        noca_enabled=False) are preserved untouched.
        """
        if self.noca_target_is_local_host and self.api_port == self.noca_local_controller_port:
            raise ValueError(
                f"Port conflict (ADR-015 §6): Orbi api_port={self.api_port} collides with "
                f"co-hosted NOCA computer_controller port {self.noca_local_controller_port}. "
                "Set ORBI_API_PORT to a non-conflicting port (for example 8100) or target an "
                "isolated VM/host."
            )

    @property
    def psycopg_database_url(self) -> str:
        """Return a libpq-compatible PostgreSQL URI for psycopg/psycopg_pool."""
        if self.database_url.startswith("postgresql+psycopg://"):
            return "postgresql://" + self.database_url.removeprefix("postgresql+psycopg://")
        if self.database_url.startswith("postgres://"):
            return "postgresql://" + self.database_url.removeprefix("postgres://")
        return self.database_url

    @property
    def sqlalchemy_database_url(self) -> str:
        """Return a SQLAlchemy 2.0 psycopg3 URL derived from ``database_url``."""
        if self.database_url.startswith("postgresql+psycopg://"):
            return self.database_url
        if self.database_url.startswith("postgresql://"):
            return "postgresql+psycopg://" + self.database_url.removeprefix("postgresql://")
        if self.database_url.startswith("postgres://"):
            return "postgresql+psycopg://" + self.database_url.removeprefix("postgres://")
        return self.database_url


@lru_cache(maxsize=1)
def get_settings() -> OrbiSettings:
    """Return cached application settings loaded from the environment."""
    return OrbiSettings()
