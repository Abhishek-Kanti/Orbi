"""MOD-09 OpenFGA policy state and MOD-06 / MOD-07 agent & tool registries.

Revision ID: 0002_authz_and_registries
Revises: 0001_foundation_and_audit
Create Date: 2026-11-19 19:30:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0002_authz_and_registries"
down_revision: Union[str, Sequence[str], None] = "0001_foundation_and_audit"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create authz_policy_state, agent_definitions, and tool_definitions tables."""
    op.execute(
        """
        CREATE TABLE orbi_app.authz_policy_state (
            store_name TEXT PRIMARY KEY,
            openfga_store_id TEXT NOT NULL UNIQUE,
            openfga_model_id TEXT NOT NULL,
            model_schema_hash TEXT NOT NULL,
            policy_version BIGINT NOT NULL DEFAULT 1 CHECK (policy_version >= 1),
            updated_by TEXT NOT NULL DEFAULT 'system:bootstrap',
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.agent_definitions (
            agent_id TEXT PRIMARY KEY,
            display_name TEXT NOT NULL,
            role_description TEXT NOT NULL,
            agent_kind TEXT NOT NULL DEFAULT 'SPECIALIST' CHECK (
                agent_kind IN ('MANAGER', 'SPECIALIST')
            ),
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
            model_profile TEXT NOT NULL DEFAULT 'default',
            max_steps_per_turn INTEGER NOT NULL DEFAULT 8 CHECK (max_steps_per_turn >= 1),
            max_tokens_per_turn INTEGER NOT NULL DEFAULT 16000 CHECK (max_tokens_per_turn >= 1),
            configured_tool_ids JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(configured_tool_ids) = 'array'
            ),
            configured_skill_ids JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(configured_skill_ids) = 'array'
            ),
            capabilities JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(capabilities) = 'array'
            ),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(metadata) = 'object'
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_agent_definitions_status_kind
            ON orbi_app.agent_definitions (status, agent_kind)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.tool_definitions (
            tool_id TEXT NOT NULL,
            tool_version TEXT NOT NULL,
            PRIMARY KEY (tool_id, tool_version),
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
                status IN ('ACTIVE', 'DEPRECATED', 'DISABLED')
            ),
            display_name TEXT NOT NULL,
            description TEXT NOT NULL,
            adapter_type TEXT NOT NULL CHECK (
                adapter_type IN (
                    'NATIVE_PYTHON',
                    'API_SDK',
                    'AUTOMATION_PLATFORM',
                    'PLAYWRIGHT_RPC',
                    'WINDOWS_COMPANION',
                    'MCP_CLIENT',
                    'SKILL_SCRIPT'
                )
            ),
            isolation_zone TEXT NOT NULL CHECK (
                isolation_zone IN (
                    'ZONE_1_API',
                    'ZONE_1_AUTOMATION',
                    'ZONE_2_BROWSER',
                    'ZONE_2_SANDBOX',
                    'ZONE_3_WINDOWS',
                    'FUTURE_IOT'
                )
            ),
            sensitivity_tier TEXT NOT NULL CHECK (
                sensitivity_tier IN (
                    'READ_ONLY',
                    'LOW_RISK_WRITE',
                    'SENSITIVE_WRITE',
                    'IRREVERSIBLE'
                )
            ),
            input_schema JSONB NOT NULL CHECK (jsonb_typeof(input_schema) = 'object'),
            output_schema JSONB NOT NULL CHECK (jsonb_typeof(output_schema) = 'object'),
            semantic_argument_fields JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(semantic_argument_fields) = 'array'
            ),
            volatile_argument_fields JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(volatile_argument_fields) = 'array'
            ),
            idempotent BOOLEAN NOT NULL DEFAULT false,
            external_idempotency_mode TEXT NOT NULL DEFAULT 'NON_IDEMPOTENT_NO_RECONCILE' CHECK (
                external_idempotency_mode IN (
                    'PROVIDER_IDEMPOTENCY_KEY',
                    'RECONCILABLE_READ_PROBE',
                    'NON_IDEMPOTENT_NO_RECONCILE'
                )
            ),
            idempotency_window_seconds INTEGER CHECK (
                idempotency_window_seconds IS NULL OR idempotency_window_seconds > 0
            ),
            reconciliation_probe_tool_id TEXT,
            timeout_ms INTEGER NOT NULL DEFAULT 30000 CHECK (timeout_ms >= 100),
            rate_limit_bucket TEXT,
            required_resource_relation TEXT NOT NULL DEFAULT 'reader' CHECK (
                required_resource_relation IN ('reader', 'writer', 'approver', 'owner')
            ),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(metadata) = 'object'
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CHECK (
                external_idempotency_mode <> 'RECONCILABLE_READ_PROBE'
                OR reconciliation_probe_tool_id IS NOT NULL
            )
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_tool_definitions_id_status
            ON orbi_app.tool_definitions (tool_id, status)
        """
    )


def downgrade() -> None:
    """Drop MOD-07, MOD-06, and MOD-09 tables."""
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_tool_definitions_id_status")
    op.execute("DROP TABLE IF EXISTS orbi_app.tool_definitions")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_agent_definitions_status_kind")
    op.execute("DROP TABLE IF EXISTS orbi_app.agent_definitions")
    op.execute("DROP TABLE IF EXISTS orbi_app.authz_policy_state")
