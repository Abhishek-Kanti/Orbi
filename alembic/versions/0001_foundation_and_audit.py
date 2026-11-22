"""Foundation schemas, identity tables, and MOD-15 append-only audit table.

Revision ID: 0001_foundation_and_audit
Revises:
Create Date: 2026-11-19 19:00:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0001_foundation_and_audit"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create foundation schemas, identity primitives, and append-only MOD-15 audit log."""
    op.execute("CREATE SCHEMA IF NOT EXISTS orbi_app")
    op.execute("CREATE SCHEMA IF NOT EXISTS langgraph_checkpoints")

    op.execute(
        """
        CREATE TABLE orbi_app.tenants (
            tenant_id UUID PRIMARY KEY,
            slug TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            tenant_kind TEXT NOT NULL CHECK (
                tenant_kind IN ('PERSONAL', 'HOUSEHOLD', 'ORGANIZATION_FUTURE')
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.users (
            user_id UUID PRIMARY KEY,
            handle TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.tenant_memberships (
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            user_id UUID NOT NULL REFERENCES orbi_app.users(user_id) ON DELETE CASCADE,
            role TEXT NOT NULL CHECK (role IN ('OWNER', 'MEMBER', 'VIEWER')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_id, user_id)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.audit_events (
            audit_event_id UUID PRIMARY KEY,
            tenant_id UUID REFERENCES orbi_app.tenants(tenant_id),
            correlation_id UUID NOT NULL,
            task_id UUID,
            interaction_id UUID,
            event_type TEXT NOT NULL,
            actor TEXT NOT NULL,
            outcome TEXT NOT NULL CHECK (
                outcome IN ('INFO', 'SUCCESS', 'DENIED', 'FAILURE')
            ),
            details JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_audit_events_correlation_created
            ON orbi_app.audit_events (correlation_id, created_at)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_audit_events_task_created
            ON orbi_app.audit_events (task_id, created_at)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_audit_events_event_type_created
            ON orbi_app.audit_events (event_type, created_at)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_audit_events_tenant_created
            ON orbi_app.audit_events (tenant_id, created_at)
        """
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION orbi_app.prevent_audit_mutation()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'orbi_app.audit_events is append-only; UPDATE and DELETE are prohibited';
        END;
        $$ LANGUAGE plpgsql
        """
    )

    op.execute(
        """
        CREATE TRIGGER trg_prevent_audit_mutation
            BEFORE UPDATE OR DELETE ON orbi_app.audit_events
            FOR EACH ROW EXECUTE FUNCTION orbi_app.prevent_audit_mutation()
        """
    )


def downgrade() -> None:
    """Drop MOD-15 audit trigger/table and foundation identity tables cleanly."""
    op.execute(
        "DROP TRIGGER IF EXISTS trg_prevent_audit_mutation ON orbi_app.audit_events"
    )
    op.execute("DROP FUNCTION IF EXISTS orbi_app.prevent_audit_mutation()")
    op.execute("DROP TABLE IF EXISTS orbi_app.audit_events")
    op.execute("DROP TABLE IF EXISTS orbi_app.tenant_memberships")
    op.execute("DROP TABLE IF EXISTS orbi_app.users")
    op.execute("DROP TABLE IF EXISTS orbi_app.tenants")
