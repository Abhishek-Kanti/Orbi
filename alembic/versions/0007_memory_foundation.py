"""MOD-10 M6.1 foundation: isolated orbi_memory schema, bitemporal catalog, and relational graph tables.

Revision ID: 0007_memory_foundation
Revises: 0006_task_trace_ids
Create Date: 2026-11-21 19:40:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0007_memory_foundation"
down_revision: Union[str, Sequence[str], None] = "0006_task_trace_ids"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create orbi_memory schema, memory catalog, outbox, deletion, and relational graph tables."""
    op.execute("CREATE SCHEMA IF NOT EXISTS orbi_memory")

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_units (
            memory_unit_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            created_by_user_id UUID NOT NULL,
            owner_principal TEXT NOT NULL,
            subject_entity_ids TEXT[] NOT NULL DEFAULT '{}'::text[],
            visibility_scope TEXT NOT NULL DEFAULT 'private_user' CHECK (
                visibility_scope IN ('private_user', 'shared_tenant', 'custom_acl')
            ),
            sharing_basis TEXT,
            is_sensitive BOOLEAN NOT NULL DEFAULT FALSE,
            content TEXT,
            summary TEXT,
            content_hash TEXT NOT NULL,
            source_provenance TEXT,
            corroborating_provenance JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(corroborating_provenance) = 'array'
            ),
            confirmation_count INTEGER NOT NULL DEFAULT 1 CHECK (confirmation_count >= 1),
            last_confirmed_at TIMESTAMPTZ,
            trust_tier TEXT NOT NULL CHECK (
                trust_tier IN ('user_explicit', 'system_verified', 'untrusted_external')
            ),
            confidence DOUBLE PRECISION NOT NULL DEFAULT 1.0 CHECK (
                confidence >= 0.0 AND confidence <= 1.0
            ),
            source_task_id UUID REFERENCES orbi_app.tasks(task_id) ON DELETE SET NULL,
            resolution_origin TEXT NOT NULL DEFAULT 'CREATE' CHECK (
                resolution_origin IN (
                    'CREATE',
                    'REINFORCE',
                    'REFINE',
                    'SUPERSEDE_SUCCESSION',
                    'SUPERSEDE_CORRECTION'
                )
            ),
            valid_from TIMESTAMPTZ NOT NULL DEFAULT now(),
            valid_to TIMESTAMPTZ,
            recorded_from TIMESTAMPTZ NOT NULL DEFAULT now(),
            recorded_to TIMESTAMPTZ,
            superseded_by UUID,
            deletion_state TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
                deletion_state IN (
                    'ACTIVE',
                    'REQUESTED',
                    'PENDING_PROPAGATION',
                    'COMPLETED',
                    'FAILED_REQUIRES_RECONCILIATION'
                )
            ),
            deleted_at TIMESTAMPTZ,
            deletion_request_id UUID,
            sync_state TEXT NOT NULL DEFAULT 'SYNCED' CHECK (
                sync_state IN ('PENDING_OUTBOX', 'SYNCED', 'FAILED_DLQ')
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, memory_unit_id),
            FOREIGN KEY (tenant_id, created_by_user_id)
                REFERENCES orbi_app.tenant_memberships(tenant_id, user_id),
            FOREIGN KEY (tenant_id, superseded_by)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id),
            CHECK (visibility_scope = 'private_user' OR sharing_basis IS NOT NULL),
            CHECK (valid_to IS NULL OR valid_to >= valid_from),
            CHECK (recorded_to IS NULL OR recorded_to >= recorded_from),
            CHECK (
                NOT (
                    deletion_state = 'ACTIVE'
                    AND recorded_to IS NULL
                    AND superseded_by IS NOT NULL
                )
            )
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_units_tenant_active
            ON orbi_memory.memory_units (tenant_id, deletion_state, recorded_to, created_at DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_tenant_owner_scope
            ON orbi_memory.memory_units (tenant_id, owner_principal, visibility_scope, deletion_state)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_bitemporal
            ON orbi_memory.memory_units (tenant_id, valid_from, valid_to, recorded_from, recorded_to)
            WHERE deletion_state = 'ACTIVE'
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_content_hash
            ON orbi_memory.memory_units (tenant_id, visibility_scope, content_hash)
            WHERE deletion_state = 'ACTIVE'
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_subject_entities
            ON orbi_memory.memory_units USING GIN (subject_entity_ids)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_resolution_candidates (
            candidate_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            created_by_user_id UUID NOT NULL,
            owner_principal TEXT NOT NULL,
            subject_entity_ids TEXT[] NOT NULL DEFAULT '{}'::text[],
            visibility_scope TEXT NOT NULL DEFAULT 'private_user' CHECK (
                visibility_scope IN ('private_user', 'shared_tenant', 'custom_acl')
            ),
            sharing_basis TEXT,
            is_sensitive BOOLEAN NOT NULL DEFAULT FALSE,
            proposed_content TEXT NOT NULL,
            proposed_summary TEXT NOT NULL DEFAULT '',
            proposed_valid_from TIMESTAMPTZ NOT NULL DEFAULT now(),
            proposed_valid_to TIMESTAMPTZ,
            original_source_provenance TEXT NOT NULL,
            original_trust_tier TEXT NOT NULL CHECK (
                original_trust_tier IN ('user_explicit', 'system_verified', 'untrusted_external')
            ),
            confidence DOUBLE PRECISION NOT NULL DEFAULT 0.5 CHECK (
                confidence >= 0.0 AND confidence <= 1.0
            ),
            conflicting_memory_unit_ids UUID[] NOT NULL DEFAULT '{}'::uuid[],
            proposed_outcome TEXT NOT NULL DEFAULT 'NEEDS_CLARIFICATION',
            interaction_id UUID REFERENCES orbi_app.interaction_requests(interaction_id) ON DELETE SET NULL,
            status TEXT NOT NULL DEFAULT 'PENDING_CLARIFICATION' CHECK (
                status IN (
                    'PENDING_CLARIFICATION',
                    'RESOLVED_COMMITTED',
                    'REJECTED_DISCARDED',
                    'EXPIRED'
                )
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            FOREIGN KEY (tenant_id, created_by_user_id)
                REFERENCES orbi_app.tenant_memberships(tenant_id, user_id),
            CHECK (proposed_valid_to IS NULL OR proposed_valid_to >= proposed_valid_from)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_resolution_candidates_tenant_status
            ON orbi_memory.memory_resolution_candidates (tenant_id, status, created_at DESC)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_deletion_requests (
            deletion_request_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            requested_by_user_id UUID NOT NULL,
            requested_by_principal TEXT NOT NULL,
            target_memory_unit_ids UUID[] NOT NULL,
            status TEXT NOT NULL DEFAULT 'REQUESTED' CHECK (
                status IN (
                    'REQUESTED',
                    'PENDING_PROPAGATION',
                    'COMPLETED',
                    'FAILED_REQUIRES_RECONCILIATION'
                )
            ),
            deletion_dependency_manifest JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(deletion_dependency_manifest) = 'object'
            ),
            pg_lexical_done BOOLEAN NOT NULL DEFAULT FALSE,
            vector_done BOOLEAN NOT NULL DEFAULT FALSE,
            graph_recomputed_done BOOLEAN NOT NULL DEFAULT FALSE,
            openfga_done BOOLEAN NOT NULL DEFAULT FALSE,
            last_error TEXT,
            completed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            FOREIGN KEY (tenant_id, requested_by_user_id)
                REFERENCES orbi_app.tenant_memberships(tenant_id, user_id)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_deletion_requests_tenant_status
            ON orbi_memory.memory_deletion_requests (tenant_id, status, created_at DESC)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_sync_outbox (
            event_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            memory_unit_id UUID NOT NULL,
            op_type TEXT NOT NULL CHECK (
                op_type IN ('UPSERT', 'METADATA_UPDATE', 'RETIRE_BELIEF', 'DELETE', 'ACL_UPDATE')
            ),
            payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(payload) = 'object'
            ),
            status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD_LETTERED')
            ),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            claimed_by_worker_id TEXT,
            locked_until TIMESTAMPTZ,
            last_error TEXT,
            processed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            FOREIGN KEY (tenant_id, memory_unit_id)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id) ON DELETE CASCADE
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_sync_outbox_pending
            ON orbi_memory.memory_sync_outbox (status, next_attempt_at, locked_until, created_at)
            WHERE status IN ('PENDING', 'PROCESSING')
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_sync_processed_events (
            consumer_name TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (consumer_name, idempotency_key)
        )
        """
    )

    # Relational knowledge graph tables (PostgreSQL-native, tenant-isolated, source-attributed)
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_entities (
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            entity_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            canonical_key TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_id, entity_id),
            CHECK (length(btrim(entity_id)) > 0),
            CHECK (length(btrim(entity_type)) > 0),
            CHECK (length(btrim(canonical_key)) > 0)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_entities_tenant_type_key
            ON orbi_memory.memory_entities (tenant_id, entity_type, canonical_key)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_entity_assertions (
            assertion_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL,
            entity_id TEXT NOT NULL,
            memory_unit_id UUID NOT NULL,
            label TEXT NOT NULL DEFAULT '',
            attributes JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(attributes) = 'object'
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, entity_id, memory_unit_id),
            FOREIGN KEY (tenant_id, entity_id)
                REFERENCES orbi_memory.memory_entities(tenant_id, entity_id) ON DELETE CASCADE,
            FOREIGN KEY (tenant_id, memory_unit_id)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id) ON DELETE CASCADE
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_entity_assertions_memory_unit
            ON orbi_memory.memory_entity_assertions (tenant_id, memory_unit_id)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_edges (
            edge_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            from_entity_id TEXT NOT NULL,
            predicate TEXT NOT NULL,
            to_entity_id TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, edge_id),
            UNIQUE (tenant_id, from_entity_id, predicate, to_entity_id),
            FOREIGN KEY (tenant_id, from_entity_id)
                REFERENCES orbi_memory.memory_entities(tenant_id, entity_id) ON DELETE CASCADE,
            FOREIGN KEY (tenant_id, to_entity_id)
                REFERENCES orbi_memory.memory_entities(tenant_id, entity_id) ON DELETE CASCADE,
            CHECK (length(btrim(predicate)) > 0)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_edges_from
            ON orbi_memory.memory_edges (tenant_id, from_entity_id, predicate)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_edges_to
            ON orbi_memory.memory_edges (tenant_id, to_entity_id, predicate)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_memory.memory_edge_sources (
            tenant_id UUID NOT NULL,
            edge_id UUID NOT NULL,
            memory_unit_id UUID NOT NULL,
            attributes JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(attributes) = 'object'
            ),
            valid_from TIMESTAMPTZ,
            valid_to TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (edge_id, memory_unit_id),
            FOREIGN KEY (tenant_id, edge_id)
                REFERENCES orbi_memory.memory_edges(tenant_id, edge_id) ON DELETE CASCADE,
            FOREIGN KEY (tenant_id, memory_unit_id)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id) ON DELETE CASCADE,
            CHECK (valid_to IS NULL OR valid_from IS NULL OR valid_to >= valid_from)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_edge_sources_memory_unit
            ON orbi_memory.memory_edge_sources (tenant_id, memory_unit_id)
        """
    )


def downgrade() -> None:
    """Drop all orbi_memory foundation tables and schema cleanly."""
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_edge_sources")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_edges")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_entity_assertions")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_entities")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_sync_processed_events")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_sync_outbox")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_deletion_requests")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_resolution_candidates")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_units")
    op.execute("DROP SCHEMA IF EXISTS orbi_memory")
