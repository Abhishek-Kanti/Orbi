"""MOD-10 M6.3 Stage 1: pgvector extension, PostgreSQL FTS search_tsv, and isolated memory_embeddings table.

Revision ID: 0009_hybrid_retrieval
Revises: 0008_memory_resolution
Create Date: 2026-11-22 01:30:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0009_hybrid_retrieval"
down_revision: Union[str, Sequence[str], None] = "0008_memory_resolution"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Enable pgvector, add FTS generated tsvector + embedding_sync_state, and create memory_embeddings."""
    # 1. Enable pgvector extension in PostgreSQL (requires pgvector/pgvector:pg16-alpine image).
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    # 2. Add PostgreSQL FTS stored generated column + embedding index status on memory_units.
    #    When deletion scrubs content=NULL and summary=NULL, PostgreSQL atomically clears search_tsv.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            ADD COLUMN search_tsv tsvector GENERATED ALWAYS AS (
                setweight(to_tsvector('english', coalesce(summary, '')), 'A') ||
                setweight(to_tsvector('english', coalesce(content, '')), 'B')
            ) STORED,
            ADD COLUMN embedding_sync_state TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                embedding_sync_state IN ('PENDING', 'INDEXED', 'FAILED_DLQ')
            )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_search_tsv
            ON orbi_memory.memory_units USING GIN (search_tsv)
            WHERE deletion_state = 'ACTIVE'
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_embedding_sync
            ON orbi_memory.memory_units (tenant_id, embedding_sync_state)
            WHERE deletion_state = 'ACTIVE'
        """
    )

    # 3. Create model/config-isolated vector table keyed per MemoryUnit version + embedding space.
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_embeddings (
            embedding_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            memory_unit_id UUID NOT NULL,
            embedding_provider TEXT NOT NULL CHECK (length(btrim(embedding_provider)) > 0),
            embedding_model TEXT NOT NULL CHECK (length(btrim(embedding_model)) > 0),
            embedding_config_hash TEXT NOT NULL CHECK (length(btrim(embedding_config_hash)) > 0),
            embedding_dim INTEGER NOT NULL DEFAULT 1024 CHECK (embedding_dim = 1024),
            content_hash TEXT NOT NULL CHECK (length(btrim(content_hash)) > 0),
            embedding vector(1024) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (
                tenant_id,
                memory_unit_id,
                embedding_provider,
                embedding_model,
                embedding_config_hash
            ),
            FOREIGN KEY (tenant_id, memory_unit_id)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_embeddings_space_lookup
            ON orbi_memory.memory_embeddings (
                tenant_id,
                embedding_provider,
                embedding_model,
                embedding_config_hash,
                memory_unit_id
            )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_embeddings_hnsw
            ON orbi_memory.memory_embeddings
            USING hnsw (embedding vector_cosine_ops)
        """
    )


def downgrade() -> None:
    """Revert M6.3 Stage 1 schema additions cleanly."""
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_embeddings_hnsw")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_embeddings_space_lookup")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_embeddings")

    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_units_embedding_sync")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_units_search_tsv")
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            DROP COLUMN IF EXISTS embedding_sync_state,
            DROP COLUMN IF EXISTS search_tsv
        """
    )
    op.execute("DROP EXTENSION IF EXISTS vector")
