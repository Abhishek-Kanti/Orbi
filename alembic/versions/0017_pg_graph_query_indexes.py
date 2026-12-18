"""MOD-10 M6.8 Productionization: Add validated PostgreSQL graph query indexes.

Revision ID: 0017_pg_graph_query_indexes
Revises: 0016_stage5_proj_lifecycle_ops
Create Date: 2026-12-17 00:00:00

Strictly additive, reversible index migration porting only the 8 production-justified
indexes validated during M6.8 Increment 2 (explicitly excluding the 3 benchmark-only
extended-query indexes for W-A3/W-B4/W-B5 that have zero production callers):

1. Covering B-tree edge traversal indexes (Index-Only Scan + SQL LATERAL degree capping):
   - ``idx_memory_edges_from_eid_cover (tenant_id, from_entity_id, edge_id) INCLUDE (predicate, to_entity_id)``
   - ``idx_memory_edges_to_eid_cover (tenant_id, to_entity_id, edge_id) INCLUDE (predicate, from_entity_id)``
2. Ordered provenance hydration indexes (eliminates sort passes on edge/assertion fetch):
   - ``idx_memory_edge_sources_edge_created (tenant_id, edge_id, created_at, memory_unit_id)``
   - ``idx_memory_entity_assertions_entity_created (tenant_id, entity_id, created_at, memory_unit_id)``
3. Tenant-scoped ``pg_trgm`` + ``btree_gin`` GIN indexes (selective substring seed lookup):
   - ``idx_memory_entities_eid_trgm``
   - ``idx_memory_entities_ckey_trgm``
   - ``idx_memory_entity_assertions_label_trgm``
   - ``idx_memory_entity_assertions_meta_ckey_trgm``

Rollback safety:
- ``downgrade()`` drops all 8 indexes cleanly with ``DROP INDEX IF EXISTS`` and leaves
  standard built-in PostgreSQL contrib extensions (``pg_trgm``, ``btree_gin``) intact.
- Zero table, column, constraint, or data mutations.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0017_pg_graph_query_indexes"
down_revision: Union[str, Sequence[str], None] = "0016_stage5_proj_lifecycle_ops"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Enable built-in pg_trgm/btree_gin extensions and create validated production graph indexes."""
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    op.execute("CREATE EXTENSION IF NOT EXISTS btree_gin")

    # 1. Covering B-tree edge indexes for SQL LATERAL / WITH RECURSIVE Index-Only Scans
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_edges_from_eid_cover
            ON orbi_memory.memory_edges (tenant_id, from_entity_id, edge_id)
            INCLUDE (predicate, to_entity_id)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_edges_to_eid_cover
            ON orbi_memory.memory_edges (tenant_id, to_entity_id, edge_id)
            INCLUDE (predicate, from_entity_id)
        """
    )

    # 2. Ordered provenance hydration indexes (matching ORDER BY created_at ASC, memory_unit_id ASC)
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_edge_sources_edge_created
            ON orbi_memory.memory_edge_sources (tenant_id, edge_id, created_at, memory_unit_id)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_entity_assertions_entity_created
            ON orbi_memory.memory_entity_assertions (tenant_id, entity_id, created_at, memory_unit_id)
        """
    )

    # 3. Tenant-scoped pg_trgm + btree_gin GIN indexes for selective substring seed lookup
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_entities_eid_trgm
            ON orbi_memory.memory_entities
            USING GIN (tenant_id, entity_id gin_trgm_ops)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_entities_ckey_trgm
            ON orbi_memory.memory_entities
            USING GIN (tenant_id, canonical_key gin_trgm_ops)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_entity_assertions_label_trgm
            ON orbi_memory.memory_entity_assertions
            USING GIN (tenant_id, label gin_trgm_ops)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_memory_entity_assertions_meta_ckey_trgm
            ON orbi_memory.memory_entity_assertions
            USING GIN (
                tenant_id,
                (COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) gin_trgm_ops
            )
        """
    )


def downgrade() -> None:
    """Drop all 8 M6.8 graph query indexes cleanly without touching table data or extensions."""
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_entity_assertions_meta_ckey_trgm")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_entity_assertions_label_trgm")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_entities_ckey_trgm")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_entities_eid_trgm")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_entity_assertions_entity_created")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_edge_sources_edge_created")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_edges_to_eid_cover")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_edges_from_eid_cover")
