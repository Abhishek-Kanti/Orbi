-- Orbi M6.8 Increment 2 — Benchmark-only indexes for pg_tuned.
-- Applied ONLY to bench-pg-tuned after canonical dataset loading (timed separately).
-- Never modifies production Alembic migrations or bench-pg-current.

CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- ---------------------------------------------------------------------------
-- A. Seed lookup trigram GIN indexes (tenant-scoped via btree_gin)
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_bench_entities_eid_trgm
    ON orbi_memory.memory_entities
    USING GIN (tenant_id, entity_id gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_bench_entities_ckey_trgm
    ON orbi_memory.memory_entities
    USING GIN (tenant_id, canonical_key gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_bench_assertions_label_trgm
    ON orbi_memory.memory_entity_assertions
    USING GIN (tenant_id, label gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_bench_assertions_meta_ckey_trgm
    ON orbi_memory.memory_entity_assertions
    USING GIN (tenant_id, (COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) gin_trgm_ops);

-- Supports benchmark-only property-filtered lookup (W-A3)
CREATE INDEX IF NOT EXISTS idx_bench_assertions_attrs_gin
    ON orbi_memory.memory_entity_assertions
    USING GIN (attributes jsonb_path_ops);

-- ---------------------------------------------------------------------------
-- B. Covering traversal & provenance B-tree indexes
-- ---------------------------------------------------------------------------
-- Exact edge_id ASC covering indexes enabling SQL LATERAL Index-Only Scans with LIMIT
CREATE INDEX IF NOT EXISTS idx_bench_edges_from_eid_cover
    ON orbi_memory.memory_edges (tenant_id, from_entity_id, edge_id)
    INCLUDE (predicate, to_entity_id);

CREATE INDEX IF NOT EXISTS idx_bench_edges_to_eid_cover
    ON orbi_memory.memory_edges (tenant_id, to_entity_id, edge_id)
    INCLUDE (predicate, from_entity_id);

-- Predicate-leading covering indexes specified in M6.8 §4.2.B (accelerates W-B4, W-B5, W-C4)
CREATE INDEX IF NOT EXISTS idx_bench_edges_from_pred_cover
    ON orbi_memory.memory_edges (tenant_id, from_entity_id, predicate, to_entity_id, edge_id);

CREATE INDEX IF NOT EXISTS idx_bench_edges_to_pred_cover
    ON orbi_memory.memory_edges (tenant_id, to_entity_id, predicate, from_entity_id, edge_id);

-- Provenance fetch index matching ORDER BY created_at ASC, memory_unit_id ASC (verified in 0007)
CREATE INDEX IF NOT EXISTS idx_bench_edge_sources_edge_cover
    ON orbi_memory.memory_edge_sources (tenant_id, edge_id, created_at, memory_unit_id);

-- Assertion fetch index matching ORDER BY entity_id ASC, created_at ASC, memory_unit_id ASC
CREATE INDEX IF NOT EXISTS idx_bench_assertions_entity_cover
    ON orbi_memory.memory_entity_assertions (tenant_id, entity_id, created_at, memory_unit_id);

ANALYZE orbi_memory.memory_entities;
ANALYZE orbi_memory.memory_entity_assertions;
ANALYZE orbi_memory.memory_edges;
ANALYZE orbi_memory.memory_edge_sources;
ANALYZE orbi_memory.memory_units;
