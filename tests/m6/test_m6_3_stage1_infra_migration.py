"""M6.3 Stage 1 tests: pgvector extension, FTS search_tsv generation/scrubbing, and memory_embeddings constraints."""

from __future__ import annotations

from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.db.pool import DatabasePools


def _seed_tenant_user(db_pools: DatabasePools, *, slug_prefix: str) -> tuple[UUID, UUID]:
    tenant_id = uuid4()
    user_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Tenant {slug_prefix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"user-{user_id.hex[:8]}", "Stage1 User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )
    return tenant_id, user_id


def _cleanup_memory_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))


def _unit_vec_literal(hot_index: int, dims: int = 1024) -> str:
    vals = ["0"] * dims
    vals[hot_index] = "1"
    return "[" + ",".join(vals) + "]"


def test_m6_3_stage1_pgvector_extension_fts_column_and_embeddings_constraints(
    db_pools: DatabasePools,
) -> None:
    """Verify pgvector(1024) SQL casting, search_tsv auto-generation/scrubbing, and embedding space/tenant constraints."""
    tenant_a, user_a = _seed_tenant_user(db_pools, slug_prefix="m63s1a")
    tenant_b, _ = _seed_tenant_user(db_pools, slug_prefix="m63s1b")
    mem_id_1 = uuid4()
    mem_id_2 = uuid4()

    try:
        with db_pools.memory_connection() as conn:
            # 1. Verify pgvector extension is installed and HNSW/GIN indexes exist.
            ext_row = conn.execute(
                "SELECT extname FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            assert ext_row is not None and ext_row["extname"] == "vector"

            idx_rows = conn.execute(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE schemaname = 'orbi_memory'
                  AND indexname IN (
                      'idx_memory_units_search_tsv',
                      'idx_memory_units_embedding_sync',
                      'idx_memory_embeddings_space_lookup',
                      'idx_memory_embeddings_hnsw'
                  )
                """
            ).fetchall()
            assert {r["indexname"] for r in idx_rows} == {
                "idx_memory_units_search_tsv",
                "idx_memory_units_embedding_sync",
                "idx_memory_embeddings_space_lookup",
                "idx_memory_embeddings_hnsw",
            }

            # 2. Insert two memory units; verify default embedding_sync_state='PENDING' and search_tsv generation.
            for mid, summary, content, chash in (
                (mem_id_1, "Morning Espresso", "Alice brews dark roast espresso every morning", "hash-1"),
                (mem_id_2, "OCI VM Notes", "Primary compute node ocid1.instance.oc1.hyd.xyz987", "hash-2"),
            ):
                row = conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_units (
                        memory_unit_id,
                        tenant_id,
                        created_by_user_id,
                        owner_principal,
                        content,
                        summary,
                        content_hash,
                        trust_tier
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'user_explicit')
                    RETURNING embedding_sync_state, search_tsv::text AS tsv_text
                    """,
                    (mid, tenant_a, user_a, f"user:{user_a}", content, summary, chash),
                ).fetchone()
                assert row is not None
                assert row["embedding_sync_state"] == "PENDING"
                assert row["tsv_text"]

            # FTS query matches mem_id_1 cleanly
            fts_hit = conn.execute(
                """
                SELECT memory_unit_id, ts_rank_cd(search_tsv, websearch_to_tsquery('english', %s)) AS rank
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND search_tsv @@ websearch_to_tsquery('english', %s)
                ORDER BY rank DESC
                """,
                ("espresso morning", tenant_a, "espresso morning"),
            ).fetchall()
            assert [r["memory_unit_id"] for r in fts_hit] == [mem_id_1]

            # 3. Insert parameterized vector(1024) embeddings via psycopg3 zero-dep SQL casting.
            vec_1 = _unit_vec_literal(0)
            vec_2 = _unit_vec_literal(1)
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_embeddings (
                    embedding_id, tenant_id, memory_unit_id,
                    embedding_provider, embedding_model, embedding_config_hash,
                    embedding_dim, content_hash, embedding
                )
                VALUES (%s, %s, %s, 'stub', 'stub-hash-v1', 'cfg-v1', 1024, 'hash-1', %s::vector),
                       (%s, %s, %s, 'stub', 'stub-hash-v1', 'cfg-v1', 1024, 'hash-2', %s::vector)
                """,
                (uuid4(), tenant_a, mem_id_1, vec_1, uuid4(), tenant_a, mem_id_2, vec_2),
            )

            # Cosine distance (<=>) ranks exact vector match first (distance ~ 0.0).
            vec_hits = conn.execute(
                """
                SELECT memory_unit_id, 1.0 - (embedding <=> %s::vector) AS cosine_sim
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s
                  AND embedding_provider = 'stub'
                  AND embedding_model = 'stub-hash-v1'
                  AND embedding_config_hash = 'cfg-v1'
                ORDER BY embedding <=> %s::vector ASC
                """,
                (vec_1, tenant_a, vec_1),
            ).fetchall()
            assert vec_hits[0]["memory_unit_id"] == mem_id_1
            assert float(vec_hits[0]["cosine_sim"]) == pytest.approx(1.0, abs=1e-5)
            assert vec_hits[1]["memory_unit_id"] == mem_id_2
            assert float(vec_hits[1]["cosine_sim"]) == pytest.approx(0.0, abs=1e-5)

            # 4. Model/config isolation: inserting a second embedding space for same memory_unit_id is allowed,
            #    while duplicate (tenant, memory_unit, provider, model, config_hash) is rejected.
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_embeddings (
                    embedding_id, tenant_id, memory_unit_id,
                    embedding_provider, embedding_model, embedding_config_hash,
                    embedding_dim, content_hash, embedding
                )
                VALUES (%s, %s, %s, 'cohere', 'embed-english-v3.0', 'cfg-cohere-v1', 1024, 'hash-1', %s::vector)
                """,
                (uuid4(), tenant_a, mem_id_1, vec_2),
            )
            with pytest.raises(psycopg.errors.UniqueViolation):
                with conn.transaction():
                    conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_embeddings (
                            embedding_id, tenant_id, memory_unit_id,
                            embedding_provider, embedding_model, embedding_config_hash,
                            embedding_dim, content_hash, embedding
                        )
                        VALUES (%s, %s, %s, 'stub', 'stub-hash-v1', 'cfg-v1', 1024, 'hash-1', %s::vector)
                        """,
                        (uuid4(), tenant_a, mem_id_1, vec_1),
                    )

            # 5. Composite tenant FK prevents cross-tenant embedding reference.
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                with conn.transaction():
                    conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_embeddings (
                            embedding_id, tenant_id, memory_unit_id,
                            embedding_provider, embedding_model, embedding_config_hash,
                            embedding_dim, content_hash, embedding
                        )
                        VALUES (%s, %s, %s, 'stub', 'stub-hash-v1', 'cfg-v1', 1024, 'hash-1', %s::vector)
                        """,
                        (uuid4(), tenant_b, mem_id_1, vec_1),
                    )

            # 6. Invalid embedding_dim (!= 1024) and invalid embedding_sync_state are rejected.
            with pytest.raises(psycopg.errors.CheckViolation):
                with conn.transaction():
                    conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_embeddings (
                            embedding_id, tenant_id, memory_unit_id,
                            embedding_provider, embedding_model, embedding_config_hash,
                            embedding_dim, content_hash, embedding
                        )
                        VALUES (%s, %s, %s, 'ollama', 'nomic', 'cfg-768', 768, 'hash-1', %s::vector)
                        """,
                        (uuid4(), tenant_a, mem_id_1, vec_1),
                    )

            with pytest.raises(psycopg.errors.CheckViolation):
                with conn.transaction():
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET embedding_sync_state = 'INVALID_STATE'
                        WHERE memory_unit_id = %s
                        """,
                        (mem_id_1,),
                    )

            # 7. Scrubbing content=NULL and summary=NULL automatically clears generated search_tsv.
            scrubbed = conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET content = NULL, summary = NULL
                WHERE memory_unit_id = %s
                RETURNING search_tsv::text AS tsv_text
                """,
                (mem_id_1,),
            ).fetchone()
            assert scrubbed is not None
            assert scrubbed["tsv_text"] == ""
    finally:
        _cleanup_memory_tenant(db_pools, tenant_a)
        _cleanup_memory_tenant(db_pools, tenant_b)
