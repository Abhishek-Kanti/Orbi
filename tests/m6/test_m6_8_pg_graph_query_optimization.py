"""M6.8 Productionization Tests: PostgreSQL Graph Query Optimizations & Migration 0017.

Real PostgreSQL + OpenFGA integration tests verifying:
1. Migration ``0017_pg_graph_query_indexes`` upgrade/downgrade/upgrade reversibility and index validity.
2. Exact bit-for-bit parity between legacy (pre-M6.8) SQL and optimized production
   ``PostgresKnowledgeGraphQueryAdapter`` across seed discovery (structural, ``_orbi_meta``,
   Option 1A legacy, assertion label, LIKE escapes) and traversals (1..4 hops, single/multi-seed,
   high-degree hubs, ``max_edges``, deterministic ``edge_id ASC`` tie-breaking, self-loops,
   directed cycles, ``>= 18`` parallel predicates fallback, and multi-source provenance).
3. Cross-tenant isolation under colliding ``entity_id`` strings.
4. Phase B OpenFGA + ``BranchAuthzFilter`` unauthorized intermediate bridge-path protection
   and Option 1A structural metadata redaction.
5. Deletion, retirement, multi-source survival, and M6.7 projection lifecycle compatibility.
6. Multi-threaded concurrent reads and writes with zero deadlocks or errors.
7. Real ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` plan verification confirming covering
   edge indexes and ``pg_trgm`` GIN indexes are selected by PostgreSQL.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ORBI_ASSERTION_META_KEY,
    REDACTED_CANONICAL_KEY,
    BranchAuthzFilter,
    DeletionState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphRetrievalBranch,
    GraphSeedCandidate,
    GraphTraversalQuery,
    MemoryAuthContext,
    MemoryFoundationStore,
    PostgresAuthoritativeGraphFactStore,
    PostgresKnowledgeGraphQueryAdapter,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawGraphSubgraph,
    RetrievalBranchRequest,
    StubEmbeddingAdapter,
    TrustTier,
    VisibilityScope,
    authorize_and_reconstruct_graph,
    authorize_seed_candidates,
)
from orbi.modules.mod10_memory.graph_pg import (
    _build_lateral_hop_sql,
    _build_recursive_lateral_traversal_sql,
    _build_seed_entities_sql,
    _build_seed_label_sql,
    _escape_like,
    _extract_assertion_meta_and_clean_attrs,
    _term_matches_structural_value,
)
from orbi.modules.mod15_audit import AuditService

_REPO_ROOT = Path(__file__).resolve().parents[2]

_EXPECTED_0017_INDEXES: tuple[str, ...] = (
    "idx_memory_edges_from_eid_cover",
    "idx_memory_edges_to_eid_cover",
    "idx_memory_edge_sources_edge_created",
    "idx_memory_entity_assertions_entity_created",
    "idx_memory_entities_eid_trgm",
    "idx_memory_entities_ckey_trgm",
    "idx_memory_entity_assertions_label_trgm",
    "idx_memory_entity_assertions_meta_ckey_trgm",
)


class _LegacyPostgresKnowledgeGraphQueryAdapter:
    """Verbatim pre-M6.8 SQL reference adapter for exact parity testing."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        if limit < 1:
            raise ValueError("limit must be >= 1")

        candidates: list[GraphSeedCandidate] = []
        seen_explicit: set[str] = set()
        for sid in explicit_entity_ids:
            cleaned = sid.strip()
            if cleaned and cleaned not in seen_explicit:
                seen_explicit.add(cleaned)
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=cleaned,
                        source_memory_unit_ids=(),
                        match_basis="explicit_subject_id",
                        requires_all_sources_authorized=False,
                    )
                )

        clean_terms: list[str] = []
        seen_terms: set[str] = set()
        for raw in terms:
            t = raw.strip()
            tl = t.lower()
            if len(t) >= 2 and tl not in seen_terms:
                seen_terms.add(tl)
                clean_terms.append(t)
        clean_terms = clean_terms[:16]

        if not clean_terms:
            return tuple(candidates[:limit])

        with self._pools.memory_connection() as conn:
            ent_predicates: list[str] = []
            ent_params: list[Any] = [tenant_id]
            meta_predicates: list[str] = []
            meta_params: list[Any] = [tenant_id]
            for term in clean_terms:
                norm_key = term.lower().replace(" ", "_")
                pat = f"%{_escape_like(term)}%"
                pat_key = f"%{_escape_like(norm_key)}%"
                ent_predicates.append(
                    "(lower(entity_id) = lower(%s) OR lower(canonical_key) = lower(%s) "
                    "OR canonical_key ILIKE %s ESCAPE '\\' OR entity_id ILIKE %s ESCAPE '\\')"
                )
                ent_params.extend([term, norm_key, pat_key, pat])

                meta_predicates.append(
                    "(lower(COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) = lower(%s) "
                    "OR lower(COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')) = lower(%s) "
                    "OR COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '') ILIKE %s ESCAPE '\\' "
                    "OR COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '') ILIKE %s ESCAPE '\\')"
                )
                meta_params.extend([term, norm_key, pat_key, pat])

            ent_rows = conn.execute(
                f"""
                SELECT entity_id, canonical_key
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s
                  AND ({" OR ".join(ent_predicates)})
                ORDER BY entity_id ASC
                LIMIT %s
                """,
                (*ent_params, max(limit * 2, 50)),
            ).fetchall()

            meta_rows = conn.execute(
                f"""
                SELECT DISTINCT entity_id
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s
                  AND ({" OR ".join(meta_predicates)})
                ORDER BY entity_id ASC
                LIMIT %s
                """,
                (*meta_params, max(limit * 2, 50)),
            ).fetchall()

            structural_entity_map: dict[str, str] = {
                str(r["entity_id"]): str(r["canonical_key"]) for r in ent_rows
            }
            for mr in meta_rows:
                structural_entity_map.setdefault(str(mr["entity_id"]), "")

            if structural_entity_map:
                all_struct_assertions = conn.execute(
                    """
                    SELECT entity_id, memory_unit_id, attributes
                    FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s
                      AND entity_id = ANY(%s)
                    ORDER BY entity_id ASC, created_at ASC, memory_unit_id ASC
                    """,
                    (tenant_id, list(structural_entity_map.keys())),
                ).fetchall()

                assertions_by_eid: dict[str, list[tuple[UUID, str | None]]] = {}
                for ar in all_struct_assertions:
                    _, _, asserted_key = _extract_assertion_meta_and_clean_attrs(ar["attributes"])
                    assertions_by_eid.setdefault(str(ar["entity_id"]), []).append(
                        (ar["memory_unit_id"], asserted_key)
                    )

                for eid in sorted(structural_entity_map.keys()):
                    all_rows = assertions_by_eid.get(eid, [])
                    if not all_rows:
                        continue
                    table_ckey = structural_entity_map[eid]
                    eid_matched = any(_term_matches_structural_value(t, eid) for t in clean_terms)
                    table_ckey_matched = bool(table_ckey) and any(
                        _term_matches_structural_value(t, table_ckey) for t in clean_terms
                    )
                    meta_matching_mids: list[UUID] = []
                    has_legacy_assertion = False
                    for mid, asserted_key in all_rows:
                        if asserted_key is None:
                            has_legacy_assertion = True
                            continue
                        key_matches = any(
                            _term_matches_structural_value(t, asserted_key) for t in clean_terms
                        )
                        if eid_matched or key_matches:
                            meta_matching_mids.append(mid)

                    if meta_matching_mids:
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=tuple(dict.fromkeys(meta_matching_mids)),
                                match_basis="structural_key",
                                requires_all_sources_authorized=False,
                            )
                        )
                    elif has_legacy_assertion and (eid_matched or table_ckey_matched):
                        all_mids = tuple(dict.fromkeys(mid for mid, _ in all_rows))
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=all_mids,
                                match_basis="structural_key",
                                requires_all_sources_authorized=True,
                            )
                        )

            lbl_predicates: list[str] = []
            lbl_params: list[Any] = [tenant_id]
            for term in clean_terms:
                pat = f"%{_escape_like(term)}%"
                lbl_predicates.append("a.label ILIKE %s ESCAPE '\\'")
                lbl_params.append(pat)

            lbl_rows = conn.execute(
                f"""
                SELECT a.entity_id, a.memory_unit_id
                FROM orbi_memory.memory_entity_assertions a
                WHERE a.tenant_id = %s
                  AND ({" OR ".join(lbl_predicates)})
                ORDER BY a.entity_id ASC, a.memory_unit_id ASC
                LIMIT %s
                """,
                (*lbl_params, max(limit * 4, 100)),
            ).fetchall()

            lbl_mids_by_eid: dict[str, list[UUID]] = {}
            for r in lbl_rows:
                lbl_mids_by_eid.setdefault(str(r["entity_id"]), []).append(r["memory_unit_id"])
            for eid, mids in lbl_mids_by_eid.items():
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=eid,
                        source_memory_unit_ids=tuple(dict.fromkeys(mids)),
                        match_basis="assertion_label",
                        requires_all_sources_authorized=False,
                    )
                )

        return tuple(candidates)

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        seeds = tuple(dict.fromkeys(s.strip() for s in query.seed_entity_ids if s and s.strip()))
        if not seeds:
            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        truncated = False
        with self._pools.memory_connection() as conn:
            frontier: set[str] = set(seeds)
            visited_entities: set[str] = set(seeds)
            candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}

            for _hop in range(query.max_hops):
                if not frontier or len(candidate_edge_rows) >= query.max_edges:
                    if frontier and len(candidate_edge_rows) >= query.max_edges:
                        truncated = True
                    break

                frontier_list = sorted(frontier)
                rows = conn.execute(
                    """
                    SELECT edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                    FROM orbi_memory.memory_edges
                    WHERE tenant_id = %s
                      AND (from_entity_id = ANY(%s) OR to_entity_id = ANY(%s))
                    ORDER BY edge_id ASC
                    """,
                    (tenant_id, frontier_list, frontier_list),
                ).fetchall()

                degree_used: dict[str, int] = {}
                next_frontier: set[str] = set()
                for row in rows:
                    edge_id = row["edge_id"]
                    if edge_id in candidate_edge_rows:
                        continue
                    if len(candidate_edge_rows) >= query.max_edges:
                        truncated = True
                        break

                    from_id = str(row["from_entity_id"])
                    to_id = str(row["to_entity_id"])
                    frontier_endpoints = [ep for ep in (from_id, to_id) if ep in frontier]
                    if frontier_endpoints and all(
                        degree_used.get(ep, 0) >= query.max_degree_per_node
                        for ep in frontier_endpoints
                    ):
                        truncated = True
                        continue

                    for ep in frontier_endpoints:
                        degree_used[ep] = degree_used.get(ep, 0) + 1

                    candidate_edge_rows[edge_id] = row
                    for endpoint in (from_id, to_id):
                        if endpoint not in visited_entities:
                            visited_entities.add(endpoint)
                            next_frontier.add(endpoint)

                frontier = next_frontier

            edge_sources_by_id: dict[UUID, list[RawEdgeSource]] = {}
            if candidate_edge_rows:
                edge_source_rows = conn.execute(
                    """
                    SELECT edge_id, memory_unit_id, attributes, valid_from, valid_to
                    FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s
                      AND edge_id = ANY(%s)
                    ORDER BY created_at ASC, memory_unit_id ASC
                    """,
                    (tenant_id, list(candidate_edge_rows.keys())),
                ).fetchall()
                for sr in edge_source_rows:
                    edge_sources_by_id.setdefault(sr["edge_id"], []).append(
                        RawEdgeSource(
                            edge_id=sr["edge_id"],
                            memory_unit_id=sr["memory_unit_id"],
                            attributes=dict(sr["attributes"] or {}),
                            valid_from=sr["valid_from"],
                            valid_to=sr["valid_to"],
                        )
                    )

            entity_rows = conn.execute(
                """
                SELECT tenant_id, entity_id, entity_type, canonical_key
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                ORDER BY entity_id ASC
                """,
                (tenant_id, list(visited_entities)),
            ).fetchall()

            assertion_rows = conn.execute(
                """
                SELECT entity_id, memory_unit_id, label, attributes
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                ORDER BY created_at ASC, memory_unit_id ASC
                """,
                (tenant_id, list(visited_entities)),
            ).fetchall()

        assertions_by_entity: dict[str, list[RawEntityAssertion]] = {}
        for ar in assertion_rows:
            clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
                ar["attributes"]
            )
            assertions_by_entity.setdefault(str(ar["entity_id"]), []).append(
                RawEntityAssertion(
                    entity_id=str(ar["entity_id"]),
                    memory_unit_id=ar["memory_unit_id"],
                    label=str(ar["label"] or ""),
                    attributes=clean_attrs,
                    asserted_entity_type=asserted_type,
                    asserted_canonical_key=asserted_key,
                )
            )

        raw_entities = tuple(
            RawEntityProfileRecord(
                tenant_id=er["tenant_id"],
                entity_id=str(er["entity_id"]),
                entity_type=str(er["entity_type"]),
                canonical_key=str(er["canonical_key"]),
                assertions=tuple(assertions_by_entity.get(str(er["entity_id"]), ())),
                total_assertion_count=len(assertions_by_entity.get(str(er["entity_id"]), ())),
                assertions_complete=True,
            )
            for er in entity_rows
        )

        raw_edges = tuple(
            RawEdgeRecord(
                edge_id=eid,
                tenant_id=er["tenant_id"],
                from_entity_id=str(er["from_entity_id"]),
                predicate=str(er["predicate"]),
                to_entity_id=str(er["to_entity_id"]),
                sources=tuple(edge_sources_by_id.get(eid, ())),
            )
            for eid, er in candidate_edge_rows.items()
        )

        return RawGraphSubgraph(
            seed_entity_ids=seeds,
            entities=raw_entities,
            edges=raw_edges,
            truncated=truncated,
        )


def _seed_tenant(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    users: list[tuple[UUID, str, str]],
) -> UUID:
    tenant_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
        )
        for uid, handle, role in users:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{handle}-{uid.hex[:8]}", handle),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, role),
            )
    return tenant_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))


def _insert_memory_unit(
    conn: Any,
    *,
    tenant_id: UUID,
    owner_principal: str,
    visibility_scope: str = "shared_tenant",
    content: str = "Synthetic graph unit",
) -> UUID:
    unit_id = uuid4()
    owner_user_id = UUID(owner_principal.split(":", 1)[1])
    sharing_basis = None if visibility_scope == "private_user" else f"test_{visibility_scope}"
    now = datetime.now(timezone.utc)
    conn.execute(
        """
        INSERT INTO orbi_memory.memory_units (
            memory_unit_id, tenant_id, created_by_user_id, owner_principal,
            visibility_scope, sharing_basis, is_sensitive,
            content, content_hash, trust_tier, confidence,
            resolution_origin, valid_from, recorded_from,
            deletion_state, source_version, sync_state, embedding_sync_state
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, FALSE,
            %s, %s, 'user_explicit', 0.95,
            'CREATE', %s, %s,
            'ACTIVE', 1, 'SYNCED', 'INDEXED'
        )
        """,
        (
            unit_id,
            tenant_id,
            owner_user_id,
            owner_principal,
            visibility_scope,
            sharing_basis,
            content,
            unit_id.hex,
            now,
            now,
        ),
    )
    return unit_id


def _extract_plan_metrics(plan_root: Mapping[str, Any]) -> dict[str, Any]:
    indexes_used: list[str] = []
    node_types: list[str] = []
    seq_scans: list[str] = []

    def _walk(node: Mapping[str, Any]) -> None:
        ntype = str(node.get("Node Type", ""))
        node_types.append(ntype)
        if "Index Name" in node:
            indexes_used.append(str(node["Index Name"]))
        if ntype == "Seq Scan":
            seq_scans.append(str(node.get("Relation Name", "")))
        for child in node.get("Plans", ()):
            _walk(child)

    _walk(plan_root)
    return {
        "indexes_used": indexes_used,
        "node_types": node_types,
        "seq_scans": seq_scans,
        "root_actual_rows": int(plan_root.get("Actual Rows", 0)),
        "shared_hit_blocks": int(plan_root.get("Shared Hit Blocks", 0)),
        "shared_read_blocks": int(plan_root.get("Shared Read Blocks", 0)),
    }


def _alembic_config(database_url: str) -> Config:
    cfg = Config(str(_REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(_REPO_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", database_url)
    return cfg


def _get_existing_0017_indexes(db_pools: DatabasePools) -> dict[str, bool]:
    with db_pools.memory_connection() as conn:
        rows = conn.execute(
            """
            SELECT c.relname AS index_name, i.indisvalid
            FROM pg_class c
            JOIN pg_index i ON i.indexrelid = c.oid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'orbi_memory'
              AND c.relname = ANY(%s)
            ORDER BY c.relname ASC
            """,
            (list(_EXPECTED_0017_INDEXES),),
        ).fetchall()
    return {str(r["index_name"]): bool(r["indisvalid"]) for r in rows}


# =====================================================================
# 1. Migration 0017 Reversibility & Validity
# =====================================================================


def test_migration_0017_upgrade_downgrade_upgrade_roundtrip(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify Migration 0017 creates all 8 valid indexes, downgrades cleanly to 0016, and re-upgrades."""
    cfg = _alembic_config(m0_settings.sqlalchemy_database_url)

    # 1. Verify current head is 0017 and all 8 indexes exist and are valid.
    with db_pools.app_connection() as conn:
        rev = conn.execute("SELECT version_num FROM orbi_app.alembic_version").fetchone()
        assert rev is not None and rev["version_num"] == "0017_pg_graph_query_indexes"
        exts = {
            str(r["extname"])
            for r in conn.execute(
                "SELECT extname FROM pg_extension WHERE extname IN ('pg_trgm', 'btree_gin')"
            ).fetchall()
        }
        assert exts == {"pg_trgm", "btree_gin"}

    before_indexes = _get_existing_0017_indexes(db_pools)
    assert set(before_indexes.keys()) == set(_EXPECTED_0017_INDEXES)
    assert all(before_indexes.values())

    # 2. Downgrade to 0016, confirm all 8 indexes are dropped, then always restore to 0017.
    try:
        command.downgrade(cfg, "0016_stage5_proj_lifecycle_ops")
        after_downgrade = _get_existing_0017_indexes(db_pools)
        assert after_downgrade == {}, f"Expected all 0017 indexes dropped, found: {after_downgrade}"
        with db_pools.app_connection() as conn:
            rev_down = conn.execute("SELECT version_num FROM orbi_app.alembic_version").fetchone()
            assert rev_down is not None and rev_down["version_num"] == "0016_stage5_proj_lifecycle_ops"
    finally:
        command.upgrade(cfg, "0017_pg_graph_query_indexes")

    # 3. Verify all 8 indexes are back and valid after re-upgrade.
    after_reupgrade = _get_existing_0017_indexes(db_pools)
    assert set(after_reupgrade.keys()) == set(_EXPECTED_0017_INDEXES)
    assert all(after_reupgrade.values())
    with db_pools.app_connection() as conn:
        rev_up = conn.execute("SELECT version_num FROM orbi_app.alembic_version").fetchone()
        assert rev_up is not None and rev_up["version_num"] == "0017_pg_graph_query_indexes"


# =====================================================================
# 2. Seed Discovery Parity (Structural, _orbi_meta, Legacy 1A, Labels, Escapes)
# =====================================================================


def test_seed_lookup_exact_parity_structural_meta_legacy_label_and_like_escapes(
    db_pools: DatabasePools,
) -> None:
    """Production pg_trgm-indexable seed lookup must match legacy SQL bit-for-bit."""
    u_owner = uuid4()
    tid = _seed_tenant(db_pools, slug_prefix="m68seed", users=[(u_owner, "owner", "OWNER")])
    owner_principal = format_ref("user", u_owner)
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    legacy = _LegacyPostgresKnowledgeGraphQueryAdapter(db_pools)
    prod = PostgresKnowledgeGraphQueryAdapter(db_pools)

    try:
        with db_pools.memory_connection() as conn:
            u1 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U1")
            u2 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U2")
            u3 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U3")
            u4 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U4")

            # Entity 1: Modern _orbi_meta structural provenance + space-normalized canonical_key
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u1,
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="person:alice_vance",
                        entity_type="person",
                        canonical_key="alice_vance",
                        label="Alice Vance (Principal Architect)",
                        attributes={"department": "Core Infra"},
                    )
                ],
                graph_edges=[],
            )
            # Entity 2: Multi-assertion entity where U2 has _orbi_meta and U3 asserts distinct canonical_key
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u2,
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="project:orbi_phoenix",
                        entity_type="project",
                        canonical_key="orbi_phoenix_v1",
                        label="Phoenix Initiative",
                        attributes={},
                    )
                ],
                graph_edges=[],
            )
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u3,
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="project:orbi_phoenix",
                        entity_type="project",
                        canonical_key="solar_flare_alias",
                        label="Solar Alias Label",
                        attributes={},
                    )
                ],
                graph_edges=[],
            )
            # Entity 3: Option 1A legacy assertion (no _orbi_meta) -> requires_all_sources_authorized=True
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                VALUES (%s, 'concept:legacy_vault', 'concept', 'legacy_vault_key')
                """,
                (tid,),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions
                    (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                VALUES
                    (%s, %s, 'concept:legacy_vault', %s, 'Old Vault Label', '{}'::jsonb),
                    (%s, %s, 'concept:legacy_vault', %s, 'Second Legacy Label', '{}'::jsonb)
                """,
                (uuid4(), tid, u1, uuid4(), tid, u2),
            )
            # Entity 4: Special LIKE metacharacters (%, _, \)
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u4,
                graph_entities=[
                    GraphEntityAssertionInput(
                        entity_id="metric:100%_uptime_sla\\prod",
                        entity_type="concept",
                        canonical_key="100%_uptime_sla\\prod",
                        label="100% Uptime_SLA\\Prod Target",
                        attributes={},
                    ),
                    GraphEntityAssertionInput(
                        entity_id="metric:1000_uptime_other",
                        entity_type="concept",
                        canonical_key="1000_uptime_other",
                        label="1000 Uptime Other Target",
                        attributes={},
                    ),
                ],
                graph_edges=[],
            )
            # Entity 5: Edge-only entity with ZERO assertions (must fail closed)
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key)
                VALUES (%s, 'ghost:no_assertions_entity', 'concept', 'no_assertions_key')
                """,
                (tid,),
            )

        test_cases: list[tuple[Sequence[str], Sequence[str], int]] = [
            (["Alice Vance"], (), 25),
            (["alice_vance"], ("person:alice_vance", " person:alice_vance "), 25),
            (["solar_flare_alias"], (), 25),
            (["Phoenix", "Solar Alias"], (), 25),
            (["legacy_vault"], (), 25),
            (["legacy vault key"], (), 25),
            (["100%"], (), 25),
            (["uptime_sla\\prod"], (), 25),
            (["no_assertions"], (), 25),
            (["a", "  "], ("explicit:only_one",), 1),
            (["Principal Architect", "NonexistentTerm"], (), 10),
        ]

        for terms, explicit_ids, limit in test_cases:
            expected = legacy.find_seed_entities(
                tenant_id=tid, terms=terms, explicit_entity_ids=explicit_ids, limit=limit
            )
            actual = prod.find_seed_entities(
                tenant_id=tid, terms=terms, explicit_entity_ids=explicit_ids, limit=limit
            )
            assert actual == expected, (
                f"Seed parity mismatch for terms={terms}, explicit={explicit_ids}: "
                f"actual={actual} != expected={expected}"
            )

        # Spot-check Option 1A legacy rule and LIKE escaping semantics explicitly
        legacy_hits = prod.find_seed_entities(tenant_id=tid, terms=["legacy_vault_key"])
        struct_hits = [c for c in legacy_hits if c.match_basis == "structural_key"]
        assert len(struct_hits) == 1
        assert struct_hits[0].requires_all_sources_authorized is True
        assert set(struct_hits[0].source_memory_unit_ids) == {u1, u2}

        pct_hits = prod.find_seed_entities(tenant_id=tid, terms=["100%"])
        assert all(c.entity_id == "metric:100%_uptime_sla\\prod" for c in pct_hits)
        assert len(pct_hits) >= 2  # structural + assertion_label

        # Edge-only entity must fail closed
        assert prod.find_seed_entities(tenant_id=tid, terms=["no_assertions"]) == ()
    finally:
        _cleanup_tenant(db_pools, tid)


# =====================================================================
# 3. Traversal Parity (1..4 Hops, Hubs, Cycles, Self-Loops, >=18 Parallel Predicates)
# =====================================================================


def test_traversal_exact_parity_1_to_4_hops_hubs_cycles_self_loops_and_parallel_predicates(
    db_pools: DatabasePools,
) -> None:
    """Production LATERAL / WITH RECURSIVE traversal must match legacy SQL bit-for-bit."""
    u_owner = uuid4()
    tid = _seed_tenant(db_pools, slug_prefix="m68trav", users=[(u_owner, "owner", "OWNER")])
    owner_principal = format_ref("user", u_owner)
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    legacy = _LegacyPostgresKnowledgeGraphQueryAdapter(db_pools)
    prod = PostgresKnowledgeGraphQueryAdapter(db_pools)
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    try:
        with db_pools.memory_connection() as conn:
            u1 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U1")
            u2 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U2")
            u3 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U3")

            # A. 4-hop chain + directed cycle + multi-source edge (3 independent sources!)
            assertions_a = [
                GraphEntityAssertionInput(
                    entity_id=f"chain:n{i}",
                    entity_type="concept",
                    canonical_key=f"chain_n{i}",
                    label=f"Chain Node {i}",
                )
                for i in range(6)
            ]
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u1,
                graph_entities=assertions_a,
                graph_edges=[
                    GraphEdgeInput(
                        from_entity_id="chain:n0",
                        predicate="related_to",
                        to_entity_id="chain:n1",
                        attributes={"src": "u1"},
                        valid_from=t0,
                        valid_to=t0 + timedelta(days=30),
                    ),
                    GraphEdgeInput(from_entity_id="chain:n1", predicate="depends_on", to_entity_id="chain:n2"),
                    GraphEdgeInput(from_entity_id="chain:n2", predicate="depends_on", to_entity_id="chain:n3"),
                    GraphEdgeInput(from_entity_id="chain:n3", predicate="depends_on", to_entity_id="chain:n4"),
                    GraphEdgeInput(from_entity_id="chain:n4", predicate="depends_on", to_entity_id="chain:n5"),
                    # Cycle back from n2 -> n0 and bidirectional n1 -> n0
                    GraphEdgeInput(from_entity_id="chain:n2", predicate="blocks", to_entity_id="chain:n0"),
                    GraphEdgeInput(from_entity_id="chain:n1", predicate="owns", to_entity_id="chain:n0"),
                ],
            )
            # Attach two MORE independent sources to the SAME logical edge (chain:n0, related_to, chain:n1)
            for idx, (uid, delta_days) in enumerate(((u2, 60), (u3, 90)), start=2):
                fact_store.write_unit_facts(
                    conn,
                    tenant_id=tid,
                    memory_unit_id=uid,
                    graph_entities=[],
                    graph_edges=[
                        GraphEdgeInput(
                            from_entity_id="chain:n0",
                            predicate="related_to",
                            to_entity_id="chain:n1",
                            attributes={"src": f"u{idx}"},
                            valid_from=t0 + timedelta(days=delta_days),
                            valid_to=None,
                        )
                    ],
                )

            # B. High-degree hub (120 incident edges: 60 outgoing + 60 incoming) + self-loops!
            hub_assertions = [
                GraphEntityAssertionInput(
                    entity_id="hub:center",
                    entity_type="project",
                    canonical_key="hub_center",
                    label="Hub Center",
                )
            ] + [
                GraphEntityAssertionInput(
                    entity_id=f"hub:leaf_{i:03d}",
                    entity_type="concept",
                    canonical_key=f"hub_leaf_{i:03d}",
                    label=f"Hub Leaf {i:03d}",
                )
                for i in range(120)
            ]
            hub_edges = [
                GraphEdgeInput(from_entity_id="hub:center", predicate="references", to_entity_id="hub:center"),
                GraphEdgeInput(from_entity_id="hub:center", predicate="depends_on", to_entity_id="hub:center"),
            ]
            for i in range(60):
                hub_edges.append(
                    GraphEdgeInput(
                        from_entity_id="hub:center",
                        predicate="related_to",
                        to_entity_id=f"hub:leaf_{i:03d}",
                    )
                )
            for i in range(60, 120):
                hub_edges.append(
                    GraphEdgeInput(
                        from_entity_id=f"hub:leaf_{i:03d}",
                        predicate="belongs_to",
                        to_entity_id="hub:center",
                    )
                )
            # Connect first 10 hub leaves into hop-2 leaves
            for i in range(10):
                hub_assertions.append(
                    GraphEntityAssertionInput(
                        entity_id=f"hub:hop2_{i:03d}",
                        entity_type="concept",
                        canonical_key=f"hub_hop2_{i:03d}",
                        label=f"Hub Hop2 {i:03d}",
                    )
                )
                hub_edges.append(
                    GraphEdgeInput(
                        from_entity_id=f"hub:leaf_{i:03d}",
                        predicate="triggers",
                        to_entity_id=f"hub:hop2_{i:03d}",
                    )
                )
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u1,
                graph_entities=hub_assertions,
                graph_edges=hub_edges,
            )

            # C. Adversarial >= 22 parallel predicates between seed and hop-1 neighbor
            #    (triggers _RECURSIVE_HOP2_PARALLEL_EDGE_THRESHOLD=18 hop-2 LATERAL fallback!)
            par_assertions = [
                GraphEntityAssertionInput(
                    entity_id="par:seed", entity_type="concept", canonical_key="par_seed", label="Par Seed"
                ),
                GraphEntityAssertionInput(
                    entity_id="par:mid", entity_type="concept", canonical_key="par_mid", label="Par Mid"
                ),
            ] + [
                GraphEntityAssertionInput(
                    entity_id=f"par:tail_{i:02d}",
                    entity_type="concept",
                    canonical_key=f"par_tail_{i:02d}",
                    label=f"Par Tail {i:02d}",
                )
                for i in range(5)
            ]
            par_edges = [
                GraphEdgeInput(
                    from_entity_id="par:seed",
                    predicate=f"pred_p{i:02d}",
                    to_entity_id="par:mid",
                )
                for i in range(22)
            ] + [
                GraphEdgeInput(
                    from_entity_id="par:mid",
                    predicate="reaches",
                    to_entity_id=f"par:tail_{i:02d}",
                )
                for i in range(5)
            ]
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u2,
                graph_entities=par_assertions,
                graph_edges=par_edges,
            )

        queries = [
            # Empty seeds
            GraphTraversalQuery(seed_entity_ids=(), max_hops=2, max_edges=50, max_degree_per_node=10),
            # 1..4 hops single-seed on chain + cycle + multi-source
            GraphTraversalQuery(seed_entity_ids=("chain:n0",), max_hops=1, max_edges=100, max_degree_per_node=20),
            GraphTraversalQuery(seed_entity_ids=("chain:n0",), max_hops=2, max_edges=100, max_degree_per_node=20),
            GraphTraversalQuery(seed_entity_ids=("chain:n0",), max_hops=3, max_edges=100, max_degree_per_node=20),
            GraphTraversalQuery(seed_entity_ids=("chain:n0",), max_hops=4, max_edges=100, max_degree_per_node=20),
            # Multi-seed 1..3 hops
            GraphTraversalQuery(
                seed_entity_ids=("chain:n0", "chain:n4"), max_hops=2, max_edges=100, max_degree_per_node=20
            ),
            GraphTraversalQuery(
                seed_entity_ids=("chain:n0", "hub:center"), max_hops=2, max_edges=40, max_degree_per_node=12
            ),
            # High-degree hub with self-loops under tight degree and edge caps
            GraphTraversalQuery(seed_entity_ids=("hub:center",), max_hops=1, max_edges=500, max_degree_per_node=10),
            GraphTraversalQuery(seed_entity_ids=("hub:center",), max_hops=1, max_edges=15, max_degree_per_node=25),
            GraphTraversalQuery(seed_entity_ids=("hub:center",), max_hops=2, max_edges=500, max_degree_per_node=12),
            GraphTraversalQuery(seed_entity_ids=("hub:center",), max_hops=2, max_edges=25, max_degree_per_node=15),
            GraphTraversalQuery(seed_entity_ids=("hub:center",), max_hops=3, max_edges=35, max_degree_per_node=8),
            # Adversarial >= 22 parallel predicates (Hop-2 fallback path!)
            GraphTraversalQuery(seed_entity_ids=("par:seed",), max_hops=2, max_edges=200, max_degree_per_node=30),
            GraphTraversalQuery(seed_entity_ids=("par:seed",), max_hops=2, max_edges=200, max_degree_per_node=24),
        ]

        for q in queries:
            expected = legacy.traverse_subgraph(tenant_id=tid, query=q)
            actual = prod.traverse_subgraph(tenant_id=tid, query=q)
            assert actual == expected, (
                f"Traversal parity mismatch for query={q}:\n"
                f"  actual_edges={len(actual.edges)} expected_edges={len(expected.edges)}\n"
                f"  actual_trunc={actual.truncated} expected_trunc={expected.truncated}"
            )

        # Explicitly verify multi-source edge provenance preserved (all 3 sources intact!)
        chain_res = prod.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("chain:n0",), max_hops=1, max_edges=50, max_degree_per_node=20),
        )
        rel_edges = [
            e for e in chain_res.edges
            if e.from_entity_id == "chain:n0" and e.predicate == "related_to" and e.to_entity_id == "chain:n1"
        ]
        assert len(rel_edges) == 1
        assert [s.memory_unit_id for s in rel_edges[0].sources] == sorted([u1, u2, u3])

        # Explicitly verify parallel-predicate hop-2 fallback discovered all 5 tail nodes
        par_res = prod.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("par:seed",), max_hops=2, max_edges=200, max_degree_per_node=30),
        )
        par_eids = {e.entity_id for e in par_res.entities}
        for i in range(5):
            assert f"par:tail_{i:02d}" in par_eids
    finally:
        _cleanup_tenant(db_pools, tid)


# =====================================================================
# 4. Cross-Tenant Isolation Under Colliding Entity IDs
# =====================================================================


def test_cross_tenant_isolation_with_colliding_entity_ids(
    db_pools: DatabasePools,
) -> None:
    """Identical entity IDs/keys/labels across two tenants must never leak in seeds or traversals."""
    u1, u2 = uuid4(), uuid4()
    t1 = _seed_tenant(db_pools, slug_prefix="m68iso1", users=[(u1, "u1", "OWNER")])
    t2 = _seed_tenant(db_pools, slug_prefix="m68iso2", users=[(u2, "u2", "OWNER")])
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    prod = PostgresKnowledgeGraphQueryAdapter(db_pools)

    try:
        with db_pools.memory_connection() as conn:
            m1 = _insert_memory_unit(conn, tenant_id=t1, owner_principal=format_ref("user", u1), content="T1")
            m2 = _insert_memory_unit(conn, tenant_id=t2, owner_principal=format_ref("user", u2), content="T2")

            fact_store.write_unit_facts(
                conn,
                tenant_id=t1,
                memory_unit_id=m1,
                graph_entities=[
                    GraphEntityAssertionInput("ent:shared_hub", "project", "shared_hub", "Shared Hub T1"),
                    GraphEntityAssertionInput("ent:only_t1", "concept", "only_t1", "Only T1 Leaf"),
                ],
                graph_edges=[GraphEdgeInput("ent:shared_hub", "owns", "ent:only_t1")],
            )
            fact_store.write_unit_facts(
                conn,
                tenant_id=t2,
                memory_unit_id=m2,
                graph_entities=[
                    GraphEntityAssertionInput("ent:shared_hub", "project", "shared_hub", "Shared Hub T2"),
                    GraphEntityAssertionInput("ent:only_t2", "concept", "only_t2", "Only T2 Leaf"),
                    GraphEntityAssertionInput("ent:t2_hop2", "concept", "t2_hop2", "T2 Hop2"),
                ],
                graph_edges=[
                    GraphEdgeInput("ent:shared_hub", "owns", "ent:only_t2"),
                    GraphEdgeInput("ent:only_t2", "depends_on", "ent:t2_hop2"),
                ],
            )

        # Seed isolation
        t1_seeds = prod.find_seed_entities(tenant_id=t1, terms=["Shared Hub"])
        assert t1_seeds
        for cand in t1_seeds:
            assert all(mid == m1 for mid in cand.source_memory_unit_ids)

        # Traversal isolation (both 2-hop recursive LATERAL and 3-hop LATERAL)
        for max_hops in (2, 3):
            sub_t1 = prod.traverse_subgraph(
                tenant_id=t1,
                query=GraphTraversalQuery(seed_entity_ids=("ent:shared_hub",), max_hops=max_hops),
            )
            eids_t1 = {e.entity_id for e in sub_t1.entities}
            assert eids_t1 == {"ent:shared_hub", "ent:only_t1"}
            assert all(e.tenant_id == t1 for e in sub_t1.entities)
            assert all(edge.tenant_id == t1 for edge in sub_t1.edges)
            assert all(s.memory_unit_id == m1 for edge in sub_t1.edges for s in edge.sources)
    finally:
        _cleanup_tenant(db_pools, t1)
        _cleanup_tenant(db_pools, t2)


# =====================================================================
# 5. Real OpenFGA Phase B Authz Bridge Blocking & Option 1A Redaction
# =====================================================================


def test_phase_b_openfga_authz_bridge_blocking_and_option1a_privacy(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Optimized adapter must preserve Phase B bridge-path blocking and Option 1A redaction."""
    user_a, user_b = uuid4(), uuid4()
    tid = _seed_tenant(
        db_pools,
        slug_prefix="m68authz",
        users=[(user_a, "alice", "OWNER"), (user_b, "bob", "MEMBER")],
    )
    principal_a = format_ref("user", user_a)
    principal_b = format_ref("user", user_b)

    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    try:
        audit = AuditService(db_pools)
        authz = AuthorizationService(
            db_pools,
            fga_client,
            store_name=f"orbi-m68-authz-{tid.hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="test:m68_authz")
        tenant_obj = format_ref("tenant", tid)
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=principal_a, relation="admin", object=tenant_obj),
                TupleKey(user=principal_b, relation="member", object=tenant_obj),
            ],
            actor="test:m68_authz",
        )

        fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
        prod = PostgresKnowledgeGraphQueryAdapter(db_pools)
        authz_filter = BranchAuthzFilter(pools=db_pools, authz_service=authz)

        with db_pools.memory_connection() as conn:
            u_shared_start = _insert_memory_unit(
                conn, tenant_id=tid, owner_principal=principal_a, visibility_scope="shared_tenant", content="Start"
            )
            u_private_bridge = _insert_memory_unit(
                conn, tenant_id=tid, owner_principal=principal_a, visibility_scope="private_user", content="Private Bridge"
            )
            u_shared_target = _insert_memory_unit(
                conn, tenant_id=tid, owner_principal=principal_b, visibility_scope="shared_tenant", content="Target"
            )
            u_shared_meta = _insert_memory_unit(
                conn, tenant_id=tid, owner_principal=principal_b, visibility_scope="shared_tenant", content="Shared Meta"
            )

            # Register OpenFGA tuples for memory units
            authz.register_entity_tuples(
                writes=[
                    TupleKey(user=tenant_obj, relation="tenant", object=format_ref("memory_unit", u_shared_start)),
                    TupleKey(user=principal_a, relation="owner_principal", object=format_ref("memory_unit", u_shared_start)),
                    TupleKey(user=tenant_obj, relation="shared_tenant", object=format_ref("memory_unit", u_shared_start)),
                    TupleKey(user=tenant_obj, relation="tenant", object=format_ref("memory_unit", u_private_bridge)),
                    TupleKey(user=principal_a, relation="owner_principal", object=format_ref("memory_unit", u_private_bridge)),
                    TupleKey(user=tenant_obj, relation="tenant", object=format_ref("memory_unit", u_shared_target)),
                    TupleKey(user=principal_b, relation="owner_principal", object=format_ref("memory_unit", u_shared_target)),
                    TupleKey(user=tenant_obj, relation="shared_tenant", object=format_ref("memory_unit", u_shared_target)),
                    TupleKey(user=tenant_obj, relation="tenant", object=format_ref("memory_unit", u_shared_meta)),
                    TupleKey(user=principal_b, relation="owner_principal", object=format_ref("memory_unit", u_shared_meta)),
                    TupleKey(user=tenant_obj, relation="shared_tenant", object=format_ref("memory_unit", u_shared_meta)),
                ],
                actor="test:m68_authz",
            )

            # Graph: seed:public -> bridge:secret_a (private) -> target:behind_bridge (shared)
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u_shared_start,
                graph_entities=[
                    GraphEntityAssertionInput("seed:public", "project", "public_seed", "Public Seed"),
                ],
                graph_edges=[],
            )
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u_shared_target,
                graph_entities=[
                    GraphEntityAssertionInput("target:behind_bridge", "project", "target_behind", "Target Behind"),
                ],
                graph_edges=[],
            )
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u_private_bridge,
                graph_entities=[
                    GraphEntityAssertionInput("bridge:secret_a", "concept", "secret_bridge_key", "Secret Bridge"),
                    # Private assertion sets table canonical_key on mixed entity
                    GraphEntityAssertionInput("mixed:entity", "concept", "private_secret_key", "Private Alias"),
                ],
                graph_edges=[
                    GraphEdgeInput("seed:public", "connects_to", "bridge:secret_a"),
                    GraphEdgeInput("bridge:secret_a", "connects_to", "target:behind_bridge"),
                ],
            )
            # Legacy assertion (no _orbi_meta) by Bob on mixed:entity -> Option 1A must redact table canonical_key for Bob!
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions
                    (assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes)
                VALUES (%s, %s, 'mixed:entity', %s, 'Public Shared Label', '{}'::jsonb)
                """,
                (uuid4(), tid, u_shared_meta),
            )

        auth_a = MemoryAuthContext(tenant_id=tid, actor_user_id=user_a, actor_principal=principal_a)
        auth_b = MemoryAuthContext(tenant_id=tid, actor_user_id=user_b, actor_principal=principal_b)

        # 1. Traverse from seed:public (2 hops): Alice sees full 2-hop path; Bob CANNOT cross private bridge!
        raw_sub = prod.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("seed:public",), max_hops=2),
        )
        auth_sub_a = authorize_and_reconstruct_graph(
            auth_ctx=auth_a, subgraph=raw_sub, authz_gate=authz_filter
        )
        auth_sub_b = authorize_and_reconstruct_graph(
            auth_ctx=auth_b, subgraph=raw_sub, authz_gate=authz_filter
        )
        assert "target:behind_bridge" in {e.entity_id for e in auth_sub_a.entities}
        assert "bridge:secret_a" not in {e.entity_id for e in auth_sub_b.entities}
        assert "target:behind_bridge" not in {e.entity_id for e in auth_sub_b.entities}

        # 2. Seed discovery on private_secret_key: Alice discovers mixed:entity; Bob gets ZERO seeds!
        raw_seeds = prod.find_seed_entities(tenant_id=tid, terms=["private_secret_key"])
        seeds_a, failed_a, _ = authorize_seed_candidates(
            auth_ctx=auth_a, candidates=raw_seeds, authz_gate=authz_filter
        )
        seeds_b, failed_b, _ = authorize_seed_candidates(
            auth_ctx=auth_b, candidates=raw_seeds, authz_gate=authz_filter
        )
        assert not failed_a and not failed_b
        assert "mixed:entity" in seeds_a
        assert "mixed:entity" not in seeds_b

        # 3. Bob accessing mixed:entity via his shared label gets redacted structural canonical_key
        raw_mixed = prod.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("mixed:entity",), max_hops=1),
        )
        auth_mixed_b = authorize_and_reconstruct_graph(
            auth_ctx=auth_b, subgraph=raw_mixed, authz_gate=authz_filter
        )
        mixed_rec = next(e for e in auth_mixed_b.entities if e.entity_id == "mixed:entity")
        assert mixed_rec.canonical_key == REDACTED_CANONICAL_KEY
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tid)


# =====================================================================
# 6. Deletion, Retirement, Multi-Source Survival & Projection Lifecycle Compatibility
# =====================================================================


def test_deletion_retirement_multi_source_survival_and_projection_lifecycle_compatibility(
    db_pools: DatabasePools,
) -> None:
    """Pruning one unit removes exclusive edges while preserving shared-edge provenance and digests."""
    u_owner = uuid4()
    tid = _seed_tenant(db_pools, slug_prefix="m68del", users=[(u_owner, "owner", "OWNER")])
    owner_principal = format_ref("user", u_owner)
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    prod = PostgresKnowledgeGraphQueryAdapter(db_pools)

    try:
        with db_pools.memory_connection() as conn:
            u1 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U1")
            u2 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="U2")

            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u1,
                graph_entities=[
                    GraphEntityAssertionInput("node:root", "project", "root_key", "Root"),
                    GraphEntityAssertionInput("node:u1_only", "concept", "u1_only_key", "U1 Exclusive"),
                    GraphEntityAssertionInput("node:shared", "concept", "shared_key", "Shared Target"),
                ],
                graph_edges=[
                    GraphEdgeInput("node:root", "owns", "node:u1_only"),
                    GraphEdgeInput("node:root", "depends_on", "node:shared"),
                ],
            )
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u2,
                graph_entities=[
                    GraphEntityAssertionInput("node:root", "project", "root_key", "Root"),
                    GraphEntityAssertionInput("node:shared", "concept", "shared_key", "Shared Target"),
                ],
                graph_edges=[
                    GraphEdgeInput("node:root", "depends_on", "node:shared"),
                ],
            )

            # Verify projection lifecycle snapshot & digest compatibility before deletion
            snap_u1 = fact_store.load_unit_projection_snapshot(
                tenant_id=tid, memory_unit_id=u1, conn=conn
            )
            assert snap_u1 is not None and len(snap_u1.edges) == 2

        digest_before = fact_store.compute_authoritative_projection_digest(tenant_id=tid)
        assert digest_before.unit_count == 2
        assert digest_before.edge_source_count == 3

        with db_pools.memory_connection() as conn:
            # Prune u1 (simulating deletion propagation) and mark u1 COMPLETED
            fact_store.prune_unit_facts(conn, tenant_id=tid, memory_unit_ids=[u1])
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET deletion_state = 'COMPLETED',
                    deleted_at = now(),
                    deletion_completed_at = now(),
                    recorded_to = now(),
                    content = NULL,
                    summary = NULL,
                    source_version = source_version + 1
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (tid, u1),
            )

        digest_after = fact_store.compute_authoritative_projection_digest(tenant_id=tid)
        assert digest_after.unit_count == 1
        assert digest_after.edge_source_count == 1
        assert digest_after.digest_sha256 != digest_before.digest_sha256

        # Optimized traversal must immediately reflect u1 deletion without touching u2's shared edge!
        sub = prod.traverse_subgraph(
            tenant_id=tid,
            query=GraphTraversalQuery(seed_entity_ids=("node:root",), max_hops=2),
        )
        assert {e.entity_id for e in sub.entities} == {"node:root", "node:shared"}
        assert len(sub.edges) == 1
        assert sub.edges[0].to_entity_id == "node:shared"
        assert [s.memory_unit_id for s in sub.edges[0].sources] == [u2]

        # Seed lookup for pruned u1-only entity must return empty
        assert prod.find_seed_entities(tenant_id=tid, terms=["u1_only_key"]) == ()
    finally:
        _cleanup_tenant(db_pools, tid)


# =====================================================================
# 7. Concurrent Reads and Writes Under Optimized Traversal
# =====================================================================


def test_concurrent_reads_and_writes_under_optimized_traversal(
    db_pools: DatabasePools,
) -> None:
    """Concurrent writes/prunes and optimized seed/traversal queries must execute cleanly without deadlocks."""
    u_owner = uuid4()
    tid = _seed_tenant(db_pools, slug_prefix="m68conc", users=[(u_owner, "owner", "OWNER")])
    owner_principal = format_ref("user", u_owner)
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)
    prod = PostgresKnowledgeGraphQueryAdapter(db_pools)

    try:
        with db_pools.memory_connection() as conn:
            u_base = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="Base")
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u_base,
                graph_entities=[
                    GraphEntityAssertionInput("conc:hub", "project", "conc_hub", "Concurrent Hub"),
                ]
                + [
                    GraphEntityAssertionInput(
                        f"conc:base_{i}", "concept", f"conc_base_{i}", f"Concurrent Base {i}"
                    )
                    for i in range(15)
                ],
                graph_edges=[
                    GraphEdgeInput("conc:hub", "related_to", f"conc:base_{i}")
                    for i in range(15)
                ],
            )

        errors: list[BaseException] = []

        def _writer_task(worker_idx: int) -> None:
            try:
                for step in range(8):
                    with db_pools.memory_connection() as conn:
                        uid = _insert_memory_unit(
                            conn,
                            tenant_id=tid,
                            owner_principal=owner_principal,
                            content=f"W{worker_idx}-S{step}",
                        )
                        eid = f"conc:dyn_{worker_idx}_{step}"
                        fact_store.write_unit_facts(
                            conn,
                            tenant_id=tid,
                            memory_unit_id=uid,
                            graph_entities=[
                                GraphEntityAssertionInput(eid, "concept", f"dyn_{worker_idx}_{step}", f"Dyn {worker_idx} {step}")
                            ],
                            graph_edges=[GraphEdgeInput("conc:hub", "references", eid)],
                        )
                    if step % 2 == 1:
                        with db_pools.memory_connection() as conn:
                            fact_store.prune_unit_facts(conn, tenant_id=tid, memory_unit_ids=[uid])
            except BaseException as exc:
                errors.append(exc)

        def _reader_task(worker_idx: int) -> None:
            try:
                for step in range(12):
                    seeds = prod.find_seed_entities(tenant_id=tid, terms=["conc_hub", f"Dyn {worker_idx % 2}"])
                    assert any(c.entity_id == "conc:hub" for c in seeds)
                    sub = prod.traverse_subgraph(
                        tenant_id=tid,
                        query=GraphTraversalQuery(
                            seed_entity_ids=("conc:hub",),
                            max_hops=2 if step % 2 == 0 else 3,
                            max_degree_per_node=10,
                            max_edges=40,
                        ),
                    )
                    assert all(e.tenant_id == tid for e in sub.entities)
                    assert all(edge.tenant_id == tid for edge in sub.edges)
            except BaseException as exc:
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(_writer_task, i) for i in range(2)] + [
                pool.submit(_reader_task, i) for i in range(4)
            ]
            for f in futs:
                f.result()

        assert errors == [], f"Concurrent read/write failures: {errors}"
    finally:
        _cleanup_tenant(db_pools, tid)


# =====================================================================
# 8. Real EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) Plan Verification
# =====================================================================


def test_explain_analyze_confirms_production_covering_and_trgm_indexes(
    db_pools: DatabasePools,
) -> None:
    """PostgreSQL must select Migration 0017 covering edge indexes and pg_trgm GIN indexes."""
    u_owner = uuid4()
    tid = _seed_tenant(db_pools, slug_prefix="m68plan", users=[(u_owner, "owner", "OWNER")])
    owner_principal = format_ref("user", u_owner)
    fact_store = PostgresAuthoritativeGraphFactStore(db_pools)

    try:
        with db_pools.memory_connection() as conn:
            u1 = _insert_memory_unit(conn, tenant_id=tid, owner_principal=owner_principal, content="Plan Bulk")
            assertions = [
                GraphEntityAssertionInput(
                    entity_id="plan:mega_hub",
                    entity_type="project",
                    canonical_key="plan_mega_hub",
                    label="Plan Mega Hub",
                )
            ] + [
                GraphEntityAssertionInput(
                    entity_id=f"plan:node_{i:04d}",
                    entity_type="concept",
                    canonical_key=f"plan_key_{i:04d}",
                    label=f"Plan Entity Label {i:04d} NeedleMarker",
                )
                for i in range(1500)
            ]
            # Special needle entity for selective pg_trgm GIN lookup
            assertions.append(
                GraphEntityAssertionInput(
                    entity_id="plan:special_qx9z7_target",
                    entity_type="concept",
                    canonical_key="special_qx9z7_canonical",
                    label="Unique ZxQ9742 Label",
                )
            )
            edges = [
                GraphEdgeInput(
                    from_entity_id="plan:mega_hub",
                    predicate="related_to",
                    to_entity_id=f"plan:node_{i:04d}",
                )
                for i in range(250)
            ] + [
                GraphEdgeInput(
                    from_entity_id=f"plan:node_{i:04d}",
                    predicate="belongs_to",
                    to_entity_id="plan:mega_hub",
                )
                for i in range(250, 500)
            ]
            fact_store.write_unit_facts(
                conn,
                tenant_id=tid,
                memory_unit_id=u1,
                graph_entities=assertions,
                graph_edges=edges,
            )

        with db_pools.memory_connection() as conn:
            # Flush GIN pending lists (simulating post-autovacuum steady state) before ANALYZE.
            for idx_name in (
                "idx_memory_entities_eid_trgm",
                "idx_memory_entities_ckey_trgm",
                "idx_memory_entity_assertions_label_trgm",
                "idx_memory_entity_assertions_meta_ckey_trgm",
            ):
                conn.execute("SELECT gin_clean_pending_list(%s::regclass)", (f"orbi_memory.{idx_name}",))
            conn.execute("ANALYZE orbi_memory.memory_entities")
            conn.execute("ANALYZE orbi_memory.memory_entity_assertions")
            conn.execute("ANALYZE orbi_memory.memory_edges")
            conn.execute("ANALYZE orbi_memory.memory_edge_sources")

            # 1. Hub traversal via _build_recursive_lateral_traversal_sql (1-hop, cap=20 on 500-degree hub)
            trav_sql, trav_params = _build_recursive_lateral_traversal_sql(
                tenant_id=tid,
                seeds=("plan:mega_hub",),
                max_hops=1,
                max_degree_per_node=20,
                max_edges=100,
            )
            trav_plan = conn.execute(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {trav_sql}",
                trav_params,
            ).fetchone()["QUERY PLAN"][0]["Plan"]
            trav_metrics = _extract_plan_metrics(trav_plan)

            assert any(
                idx in ("idx_memory_edges_from_eid_cover", "idx_memory_edges_to_eid_cover")
                for idx in trav_metrics["indexes_used"]
            ), f"Expected covering edge index in plan, got: {trav_metrics}"
            assert trav_metrics["root_actual_rows"] <= 21, (
                f"Expected SQL-side degree cap <= 21 on 500-degree hub, got {trav_metrics['root_actual_rows']}"
            )
            assert trav_metrics["seq_scans"] == []

            # 2. Hop-by-hop LATERAL traversal via _build_lateral_hop_sql
            lat_sql, lat_params = _build_lateral_hop_sql(
                tenant_id=tid,
                frontier=("plan:mega_hub",),
                seen_edge_ids=(),
                max_degree_per_node=20,
            )
            lat_plan = conn.execute(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {lat_sql}",
                lat_params,
            ).fetchone()["QUERY PLAN"][0]["Plan"]
            lat_metrics = _extract_plan_metrics(lat_plan)
            assert any(
                idx in ("idx_memory_edges_from_eid_cover", "idx_memory_edges_to_eid_cover")
                for idx in lat_metrics["indexes_used"]
            ), f"Expected covering edge index in LATERAL hop plan, got: {lat_metrics}"
            assert lat_metrics["root_actual_rows"] <= 21

            # 3. Selective substring seed lookup on memory_entity_assertions.label -> pg_trgm GIN (unhinted!)
            lbl_sql, lbl_params = _build_seed_label_sql(tid, ["ZxQ9742"], 25)
            lbl_plan = conn.execute(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {lbl_sql}",
                lbl_params,
            ).fetchone()["QUERY PLAN"][0]["Plan"]
            lbl_metrics = _extract_plan_metrics(lbl_plan)
            assert "idx_memory_entity_assertions_label_trgm" in lbl_metrics["indexes_used"], (
                f"Expected idx_memory_entity_assertions_label_trgm in plan, got: {lbl_metrics}"
            )
            assert lbl_metrics["seq_scans"] == []

            # 4. Selective substring seed lookup on memory_entities -> pg_trgm GIN indexability check
            #    (Disable seqscan locally on this 21-page unit-test table to prove SQL predicates are
            #    strictly GIN-indexable by idx_memory_entities_*_trgm; unhinted GIN selection at scale
            #    is verified separately on S10K/S100K/S500K.)
            conn.execute("SET LOCAL enable_seqscan = off")
            ent_sql, ent_params = _build_seed_entities_sql(tid, ["qx9z7"], 25)
            ent_plan = conn.execute(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {ent_sql}",
                ent_params,
            ).fetchone()["QUERY PLAN"][0]["Plan"]
            ent_metrics = _extract_plan_metrics(ent_plan)
            assert any(
                idx in ("idx_memory_entities_eid_trgm", "idx_memory_entities_ckey_trgm")
                for idx in ent_metrics["indexes_used"]
            ), f"Expected pg_trgm GIN entity index in plan, got: {ent_metrics}"
            assert ent_metrics["seq_scans"] == []
    finally:
        _cleanup_tenant(db_pools, tid)
