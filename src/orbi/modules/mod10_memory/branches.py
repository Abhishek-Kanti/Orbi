"""MOD-10: M6.3 Retrieval Branches — PostgreSQL FTS, pgvector, Graph, and Temporal with mandatory pre-fusion authz."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.bitemporal import build_bitemporal_sql_predicate
from orbi.modules.mod10_memory.embeddings import (
    EmbeddingPort,
    format_pgvector_literal,
)
from orbi.modules.mod10_memory.errors import (
    EmbeddingError,
    EmbeddingUnavailableError,
    EmbeddingValidationError,
)
from orbi.modules.mod10_memory.graph_authz import (
    authorize_and_reconstruct_graph,
    authorize_seed_candidates,
)
from orbi.modules.mod10_memory.graph_pg import PostgresKnowledgeGraphQueryAdapter
from orbi.modules.mod10_memory.models import (
    BranchCandidate,
    BranchResult,
    GraphTraversalResult,
    MemoryAuthContext,
    MemoryUnit,
    TemporalConstraint,
    TemporalQueryMode,
    VisibilityScope,
)
from orbi.modules.mod10_memory.ports import (
    GraphTraversalQuery,
    KnowledgeGraphQueryPort,
    MAX_BOUNDED_GRAPH_HOPS,
    RetrievalBranchRequest,
)
from orbi.modules.mod10_memory.store import (
    MemoryFoundationStore,
    _MEMORY_UNIT_COLUMNS,
    _row_to_memory_unit,
)

_LOGGER = logging.getLogger("orbi.mod10_memory")

# Matches exact structured identifiers, codes, dotted OCIDs, UUIDs, hyphenated keys, etc.
_EXACT_IDENTIFIER_RE = re.compile(
    r"\b(?:[A-Za-z0-9]+(?:[._:/-][A-Za-z0-9]+)+|[A-Za-z]+\d+[A-Za-z0-9]*|\d+[A-Za-z]+[A-Za-z0-9]*)\b"
)


def extract_identifier_tokens(query: str) -> tuple[str, ...]:
    """Extract high-signal exact identifier/code tokens (e.g. ``ocid1.instance.oc1.hyd.xyz987``)."""
    cleaned = query.strip()
    if not cleaned:
        return ()
    found: list[str] = []
    for match in _EXACT_IDENTIFIER_RE.finditer(cleaned):
        tok = match.group(0).strip(".,;:'\"()[]{}")
        if len(tok) >= 4 and tok not in found:
            found.append(tok)
    return tuple(found[:8])


def _escape_like(token: str) -> str:
    return token.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _load_authorized_units_map(
    pools: DatabasePools,
    *,
    tenant_id: UUID,
    authorized_ids: Sequence[UUID],
) -> dict[UUID, MemoryUnit]:
    if not authorized_ids:
        return {}
    with pools.memory_connection() as conn:
        rows = conn.execute(
            f"""
            SELECT {_MEMORY_UNIT_COLUMNS}
            FROM orbi_memory.memory_units
            WHERE tenant_id = %s
              AND memory_unit_id = ANY(%s)
              AND deletion_state = 'ACTIVE'
            """,
            (tenant_id, list(authorized_ids)),
        ).fetchall()
    return {row["memory_unit_id"]: _row_to_memory_unit(row) for row in rows}


class PostgresFtsBranch:
    """PostgreSQL Full-Text Search (``tsvector`` + ``websearch_to_tsquery`` + ``ts_rank_cd``) branch.

    Explicitly labeled PostgreSQL FTS (never BM25 per ADR-008). Includes deterministic exact
    identifier/token fallback, shared bitemporal filtering, and mandatory pre-fusion
    ``BranchAuthzFilter`` enforcement.
    """

    branch_name: str = "fts"

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_gate: BranchAuthzFilter,
    ) -> None:
        self._pools = pools
        self._authz_gate = authz_gate

    def execute(self, request: RetrievalBranchRequest) -> BranchResult:
        """Single-path ``RetrievalBranchPort`` entry point delegating directly to ``retrieve_authorized``."""
        return self.retrieve_authorized(
            query=request.query,
            auth_ctx=request.auth_ctx,
            top_k=request.top_k,
            temporal_constraint=request.temporal_constraint,
            visibility_scope=request.visibility_scope,
            subject_entity_ids=request.subject_entity_ids,
            now_utc=request.now_utc,
        )

    def retrieve_authorized(
        self,
        *,
        query: str,
        auth_ctx: MemoryAuthContext,
        top_k: int = 10,
        temporal_constraint: TemporalConstraint | None = None,
        visibility_scope: VisibilityScope | None = None,
        subject_entity_ids: Sequence[str] = (),
        now_utc: datetime | None = None,
    ) -> BranchResult:
        """Retrieve authorized FTS + exact-identifier candidates ordered by relevance."""
        if top_k < 1 or top_k > 100:
            raise ValueError("top_k must be between 1 and 100")
        cleaned_query = query.strip()
        if not cleaned_query:
            return BranchResult(branch_name=self.branch_name, candidates=(), reason="EMPTY_QUERY")

        resolved_now = now_utc or datetime.now(timezone.utc)
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            temporal_constraint,
            now_utc=resolved_now,
            table_alias="u",
        )

        base_clauses: list[str] = [
            "u.tenant_id = %s",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        base_params: list[Any] = [auth_ctx.tenant_id, auth_ctx.actor_principal, *bt_params]

        if visibility_scope is not None:
            base_clauses.append("u.visibility_scope = %s")
            base_params.append(visibility_scope.value)

        normalized_subjects = [
            s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip()
        ]
        if normalized_subjects:
            base_clauses.append("u.subject_entity_ids && %s::text[]")
            base_params.append(normalized_subjects)

        base_where = " AND ".join(base_clauses)
        overfetch = min(max(top_k * 4, 40), 400)

        # 1. Primary PostgreSQL FTS query (uses partial GIN index idx_memory_units_search_tsv).
        fts_sql = f"""
            WITH q AS (SELECT websearch_to_tsquery('english', %s) AS tsq)
            SELECT u.memory_unit_id,
                   ts_rank_cd(u.search_tsv, q.tsq) AS fts_score
            FROM orbi_memory.memory_units u, q
            WHERE {base_where}
              AND q.tsq IS NOT NULL
              AND u.search_tsv @@ q.tsq
            ORDER BY fts_score DESC, u.updated_at DESC, u.memory_unit_id ASC
            LIMIT %s
        """
        fts_params = (cleaned_query, *base_params, overfetch)

        scored: dict[UUID, tuple[float, str]] = {}
        with self._pools.memory_connection() as conn:
            fts_rows = conn.execute(fts_sql, fts_params).fetchall()
            for r in fts_rows:
                mid: UUID = r["memory_unit_id"]
                score = float(r["fts_score"] or 0.0)
                scored[mid] = (score, "postgres_fts")

            # 2. Exact identifier / code token fallback (e.g. ocid1.instance.oc1.hyd.xyz987).
            id_tokens = extract_identifier_tokens(cleaned_query)
            if id_tokens:
                tok_predicates: list[str] = []
                tok_params: list[Any] = []
                for tok in id_tokens:
                    pat = f"%{_escape_like(tok)}%"
                    tok_predicates.append(
                        "(COALESCE(u.content, '') ILIKE %s ESCAPE '\\' OR COALESCE(u.summary, '') ILIKE %s ESCAPE '\\')"
                    )
                    tok_params.extend([pat, pat])

                exact_sql = f"""
                    SELECT u.memory_unit_id, u.content, u.summary
                    FROM orbi_memory.memory_units u
                    WHERE {base_where}
                      AND ({" OR ".join(tok_predicates)})
                    ORDER BY u.updated_at DESC, u.memory_unit_id ASC
                    LIMIT %s
                """
                exact_rows = conn.execute(
                    exact_sql, (*base_params, *tok_params, overfetch)
                ).fetchall()
                for r in exact_rows:
                    mid = r["memory_unit_id"]
                    haystack = f"{r['summary'] or ''}\n{r['content'] or ''}".lower()
                    matched_count = sum(1 for tok in id_tokens if tok.lower() in haystack)
                    if matched_count <= 0:
                        continue
                    exact_score = 1.0 + (0.5 * matched_count)
                    prev = scored.get(mid)
                    if prev is None:
                        scored[mid] = (exact_score, "exact_identifier_fallback")
                    else:
                        scored[mid] = (prev[0] + exact_score, "postgres_fts+exact_identifier")

        if not scored:
            return BranchResult(branch_name=self.branch_name, candidates=(), reason="OK")

        ordered_ids = [
            mid
            for mid, _ in sorted(
                scored.items(),
                key=lambda item: (-item[1][0], str(item[0])),
            )
        ]

        # 3. Mandatory Stage-3 pre-fusion PostgreSQL tombstone + fail-closed OpenFGA gate.
        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=ordered_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                reason=gate.reason,
            )

        selected_ids = gate.authorized_ids[:top_k]
        units_map = _load_authorized_units_map(
            self._pools,
            tenant_id=auth_ctx.tenant_id,
            authorized_ids=selected_ids,
        )

        candidates: list[BranchCandidate] = []
        rank_idx = 0
        for mid in selected_ids:
            unit = units_map.get(mid)
            if unit is None:
                continue
            rank_idx += 1
            raw_score, match_kind = scored[mid]
            candidates.append(
                BranchCandidate(
                    memory_unit_id=mid,
                    branch_name=self.branch_name,
                    rank=rank_idx,
                    raw_score=float(raw_score),
                    unit=unit,
                    metadata={
                        "backend": "postgres_fts",
                        "match_kind": match_kind,
                    },
                )
            )

        return BranchResult(
            branch_name=self.branch_name,
            candidates=tuple(candidates),
            failed_closed=False,
            degraded=False,
            reason="OK",
            policy_version=gate.policy_version,
        )


# Empirically calibrated default cosine-similarity relevance floors for PgVectorBranch.
# - Cohere embed-english-v3.0 empirical matrix: true semantic/paraphrase matches scored 0.3707-0.5574,
#   while unrelated/cross-topic memories scored 0.0136-0.2520 (coffee vs asthma inhaler = 0.1800).
#   0.32 sits squarely in [0.252, 0.371] with >0.05 margin on both sides.
# - StubEmbeddingAdapter (offline signed token hashing): relevant lexical overlap >= 0.15,
#   unrelated pairs <= 0.10; 0.12 cleanly separates signal from noise in offline tests.
DEFAULT_NEURAL_VECTOR_MIN_COSINE_SIMILARITY: float = 0.32
DEFAULT_STUB_VECTOR_MIN_COSINE_SIMILARITY: float = 0.12


def default_min_cosine_similarity_for_provider(provider: str) -> float:
    """Return the calibrated default minimum cosine similarity for ``provider``."""
    normalized = (provider or "").strip().lower()
    if normalized == "stub":
        return DEFAULT_STUB_VECTOR_MIN_COSINE_SIMILARITY
    return DEFAULT_NEURAL_VECTOR_MIN_COSINE_SIMILARITY


class PgVectorBranch:
    """PostgreSQL ``pgvector`` cosine similarity retrieval branch with strict space isolation.

    Enforces:
    - Exact ``(embedding_provider, embedding_model, embedding_config_hash, embedding_dim=1024)``
      filtering (never compares vectors across different embedding spaces).
    - ``e.content_hash = u.content_hash`` (never scores stale embeddings against mutated content).
    - Empirically calibrated cosine-similarity relevance floor so weak/unrelated vectors never
      leak private memories into otherwise empty queries.
    - Shared bitemporal SQL predicate parity with FTS and Temporal branches.
    - Mandatory Stage-3 pre-fusion ``BranchAuthzFilter`` tombstone + fail-closed OpenFGA gate.
    """

    branch_name: str = "vector"

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_gate: BranchAuthzFilter,
        embedding_adapter: EmbeddingPort,
        min_cosine_similarity: float | None = None,
    ) -> None:
        self._pools = pools
        self._authz_gate = authz_gate
        self._embedding_adapter = embedding_adapter
        resolved_min = (
            default_min_cosine_similarity_for_provider(embedding_adapter.identity.provider)
            if min_cosine_similarity is None
            else float(min_cosine_similarity)
        )
        if resolved_min < -1.0 or resolved_min > 1.0:
            raise ValueError("min_cosine_similarity must be between -1.0 and 1.0")
        self._default_min_cosine_similarity = resolved_min

    @property
    def default_min_cosine_similarity(self) -> float:
        return self._default_min_cosine_similarity

    def execute(self, request: RetrievalBranchRequest) -> BranchResult:
        """Single-path ``RetrievalBranchPort`` entry point delegating directly to ``retrieve_authorized``."""
        return self.retrieve_authorized(
            query=request.query,
            auth_ctx=request.auth_ctx,
            top_k=request.top_k,
            temporal_constraint=request.temporal_constraint,
            visibility_scope=request.visibility_scope,
            subject_entity_ids=request.subject_entity_ids,
            now_utc=request.now_utc,
        )

    def retrieve_authorized(
        self,
        *,
        query: str,
        auth_ctx: MemoryAuthContext,
        top_k: int = 10,
        temporal_constraint: TemporalConstraint | None = None,
        visibility_scope: VisibilityScope | None = None,
        subject_entity_ids: Sequence[str] = (),
        min_cosine_similarity: float | None = None,
        now_utc: datetime | None = None,
    ) -> BranchResult:
        """Embed ``query`` outside PostgreSQL, score cosine similarity in exact space, and authorize pre-fusion."""
        if top_k < 1 or top_k > 100:
            raise ValueError("top_k must be between 1 and 100")
        effective_min_similarity = (
            self._default_min_cosine_similarity
            if min_cosine_similarity is None
            else float(min_cosine_similarity)
        )
        if effective_min_similarity < -1.0 or effective_min_similarity > 1.0:
            raise ValueError("min_cosine_similarity must be between -1.0 and 1.0")
        cleaned_query = query.strip()
        if not cleaned_query:
            return BranchResult(branch_name=self.branch_name, candidates=(), reason="EMPTY_QUERY")

        identity = self._embedding_adapter.identity

        # 1. Embed query strictly OUTSIDE any PostgreSQL transaction.
        try:
            query_vec = self._embedding_adapter.embed_query(cleaned_query)
            vec_literal = format_pgvector_literal(
                query_vec,
                expected_dim=identity.dimensions,
            )
        except (EmbeddingUnavailableError, EmbeddingValidationError, EmbeddingError) as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "memory.vector_branch.degraded",
                f"PgVectorBranch degraded because query embedding failed ({type(exc).__name__})",
                module="MOD-10",
                correlation_id=auth_ctx.correlation_id,
                metadata={
                    "embedding_provider": identity.provider,
                    "embedding_model": identity.model,
                    "error_type": type(exc).__name__,
                },
            )
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=False,
                degraded=True,
                reason=f"EMBEDDING_UNAVAILABLE:{type(exc).__name__}",
            )

        # 2. Shared bitemporal SQL predicate + strict space identity + content_hash match.
        resolved_now = now_utc or datetime.now(timezone.utc)
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            temporal_constraint,
            now_utc=resolved_now,
            table_alias="u",
        )

        where_clauses: list[str] = [
            "e.tenant_id = %s",
            "e.embedding_provider = %s",
            "e.embedding_model = %s",
            "e.embedding_config_hash = %s",
            "e.embedding_dim = %s",
            "e.content_hash = u.content_hash",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        params: list[Any] = [
            vec_literal,
            auth_ctx.tenant_id,
            identity.provider,
            identity.model,
            identity.config_hash,
            identity.dimensions,
            auth_ctx.actor_principal,
            *bt_params,
        ]

        if visibility_scope is not None:
            where_clauses.append("u.visibility_scope = %s")
            params.append(visibility_scope.value)

        normalized_subjects = [
            s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip()
        ]
        if normalized_subjects:
            where_clauses.append("u.subject_entity_ids && %s::text[]")
            params.append(normalized_subjects)

        overfetch = min(max(top_k * 4, 40), 400)
        sql = f"""
            SELECT e.memory_unit_id,
                   (1.0 - (e.embedding <=> %s::vector)) AS cosine_similarity
            FROM orbi_memory.memory_embeddings e
            JOIN orbi_memory.memory_units u
              ON u.tenant_id = e.tenant_id
             AND u.memory_unit_id = e.memory_unit_id
            WHERE {" AND ".join(where_clauses)}
            ORDER BY e.embedding <=> %s::vector ASC, e.memory_unit_id ASC
            LIMIT %s
        """
        params.extend([vec_literal, overfetch])

        scored: dict[UUID, float] = {}
        ordered_ids: list[UUID] = []
        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
            for r in rows:
                sim = float(r["cosine_similarity"])
                if sim < effective_min_similarity:
                    continue
                mid: UUID = r["memory_unit_id"]
                scored[mid] = sim
                ordered_ids.append(mid)

        if not ordered_ids:
            return BranchResult(branch_name=self.branch_name, candidates=(), reason="OK")

        # 3. Mandatory Stage-3 pre-fusion PostgreSQL tombstone + fail-closed OpenFGA gate.
        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=ordered_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                reason=gate.reason,
            )

        selected_ids = gate.authorized_ids[:top_k]
        units_map = _load_authorized_units_map(
            self._pools,
            tenant_id=auth_ctx.tenant_id,
            authorized_ids=selected_ids,
        )

        candidates: list[BranchCandidate] = []
        rank_idx = 0
        for mid in selected_ids:
            unit = units_map.get(mid)
            if unit is None:
                continue
            rank_idx += 1
            candidates.append(
                BranchCandidate(
                    memory_unit_id=mid,
                    branch_name=self.branch_name,
                    rank=rank_idx,
                    raw_score=float(scored[mid]),
                    unit=unit,
                    metadata={
                        "backend": "pgvector",
                        "embedding_provider": identity.provider,
                        "embedding_model": identity.model,
                        "embedding_config_hash": identity.config_hash,
                        "min_cosine_similarity": effective_min_similarity,
                    },
                )
            )

        return BranchResult(
            branch_name=self.branch_name,
            candidates=tuple(candidates),
            failed_closed=False,
            degraded=False,
            reason="OK",
            policy_version=gate.policy_version,
        )


_GRAPH_STOP_WORDS: frozenset[str] = frozenset(
    {
        "about",
        "all",
        "and",
        "any",
        "are",
        "been",
        "between",
        "can",
        "did",
        "does",
        "during",
        "everything",
        "find",
        "for",
        "from",
        "get",
        "had",
        "has",
        "have",
        "her",
        "his",
        "how",
        "its",
        "our",
        "please",
        "show",
        "tell",
        "that",
        "the",
        "their",
        "them",
        "there",
        "these",
        "they",
        "this",
        "was",
        "were",
        "what",
        "when",
        "where",
        "which",
        "who",
        "whom",
        "whose",
        "why",
        "with",
        "you",
        "your",
    }
)


_GRAPH_PATH_HOP_WEIGHTS: dict[int, float] = {
    1: 0.8,
    2: 0.5,
    3: 0.35,
    4: 0.25,
    5: 0.18,
}


class PostgresGraphBranch:
    """Two-phase bounded ``1..5`` hop graph retrieval branch backed by ``KnowledgeGraphQueryPort``.

    Enforces ADR-013 two-phase source-level graph invariants:
    - Phase A delegates raw seed discovery and bounded ``1..5`` hop expansion strictly to
      ``KnowledgeGraphQueryPort`` (zero direct graph SQL inside the branch).
    - Phase B delegates match-specific seed authorization, independent edge-source and
      entity-assertion authorization (with Option 1A structural metadata protection), and
      post-authorization path reconstruction strictly to ``graph_authz`` + ``BranchAuthzFilter``.
    - Preserves exact 1-hop (``0.8``) and 2-hop (``0.5``) weights and default ``max_hops=2``.
    """

    branch_name: str = "graph"

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore | None = None,
        authz_gate: BranchAuthzFilter | None = None,
        graph_query_port: KnowledgeGraphQueryPort | None = None,
    ) -> None:
        self._pools = pools
        self._store = store
        resolved_gate = authz_gate or (store.authz_gate if store is not None else None)
        if resolved_gate is None:
            raise ValueError("PostgresGraphBranch requires authz_gate or store")
        self._authz_gate = resolved_gate
        self._graph_query_port: KnowledgeGraphQueryPort = (
            graph_query_port
            or (store.graph_query_port if store is not None else PostgresKnowledgeGraphQueryAdapter(pools))
        )

    def execute(self, request: RetrievalBranchRequest) -> BranchResult:
        """Single-path ``RetrievalBranchPort`` entry point delegating directly to ``retrieve_authorized``."""
        return self.retrieve_authorized(
            query=request.query,
            auth_ctx=request.auth_ctx,
            top_k=request.top_k,
            max_hops=request.max_hops,
            entity_hints=request.query_plan.entities,
            subject_entity_ids=request.subject_entity_ids,
            keywords=request.query_plan.keywords,
            temporal_constraint=request.temporal_constraint,
            visibility_scope=request.visibility_scope,
            now_utc=request.now_utc,
        )

    def _resolve_seed_entity_ids(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        entity_hints: Sequence[str],
        subject_entity_ids: Sequence[str],
        keywords: Sequence[str],
        active_belief_only: bool = True,
    ) -> tuple[tuple[str, ...], bool, str]:
        """Discover raw seeds via ``KnowledgeGraphQueryPort`` and authorize match-specific provenance."""
        terms: list[str] = []
        seen_terms: set[str] = set()
        for raw in (*entity_hints, *keywords):
            t = raw.strip()
            tl = t.lower()
            if len(t) >= 2 and tl not in _GRAPH_STOP_WORDS and tl not in seen_terms:
                seen_terms.add(tl)
                terms.append(t)
        terms = terms[:16]

        raw_candidates = self._graph_query_port.find_seed_entities(
            tenant_id=auth_ctx.tenant_id,
            terms=terms,
            explicit_entity_ids=subject_entity_ids,
            limit=25,
        )
        return authorize_seed_candidates(
            auth_ctx=auth_ctx,
            candidates=raw_candidates,
            authz_gate=self._authz_gate,
            active_belief_only=active_belief_only,
            limit=25,
        )

    def retrieve_authorized(
        self,
        *,
        query: str,
        auth_ctx: MemoryAuthContext,
        top_k: int = 10,
        max_hops: int = 2,
        entity_hints: Sequence[str] = (),
        subject_entity_ids: Sequence[str] = (),
        keywords: Sequence[str] = (),
        temporal_constraint: TemporalConstraint | None = None,
        visibility_scope: VisibilityScope | None = None,
        now_utc: datetime | None = None,
        max_degree_per_node: int = 64,
        max_edges: int = 256,
        max_paths: int = 64,
    ) -> BranchResult:
        """Seed tenant entities, run two-phase ``1..max_hops`` traversal, and project ranked MemoryUnits."""
        if top_k < 1 or top_k > 100:
            raise ValueError("top_k must be between 1 and 100")
        if max_hops < 1 or max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")

        resolved_now = now_utc or datetime.now(timezone.utc)
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            temporal_constraint,
            now_utc=resolved_now,
            table_alias="u",
        )

        query_terms = [
            tok.strip(".,;:'\"?!")
            for tok in query.split()
            if len(tok.strip(".,;:'\"?!")) >= 3
            and tok.strip(".,;:'\"?!").lower() not in _GRAPH_STOP_WORDS
        ]
        seed_ids, seed_failed_closed, seed_reason = self._resolve_seed_entity_ids(
            auth_ctx=auth_ctx,
            entity_hints=entity_hints,
            subject_entity_ids=subject_entity_ids,
            keywords=(*keywords, *query_terms),
            active_belief_only=active_belief_only,
        )
        if seed_failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                graph_traversal=GraphTraversalResult(
                    entities=(), edges=(), paths=(), failed_closed=True, reason=seed_reason
                ),
                reason=seed_reason,
            )
        if not seed_ids:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                graph_traversal=GraphTraversalResult(entities=(), edges=(), paths=(), reason="NO_SEED_ENTITIES"),
                reason="NO_SEED_ENTITIES",
            )

        # Phase A: Bounded raw subgraph expansion via KnowledgeGraphQueryPort.
        subgraph = self._graph_query_port.traverse_subgraph(
            tenant_id=auth_ctx.tenant_id,
            query=GraphTraversalQuery(
                seed_entity_ids=seed_ids,
                max_hops=max_hops,
                max_degree_per_node=max_degree_per_node,
                max_edges=max_edges,
                max_paths=max_paths,
            ),
        )
        # Phase B: Mandatory three-stage source-level authorization & post-authz path reconstruction.
        traversal = authorize_and_reconstruct_graph(
            auth_ctx=auth_ctx,
            subgraph=subgraph,
            authz_gate=self._authz_gate,
            max_hops=max_hops,
            max_paths=max_paths,
            active_belief_only=active_belief_only,
        )
        if traversal.failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                graph_traversal=traversal,
                reason=traversal.reason,
            )

        seed_set = set(seed_ids)
        source_scores: dict[UUID, float] = {}
        source_hops: dict[UUID, int] = {}

        # Direct entity assertion matches on seed entities get highest base weight (hop 0).
        for ent in traversal.entities:
            weight = 1.0 if ent.entity_id in seed_set else 0.4
            hop = 0 if ent.entity_id in seed_set else 1
            for mid in ent.source_memory_unit_ids:
                source_scores[mid] = source_scores.get(mid, 0.0) + weight
                source_hops[mid] = min(source_hops.get(mid, hop), hop)

        # Authorized multi-hop paths contribute hop-decayed weights (exact 1-hop=0.8, 2-hop=0.5 parity).
        for path in traversal.paths:
            hop_count = len(path.edges)
            path_weight = _GRAPH_PATH_HOP_WEIGHTS.get(hop_count, 0.15)
            for mid in path.source_memory_unit_ids:
                source_scores[mid] = source_scores.get(mid, 0.0) + path_weight
                source_hops[mid] = min(source_hops.get(mid, hop_count), hop_count)

        if not source_scores:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                graph_traversal=traversal,
                reason="OK",
            )

        ordered_source_ids = [
            mid
            for mid, _ in sorted(
                source_scores.items(),
                key=lambda item: (-item[1], source_hops.get(item[0], 2), str(item[0])),
            )
        ]

        # 2. Apply optional bitemporal / visibility filter + re-verify via BranchAuthzFilter.
        where_clauses: list[str] = [
            "u.tenant_id = %s",
            "u.memory_unit_id = ANY(%s)",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        params: list[Any] = [
            auth_ctx.tenant_id,
            ordered_source_ids,
            auth_ctx.actor_principal,
            *bt_params,
        ]
        if visibility_scope is not None:
            where_clauses.append("u.visibility_scope = %s")
            params.append(visibility_scope.value)

        with self._pools.memory_connection() as conn:
            eligible_rows = conn.execute(
                f"""
                SELECT u.memory_unit_id
                FROM orbi_memory.memory_units u
                WHERE {" AND ".join(where_clauses)}
                """,
                tuple(params),
            ).fetchall()
        eligible_set = {r["memory_unit_id"] for r in eligible_rows}
        filtered_ids = [mid for mid in ordered_source_ids if mid in eligible_set]

        if not filtered_ids:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                graph_traversal=traversal,
                reason="OK",
            )

        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=filtered_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                graph_traversal=GraphTraversalResult(
                    entities=(), edges=(), paths=(), failed_closed=True, reason=gate.reason
                ),
                reason=gate.reason,
            )

        selected_ids = gate.authorized_ids[:top_k]
        units_map = _load_authorized_units_map(
            self._pools,
            tenant_id=auth_ctx.tenant_id,
            authorized_ids=selected_ids,
        )

        candidates: list[BranchCandidate] = []
        rank_idx = 0
        for mid in selected_ids:
            unit = units_map.get(mid)
            if unit is None:
                continue
            rank_idx += 1
            candidates.append(
                BranchCandidate(
                    memory_unit_id=mid,
                    branch_name=self.branch_name,
                    rank=rank_idx,
                    raw_score=float(source_scores[mid]),
                    unit=unit,
                    metadata={
                        "backend": "postgres_graph",
                        "min_hop_distance": source_hops.get(mid, 0),
                        "seed_entity_count": len(seed_ids),
                    },
                )
            )

        return BranchResult(
            branch_name=self.branch_name,
            candidates=tuple(candidates),
            failed_closed=False,
            degraded=False,
            reason="OK",
            policy_version=gate.policy_version,
            graph_traversal=traversal,
        )


GraphRetrievalBranch = PostgresGraphBranch


class TemporalBranch:
    """Selective PostgreSQL bitemporal retrieval branch (``CURRENT``, ``HISTORICAL``, ``RANGE``).

    Uses ``build_bitemporal_sql_predicate`` for exact valid-time + system-time parity with FTS
    and pgvector, and enforces mandatory pre-fusion ``BranchAuthzFilter`` tombstone + OpenFGA checks.
    """

    branch_name: str = "temporal"

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_gate: BranchAuthzFilter,
    ) -> None:
        self._pools = pools
        self._authz_gate = authz_gate

    def execute(self, request: RetrievalBranchRequest) -> BranchResult:
        """Single-path ``RetrievalBranchPort`` entry point delegating directly to ``retrieve_authorized``."""
        tc = request.temporal_constraint or request.query_plan.temporal_constraint
        if tc is None:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                reason="NO_TEMPORAL_CONSTRAINT",
            )
        return self.retrieve_authorized(
            auth_ctx=request.auth_ctx,
            temporal_constraint=tc,
            top_k=request.top_k,
            keywords=request.query_plan.keywords,
            subject_entity_ids=request.subject_entity_ids,
            visibility_scope=request.visibility_scope,
            now_utc=request.now_utc,
        )

    def retrieve_authorized(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        temporal_constraint: TemporalConstraint,
        top_k: int = 10,
        keywords: Sequence[str] = (),
        subject_entity_ids: Sequence[str] = (),
        visibility_scope: VisibilityScope | None = None,
        now_utc: datetime | None = None,
    ) -> BranchResult:
        """Retrieve authorized bitemporal matches ordered by temporal relevance and recency."""
        if top_k < 1 or top_k > 100:
            raise ValueError("top_k must be between 1 and 100")

        resolved_now = now_utc or datetime.now(timezone.utc)
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            temporal_constraint,
            now_utc=resolved_now,
            table_alias="u",
        )

        where_clauses: list[str] = [
            "u.tenant_id = %s",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        params: list[Any] = [auth_ctx.tenant_id, auth_ctx.actor_principal, *bt_params]

        if visibility_scope is not None:
            where_clauses.append("u.visibility_scope = %s")
            params.append(visibility_scope.value)

        normalized_subjects = [
            s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip()
        ]
        if normalized_subjects:
            where_clauses.append("u.subject_entity_ids && %s::text[]")
            params.append(normalized_subjects)

        clean_keywords = [k.strip() for k in keywords if isinstance(k, str) and len(k.strip()) >= 2][:8]
        if clean_keywords:
            kw_preds: list[str] = []
            for kw in clean_keywords:
                pat = f"%{_escape_like(kw)}%"
                kw_preds.append(
                    "(COALESCE(u.content, '') ILIKE %s ESCAPE '\\' OR COALESCE(u.summary, '') ILIKE %s ESCAPE '\\')"
                )
                params.extend([pat, pat])
            where_clauses.append("(" + " OR ".join(kw_preds) + ")")

        overfetch = min(max(top_k * 4, 40), 400)
        sql = f"""
            SELECT u.memory_unit_id,
                   u.valid_from,
                   u.valid_to,
                   u.recorded_from,
                   u.updated_at
            FROM orbi_memory.memory_units u
            WHERE {" AND ".join(where_clauses)}
            ORDER BY u.valid_from DESC, u.updated_at DESC, u.memory_unit_id ASC
            LIMIT %s
        """
        params.append(overfetch)

        with self._pools.memory_connection() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        if not rows:
            return BranchResult(branch_name=self.branch_name, candidates=(), reason="OK")

        # Deterministic temporal relevance scoring (proximity to target_ts / overlap / recency).
        scored: dict[UUID, float] = {}
        ref_ts = (
            temporal_constraint.target_ts
            or temporal_constraint.range_end
            or resolved_now
        )
        for idx, r in enumerate(rows):
            mid: UUID = r["memory_unit_id"]
            vf: datetime = r["valid_from"]
            vt: datetime | None = r["valid_to"]
            if temporal_constraint.mode == TemporalQueryMode.HISTORICAL and temporal_constraint.target_ts is not None:
                delta_days = abs((temporal_constraint.target_ts - vf).total_seconds()) / 86400.0
                specificity_bonus = 0.25 if vt is not None else 0.0
                scored[mid] = (1.0 / (1.0 + delta_days / 365.0)) + specificity_bonus
            elif (
                temporal_constraint.mode == TemporalQueryMode.RANGE
                and temporal_constraint.range_start is not None
                and temporal_constraint.range_end is not None
            ):
                eff_start = max(vf, temporal_constraint.range_start)
                eff_end = min(vt, temporal_constraint.range_end) if vt is not None else temporal_constraint.range_end
                window_secs = max(
                    1.0,
                    (temporal_constraint.range_end - temporal_constraint.range_start).total_seconds(),
                )
                overlap_secs = max(0.0, (eff_end - eff_start).total_seconds())
                scored[mid] = 0.5 + 0.5 * min(1.0, overlap_secs / window_secs)
            else:
                age_days = max(0.0, (ref_ts - vf).total_seconds() / 86400.0)
                scored[mid] = 1.0 / (1.0 + age_days / 365.0) - (idx * 1e-6)

        ordered_ids = [
            mid
            for mid, _ in sorted(
                scored.items(),
                key=lambda item: (-item[1], str(item[0])),
            )
        ]

        # Mandatory Stage-3 pre-fusion PostgreSQL tombstone + fail-closed OpenFGA gate.
        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=ordered_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return BranchResult(
                branch_name=self.branch_name,
                candidates=(),
                failed_closed=True,
                reason=gate.reason,
            )

        selected_ids = gate.authorized_ids[:top_k]
        units_map = _load_authorized_units_map(
            self._pools,
            tenant_id=auth_ctx.tenant_id,
            authorized_ids=selected_ids,
        )

        candidates: list[BranchCandidate] = []
        rank_idx = 0
        for mid in selected_ids:
            unit = units_map.get(mid)
            if unit is None:
                continue
            rank_idx += 1
            candidates.append(
                BranchCandidate(
                    memory_unit_id=mid,
                    branch_name=self.branch_name,
                    rank=rank_idx,
                    raw_score=float(scored[mid]),
                    unit=unit,
                    metadata={
                        "backend": "postgres_temporal",
                        "temporal_mode": temporal_constraint.mode.value,
                        "as_of_recorded_ts": (
                            temporal_constraint.as_of_recorded_ts.isoformat()
                            if temporal_constraint.as_of_recorded_ts is not None
                            else None
                        ),
                    },
                )
            )

        return BranchResult(
            branch_name=self.branch_name,
            candidates=tuple(candidates),
            failed_closed=False,
            degraded=False,
            reason="OK",
            policy_version=gate.policy_version,
        )
