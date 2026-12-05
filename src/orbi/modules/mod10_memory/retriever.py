"""MOD-10: Hybrid Memory Retriever orchestrating QueryPlan, concurrent authorized branches, RRF, and Reranker."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.bitemporal import is_active_belief_only
from orbi.modules.mod10_memory.branches import (
    GraphRetrievalBranch,
    PgVectorBranch,
    PostgresFtsBranch,
    TemporalBranch,
)
from orbi.modules.mod10_memory.embeddings import EmbeddingPort
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
)
from orbi.modules.mod10_memory.fusion import CandidateFusionPort, ReciprocalRankFusion
from orbi.modules.mod10_memory.models import (
    BranchCandidate,
    BranchResult,
    DeletionState,
    GraphTraversalResult,
    HybridRetrievalResult,
    MemoryAuthContext,
    QueryPlan,
    TemporalConstraint,
    VisibilityScope,
)
from orbi.modules.mod10_memory.ports import (
    KnowledgeGraphQueryPort,
    MAX_BOUNDED_GRAPH_HOPS,
    RetrievalBranchPort,
    RetrievalBranchRequest,
)
from orbi.modules.mod10_memory.query_understanding import DeterministicQueryUnderstanding
from orbi.modules.mod10_memory.reranker import NoOpReranker, RerankerPort, safe_rerank
from orbi.modules.mod10_memory.store import MemoryFoundationStore

_LOGGER = logging.getLogger("orbi.mod10_memory")
_CANONICAL_BRANCH_ORDER: tuple[str, ...] = ("fts", "vector", "graph", "temporal")


class HybridMemoryRetriever:
    """Orchestrates Stage 1–5 Hybrid Memory Retrieval (`DOC-HLD-001` §4 & ADR-008).

    Pipeline:
    1. Consume deterministic ``QueryPlan`` (Tier-1 ``DeterministicQueryUnderstanding``).
    2. Activate ONLY the branches selected in ``QueryPlan.activated_branches``.
    3. Execute active branches with bounded concurrency (`ThreadPoolExecutor`).
    4. Distinguish authorization failures (fail-closed for entire retrieval) from ordinary
       branch/provider degradation (preserve successful authorized branch results).
    5. Enforce pre-fusion security invariants (active-only, tenant-matched, owner/scope check,
       and optional ``BranchAuthzFilter`` defense-in-depth verification).
    6. Fuse pre-authorized candidates strictly by ``memory_unit_id`` via ``CandidateFusionPort``
       (default ``ReciprocalRankFusion(k=60)``).
    7. Apply ``RerankerPort`` (default ``NoOpReranker``) with safe timeout/error fallback.
    """

    def __init__(
        self,
        *,
        query_understanding: DeterministicQueryUnderstanding | None = None,
        fts_branch: RetrievalBranchPort | Any | None = None,
        vector_branch: RetrievalBranchPort | Any | None = None,
        graph_branch: RetrievalBranchPort | Any | None = None,
        temporal_branch: RetrievalBranchPort | Any | None = None,
        fusion: CandidateFusionPort | None = None,
        reranker: RerankerPort | None = None,
        authz_gate: BranchAuthzFilter | None = None,
        max_concurrency: int = 4,
        branch_top_k: int = 20,
        final_limit: int = 8,
        reranker_timeout_seconds: float | None = 2.0,
    ) -> None:
        if max_concurrency < 1 or max_concurrency > 4:
            raise ValueError("max_concurrency must be between 1 and 4")
        if branch_top_k < 1 or branch_top_k > 100:
            raise ValueError("branch_top_k must be between 1 and 100")
        if final_limit < 1 or final_limit > 100:
            raise ValueError("final_limit must be between 1 and 100")
        if reranker_timeout_seconds is not None and reranker_timeout_seconds <= 0:
            raise ValueError("reranker_timeout_seconds must be > 0 when specified")

        self._query_understanding = query_understanding or DeterministicQueryUnderstanding()
        self._branches: dict[str, Any] = {}
        if fts_branch is not None:
            self._branches["fts"] = fts_branch
        if vector_branch is not None:
            self._branches["vector"] = vector_branch
        if graph_branch is not None:
            self._branches["graph"] = graph_branch
        if temporal_branch is not None:
            self._branches["temporal"] = temporal_branch

        self._fusion: CandidateFusionPort = fusion or ReciprocalRankFusion(k=60)
        self._reranker: RerankerPort = reranker or NoOpReranker(default_limit=final_limit)
        self._authz_gate = authz_gate
        self._max_concurrency = int(max_concurrency)
        self._branch_top_k = int(branch_top_k)
        self._final_limit = int(final_limit)
        self._reranker_timeout_seconds = reranker_timeout_seconds

    @classmethod
    def from_store(
        cls,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        embedding_adapter: EmbeddingPort | None = None,
        graph_query_port: KnowledgeGraphQueryPort | None = None,
        fusion: CandidateFusionPort | None = None,
        reranker: RerankerPort | None = None,
        query_understanding: DeterministicQueryUnderstanding | None = None,
        max_concurrency: int = 4,
        branch_top_k: int = 20,
        final_limit: int = 8,
        reranker_timeout_seconds: float | None = 2.0,
        vector_min_cosine_similarity: float | None = None,
    ) -> HybridMemoryRetriever:
        """Build a standard 4-branch PostgreSQL + pgvector + Graph + Temporal hybrid retriever."""
        gate = store.authz_gate
        fts = PostgresFtsBranch(pools, authz_gate=gate)
        vec = (
            PgVectorBranch(
                pools,
                authz_gate=gate,
                embedding_adapter=embedding_adapter,
                min_cosine_similarity=vector_min_cosine_similarity,
            )
            if embedding_adapter is not None
            else None
        )
        graph = GraphRetrievalBranch(
            pools,
            store=store,
            authz_gate=gate,
            graph_query_port=graph_query_port or store.graph_query_port,
        )
        temporal = TemporalBranch(pools, authz_gate=gate)
        return cls(
            query_understanding=query_understanding,
            fts_branch=fts,
            vector_branch=vec,
            graph_branch=graph,
            temporal_branch=temporal,
            fusion=fusion,
            reranker=reranker,
            authz_gate=gate,
            max_concurrency=max_concurrency,
            branch_top_k=branch_top_k,
            final_limit=final_limit,
            reranker_timeout_seconds=reranker_timeout_seconds,
        )

    def retrieve(
        self,
        *,
        query: str,
        auth_ctx: MemoryAuthContext,
        limit: int | None = None,
        branch_top_k: int | None = None,
        max_hops: int = 2,
        subject_entity_ids: Sequence[str] = (),
        temporal_constraint: TemporalConstraint | None = None,
        visibility_scope: VisibilityScope | None = None,
        query_plan: QueryPlan | None = None,
        now_utc: datetime | None = None,
    ) -> HybridRetrievalResult:
        """Execute Stage 1–5 hybrid memory retrieval for ``auth_ctx``."""
        resolved_limit = self._final_limit if limit is None else int(limit)
        if resolved_limit < 1 or resolved_limit > 100:
            raise ValueError("limit must be between 1 and 100")
        resolved_branch_top_k = self._branch_top_k if branch_top_k is None else int(branch_top_k)
        if resolved_branch_top_k < 1 or resolved_branch_top_k > 100:
            raise ValueError("branch_top_k must be between 1 and 100")
        if max_hops < 1 or max_hops > MAX_BOUNDED_GRAPH_HOPS:
            raise ValueError(f"max_hops must be between 1 and {MAX_BOUNDED_GRAPH_HOPS}")

        resolved_now = now_utc or datetime.now(timezone.utc)
        if resolved_now.tzinfo is None or resolved_now.utcoffset() is None:
            raise ValueError("now_utc must be timezone-aware")

        plan = (
            query_plan
            if query_plan is not None
            else self._query_understanding.analyze(
                query,
                now_utc=resolved_now,
                explicit_subject_entity_ids=subject_entity_ids,
                explicit_temporal_constraint=temporal_constraint,
            )
        )

        # Select ONLY branches activated in QueryPlan that are configured on this retriever.
        active_names: list[str] = []
        for bname in _CANONICAL_BRANCH_ORDER:
            if bname not in plan.activated_branches:
                continue
            if bname not in self._branches:
                continue
            if bname == "temporal" and plan.temporal_constraint is None:
                continue
            active_names.append(bname)

        if not active_names:
            return HybridRetrievalResult(
                query_plan=plan,
                items=(),
                activated_branches=(),
                branch_results={},
                graph_traversal=None,
                failed_closed=False,
                degraded=False,
                degraded_branches=(),
                reranker_name=self._reranker.name,
                reranker_fallback_used=False,
                reason="NO_ACTIVE_BRANCHES" if plan.raw_query else "EMPTY_QUERY",
            )

        # Build bounded-concurrency branch callables (single RetrievalBranchPort.execute path,
        # with fallback to retrieve_authorized only for legacy duck-typed test doubles).
        branch_request = RetrievalBranchRequest(
            query=plan.raw_query,
            query_plan=plan,
            auth_ctx=auth_ctx,
            top_k=resolved_branch_top_k,
            max_hops=max_hops,
            temporal_constraint=plan.temporal_constraint,
            visibility_scope=visibility_scope,
            subject_entity_ids=tuple(subject_entity_ids),
            now_utc=resolved_now,
        )
        callables: dict[str, Callable[[], BranchResult]] = {}
        for bname in active_names:
            branch = self._branches[bname]
            if isinstance(branch, RetrievalBranchPort):
                callables[bname] = lambda b=branch, req=branch_request: b.execute(req)
            elif bname == "fts":
                callables[bname] = lambda b=branch: b.retrieve_authorized(
                    query=plan.raw_query,
                    auth_ctx=auth_ctx,
                    top_k=resolved_branch_top_k,
                    temporal_constraint=plan.temporal_constraint,
                    visibility_scope=visibility_scope,
                    subject_entity_ids=subject_entity_ids,
                    now_utc=resolved_now,
                )
            elif bname == "vector":
                callables[bname] = lambda b=branch: b.retrieve_authorized(
                    query=plan.raw_query,
                    auth_ctx=auth_ctx,
                    top_k=resolved_branch_top_k,
                    temporal_constraint=plan.temporal_constraint,
                    visibility_scope=visibility_scope,
                    subject_entity_ids=subject_entity_ids,
                    now_utc=resolved_now,
                )
            elif bname == "graph":
                callables[bname] = lambda b=branch: b.retrieve_authorized(
                    query=plan.raw_query,
                    auth_ctx=auth_ctx,
                    top_k=resolved_branch_top_k,
                    max_hops=max_hops,
                    entity_hints=plan.entities,
                    subject_entity_ids=subject_entity_ids,
                    keywords=plan.keywords,
                    temporal_constraint=plan.temporal_constraint,
                    visibility_scope=visibility_scope,
                    now_utc=resolved_now,
                )
            elif bname == "temporal":
                assert plan.temporal_constraint is not None
                tc = plan.temporal_constraint
                callables[bname] = lambda b=branch, _tc=tc: b.retrieve_authorized(
                    auth_ctx=auth_ctx,
                    temporal_constraint=_tc,
                    top_k=resolved_branch_top_k,
                    keywords=plan.keywords,
                    subject_entity_ids=subject_entity_ids,
                    visibility_scope=visibility_scope,
                    now_utc=resolved_now,
                )

        # Execute activated branches with bounded concurrency.
        raw_results: dict[str, BranchResult] = {}
        authz_failure_reasons: list[str] = []

        if len(active_names) == 1 or self._max_concurrency == 1:
            for bname in active_names:
                br, authz_err = self._run_single_branch(
                    branch_name=bname,
                    fn=callables[bname],
                    correlation_id=auth_ctx.correlation_id,
                )
                raw_results[bname] = br
                if authz_err is not None:
                    authz_failure_reasons.append(authz_err)
        else:
            workers = min(self._max_concurrency, len(active_names))
            with ThreadPoolExecutor(
                max_workers=workers,
                thread_name_prefix="orbi-hybrid-branch",
            ) as executor:
                future_to_name = {
                    executor.submit(
                        self._run_single_branch,
                        branch_name=bname,
                        fn=callables[bname],
                        correlation_id=auth_ctx.correlation_id,
                    ): bname
                    for bname in active_names
                }
                for future in as_completed(future_to_name):
                    bname = future_to_name[future]
                    br, authz_err = future.result()
                    raw_results[bname] = br
                    if authz_err is not None:
                        authz_failure_reasons.append(authz_err)

        ordered_results: dict[str, BranchResult] = {
            bname: raw_results[bname] for bname in active_names
        }

        # CRITICAL SECURITY INVARIANT:
        # Authorization failures MUST fail closed for the entire retrieval — NEVER treated
        # as ordinary provider degradation.
        if authz_failure_reasons or any(br.failed_closed for br in ordered_results.values()):
            fc_reasons = [
                f"{bname}:{br.reason}"
                for bname, br in ordered_results.items()
                if br.failed_closed
            ]
            combined_reason = ";".join(dict.fromkeys([*authz_failure_reasons, *fc_reasons]))
            return HybridRetrievalResult(
                query_plan=plan,
                items=(),
                activated_branches=tuple(active_names),
                branch_results=ordered_results,
                graph_traversal=None,
                failed_closed=True,
                degraded=False,
                degraded_branches=(),
                reranker_name=self._reranker.name,
                reranker_fallback_used=False,
                policy_version=None,
                reason=combined_reason or "AUTHZ_FAILED_CLOSED",
            )

        # Defense-in-depth pre-fusion invariant check:
        # Never admit cross-tenant, non-ACTIVE (tombstoned), or other-user private units.
        sanitized_results: dict[str, BranchResult] = {}
        all_candidate_ids: list[UUID] = []
        for bname, br in ordered_results.items():
            safe_cands: list[BranchCandidate] = []
            for cand in br.candidates:
                unit = cand.unit
                if unit.tenant_id != auth_ctx.tenant_id:
                    continue
                if unit.deletion_state != DeletionState.ACTIVE:
                    continue
                if (
                    unit.visibility_scope == VisibilityScope.PRIVATE_USER
                    and unit.owner_principal != auth_ctx.actor_principal
                ):
                    continue
                safe_cands.append(cand)
                all_candidate_ids.append(cand.memory_unit_id)
            sanitized_results[bname] = BranchResult(
                branch_name=br.branch_name,
                candidates=tuple(safe_cands),
                failed_closed=False,
                degraded=br.degraded,
                reason=br.reason,
                policy_version=br.policy_version,
                graph_traversal=br.graph_traversal,
            )

        # Optional authoritative pre-fusion BranchAuthzFilter defense-in-depth check
        # (protects fusion even if a custom/injected branch skipped OpenFGA or tombstones).
        policy_version = self._extract_policy_version(sanitized_results)
        if self._authz_gate is not None and all_candidate_ids:
            active_belief_only = is_active_belief_only(plan.temporal_constraint)
            gate = self._authz_gate.filter_authorized_active_ids(
                auth_ctx=auth_ctx,
                candidate_ids=all_candidate_ids,
                active_belief_only=active_belief_only,
            )
            if gate.failed_closed:
                return HybridRetrievalResult(
                    query_plan=plan,
                    items=(),
                    activated_branches=tuple(active_names),
                    branch_results=ordered_results,
                    graph_traversal=None,
                    failed_closed=True,
                    degraded=False,
                    degraded_branches=(),
                    reranker_name=self._reranker.name,
                    reranker_fallback_used=False,
                    policy_version=None,
                    reason=gate.reason,
                )
            authorized_set = set(gate.authorized_ids)
            if gate.policy_version is not None:
                policy_version = gate.policy_version
            for bname, br in list(sanitized_results.items()):
                filtered_cands = tuple(
                    c for c in br.candidates if c.memory_unit_id in authorized_set
                )
                if len(filtered_cands) != len(br.candidates):
                    # Re-number ranks densely within the branch after stripping unauthorized rows.
                    renumbered = tuple(
                        BranchCandidate(
                            memory_unit_id=c.memory_unit_id,
                            branch_name=c.branch_name,
                            rank=i,
                            raw_score=c.raw_score,
                            unit=c.unit,
                            metadata=dict(c.metadata),
                        )
                        for i, c in enumerate(filtered_cands, start=1)
                    )
                    sanitized_results[bname] = BranchResult(
                        branch_name=br.branch_name,
                        candidates=renumbered,
                        failed_closed=False,
                        degraded=br.degraded,
                        reason=br.reason,
                        policy_version=br.policy_version,
                        graph_traversal=br.graph_traversal,
                    )

        # Stage 4: Reciprocal Rank Fusion across surviving pre-authorized branch results.
        fused = self._fusion.fuse(
            [sanitized_results[bname] for bname in active_names],
        )

        # Stage 5: Reranker interface with safe timeout/error fallback.
        reranked, fallback_used = safe_rerank(
            self._reranker,
            query=plan.raw_query,
            candidates=fused,
            limit=resolved_limit,
            timeout_seconds=self._reranker_timeout_seconds,
            correlation_id=auth_ctx.correlation_id,
        )

        degraded_branches = tuple(
            bname for bname in active_names if sanitized_results[bname].degraded
        )
        graph_res = sanitized_results.get("graph")
        graph_traversal: GraphTraversalResult | None = (
            graph_res.graph_traversal
            if graph_res is not None and not graph_res.degraded
            else None
        )

        degraded = bool(degraded_branches) or fallback_used
        reason = "OK"
        if degraded_branches and fallback_used:
            reason = f"DEGRADED_BRANCHES_AND_RERANKER_FALLBACK:{','.join(degraded_branches)}"
        elif degraded_branches:
            reason = f"DEGRADED_BRANCHES:{','.join(degraded_branches)}"
        elif fallback_used:
            reason = "RERANKER_FALLBACK"

        return HybridRetrievalResult(
            query_plan=plan,
            items=reranked,
            activated_branches=tuple(active_names),
            branch_results=sanitized_results,
            graph_traversal=graph_traversal,
            failed_closed=False,
            degraded=degraded,
            degraded_branches=degraded_branches,
            reranker_name="noop_fallback" if fallback_used else self._reranker.name,
            reranker_fallback_used=fallback_used,
            policy_version=policy_version,
            reason=reason,
        )

    @staticmethod
    def _run_single_branch(
        *,
        branch_name: str,
        fn: Callable[[], BranchResult],
        correlation_id: UUID | None,
    ) -> tuple[BranchResult, str | None]:
        """Run one branch, separating fail-closed authorization errors from provider degradation."""
        try:
            result = fn()
        except (MemoryAuthorizationError, MemoryAuthorizationUnavailableError) as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "memory.hybrid_retriever.branch_authz_failed_closed",
                f"Branch {branch_name!r} failed closed on authorization ({type(exc).__name__})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={"branch_name": branch_name, "error_type": type(exc).__name__},
            )
            br = BranchResult(
                branch_name=branch_name,
                candidates=(),
                failed_closed=True,
                degraded=False,
                reason=f"AUTHZ_ERROR:{type(exc).__name__}",
            )
            return (br, f"{branch_name}:{br.reason}")
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "memory.hybrid_retriever.branch_degraded",
                f"Branch {branch_name!r} degraded due to runtime error ({type(exc).__name__})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={"branch_name": branch_name, "error_type": type(exc).__name__},
            )
            br = BranchResult(
                branch_name=branch_name,
                candidates=(),
                failed_closed=False,
                degraded=True,
                reason=f"BRANCH_ERROR:{type(exc).__name__}",
            )
            return (br, None)

        if result.failed_closed:
            return (result, f"{branch_name}:{result.reason}")
        return (result, None)

    @staticmethod
    def _extract_policy_version(branch_results: Mapping[str, BranchResult]) -> int | None:
        versions = [
            br.policy_version
            for br in branch_results.values()
            if br.policy_version is not None
        ]
        return max(versions) if versions else None
