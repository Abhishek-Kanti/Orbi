# ADR-013: Mandatory Two-Phase Zero-Permission-Unioning Authorization for Bounded 3–5 Hop Graph Retrieval

- **Status**: Accepted
- **Date**: `2026-12-03`
- **Reassessment Reference**: Brain KG ADR-04
- **Drivers**: `FR-MS-12`, `NFR-SEC-04`, zero permission unioning, multi-member Household Brain privacy, bounded 3–5 hop relational reasoning, fail-closed deletion enforcement
- **Extends**: [ADR-002](file:///f:/Projects/Orbi/docs/04-adr/ADR-002-household-openfga-and-two-stage-discovery.md), [ADR-008](file:///f:/Projects/Orbi/docs/04-adr/ADR-008-hybrid-memory-retrieval-architecture.md)

---

## Context

Under the Orbi's Brain vision, multiple household members (and later external LLM clients or B2B peers) interact with shared and private knowledge in the same Brain. A single convergent entity (e.g., `person:alex` or `project:apollo`) may accumulate assertions and edges contributed by both `SHARED_TENANT` and `PRIVATE_USER` `MemoryUnit`s, and multi-hop reasoning requires bounded **3–5 hop** traversals across entities, events, decisions, and artifacts.

An audit of `PostgresGraphBranch._resolve_seed_entity_ids` (`branches.py:645-659`) and `MemoryFoundationStore.traverse_authorized_graph` (`store.py:3153-3393`) highlighted two important requirements:
1. Structural seed matching on `memory_entities` (`entity_id` / `canonical_key`) currently runs prior to verifying whether the actor is authorized to read any backing `memory_entity_assertions` or `memory_edge_sources` for that entity.
2. Raising traversal depth from 1–2 hops to bounded 3–5 hops increases both the risk of hub-node fan-out and the risk that an unauthorized intermediate node or edge could inadvertently bridge two otherwise authorized endpoints if path construction occurred before authorization.

---

## Decision

1. **Mandatory Two-Phase Graph Retrieval Security Contract:**
   Every graph retrieval flow—whether backed by PostgreSQL or any future external graph engine—MUST enforce a strict two-phase contract:
   - **Phase A — Raw Bounded Candidate Discovery (`KnowledgeGraphQueryPort`):**
     - The graph query adapter executes tenant/brain-scoped seed lookup and bounded subgraph expansion (`max_hops` in `1..5`, default `2`, with explicit `max_degree_per_node`, `max_edges`, and `max_paths` ceilings to protect against supernode fan-out).
     - The adapter returns **raw candidate evidence** (`GraphSeedCandidate`, `RawGraphSubgraph`) where:
       - **`GraphSeedCandidate.source_memory_unit_ids` carries strictly match-specific provenance** — the exact `memory_unit_id`(s) supporting that candidate's specific `match_basis`, never an indiscriminate union of all sources attached to the entity.
       - **Every entity assertion and every edge retains strictly its own backing `source_memory_unit_ids`.**
     - The adapter makes **zero** authorization decisions and exposes **nothing** directly to callers, fusion, reranking, or LLM context.
   - **Phase B — Mandatory Pre-Exposure Authorization & Distinct Edge / Assertion / Path Enforcement (`BranchAuthzFilter` inside Brain Kernel):**
     - **Before exposing any `entity_id`, `canonical_key`, `entity_type`, entity name, label, attribute, edge, or path information**, the Brain Kernel executes `BranchAuthzFilter.filter_authorized_active_ids(...)`:
       - **Gate A (Authoritative PostgreSQL):** Rejects missing units, tombstoned/non-`ACTIVE` units (`REQUESTED`, `PENDING_PROPAGATION`, `COMPLETED`, `FAILED_REQUIRES_RECONCILIATION`), retired beliefs when `active_belief_only=True`, and cross-user `PRIVATE_USER` records.
       - **Gate B (Fail-Closed OpenFGA):** Authorizes every surviving `source_memory_unit_id` for `auth_ctx.actor_principal`. Any OpenFGA error or unavailability MUST fail closed for the **entire retrieval** (`failed_closed=True`, zero results).
     - **Match-specific seed authorization:** A seed discovered via an assertion label is authorized ONLY if the exact matching assertion's `memory_unit_id` passes `BranchAuthzFilter`; a seed discovered via structural evidence (`entity_id`/`canonical_key`) is authorized ONLY if provenance specifically establishing authorization for that structural match passes `BranchAuthzFilter`. An entity having one unrelated shared assertion MUST NEVER authorize a seed discovered through another user's private label, canonical key, or structural evidence.
     - **Structural metadata protection (fail-closed when provenance cannot establish authorization):**
       - `labels` and `attributes` require per-row `memory_entity_assertions.memory_unit_id` authorization.
       - `entity_type` and `canonical_key` MUST NEVER be exposed merely because an unrelated assertion or an authorized edge references the entity; where provenance cannot establish authorization for structural metadata, fail closed (redact/omit structural metadata rather than leaking table-level values).
       - `entity_id` is exposed ONLY when backed by an authorized entity assertion OR when directly referenced as an endpoint of a surviving authorized edge (without exposing unverified descriptive or structural metadata on that endpoint).
     - **Three strictly distinct Phase B stages:**
       1. **Edge-source authorization:** Each edge retains strictly its own authorized `memory_edge_sources.memory_unit_id`s; edges with zero surviving authorized sources are dropped. **An authorized edge MUST NOT implicitly authorize private endpoint metadata (`entity_type`, `canonical_key`, `labels`, `attributes`).**
       2. **Entity-assertion authorization:** Each entity assertion is authorized independently from edges; assertions with zero surviving authorized sources are dropped (zero permission unioning).
       3. **Authorized path reconstruction:** Multi-hop path assembly (bounded `1..5` hops, default `2`) runs **exclusively over the post-authorization edge adjacency graph**. **No unauthorized intermediate node or edge may ever bridge two otherwise authorized endpoints.**
     - **Missing provenance fails closed:** Any seed, node, assertion, structural metadata field, or edge lacking valid `source_memory_unit_id` provenance fails closed and is discarded.

2. **Graceful Degradation vs. Authorization Fail-Closed:**
   - If a future external graph query backend is unavailable or times out, the graph branch degrades gracefully (`degraded=True`, `degraded_branches=("graph",)`), allowing FTS, Vector, and Temporal branches to return authorized PostgreSQL results.
   - OpenFGA or Gate A unavailability is NEVER treated as degradation—it always fails closed across the entire retrieval.

---

## Consequences

### Positive
- Eliminates structural seed-existence oracle leaks and guarantees zero permission unioning across shared/private convergent entities.
- Mathematically prevents multi-hop inference bridges through unauthorized intermediate nodes or edges across 1–5 hop traversals.
- Ensures stale external graph projections can never bypass PostgreSQL deletion states or OpenFGA revocations.

### Negative / Risks
- Batched Gate A + OpenFGA verification over larger 3–5 hop candidate subgraphs adds latency proportional to unique candidate `source_memory_unit_ids`; mitigated by `max_degree_per_node`, `max_edges`, `max_paths`, and temporal pre-filtering bounds inside `GraphTraversalQuery`.
