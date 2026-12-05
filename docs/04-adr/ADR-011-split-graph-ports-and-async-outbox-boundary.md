# ADR-011: Split Graph Ports, Query-First Derived Port, Zero Dual-Writes & Outbox Remediation

- **Status**: Accepted *(Phase 1 Implements Authoritative Store + Query-Only Derived Port; Projection Sync Port & Outbox Remediation Gated Before External KG)*
- **Date**: `2026-12-03`
- **Reassessment Reference**: Brain KG ADR-02
- **Drivers**: Clean MOD-10 internal boundaries, PostgreSQL transaction safety, avoiding misleading no-op abstractions, future backend replaceability
- **Related ADRs**: [ADR-010](file:///f:/Projects/Orbi/docs/04-adr/ADR-010-authoritative-brain-ledger-and-derived-kg.md), [ADR-013](file:///f:/Projects/Orbi/docs/04-adr/ADR-013-two-phase-authorized-multi-hop-graph-retrieval.md)

---

## Context

In the current `MOD-10` implementation (`HEAD` at `36180e7`), graph persistence, entity-profile loading, seed lookup, traversal, and deletion pruning are scattered across `MemoryFoundationStore` (`store.py`), `MemoryResolutionEngine` (`resolution.py`, calling private `self._store._write_graph_projections`), `PostgresGraphBranch` (`branches.py`), and `EntityResolver` (`entity_resolver.py`) using raw SQL.

A single monolithic `KnowledgeGraphPort` combining authoritative graph writes with derived graph queries would create two architectural flaws:
1. Authoritative graph-fact writes MUST participate in the same PostgreSQL ACID transaction as `memory_units` + `memory_sync_outbox` + audit logging, and `EntityResolver` MUST read authoritative entity facts without async lag.
2. Exposing `upsert`/`retire`/`prune`/`verify` projection-sync methods on a PostgreSQL-only query adapter would force misleading no-op methods, because PostgreSQL's authoritative graph tables are already updated synchronously in-transaction.

In addition, auditing `orbi_memory.memory_sync_outbox` revealed a latent defect: `MemoryResolutionEngine` currently enqueues `METADATA_UPDATE` (`resolution.py:2837`) and `RETIRE_BELIEF` (`resolution.py:3057`) rows as `PENDING` with **no active background consumer polling them**, and `memory_deletion_requests.graph_recomputed_done` is currently flipped inside the PostgreSQL transaction (`store.py:2760`).

---

## Decision

1. **Split Graph Responsibilities Into Dedicated, Honest Interfaces (No Misleading No-Ops):**
   - **`AuthoritativeGraphFactStore` (Phase 1 — PostgreSQL-transactional only):**
     - Exclusively owns transactional writes, authoritative reads, deletion-dependency collection, authoritative pruning, and absence verification over `orbi_memory.memory_entities`, `memory_entity_assertions`, `memory_edges`, and `memory_edge_sources`.
     - Explicitly accepts the caller's PostgreSQL connection/transaction (`conn`) for write/prune operations so `MemoryFoundationStore` and `MemoryResolutionEngine` preserve single-transaction ACID atomicity without calling private `_write_graph_projections` helpers.
     - Serves lag-free authoritative entity profiles and IDs to `EntityResolver` (gated by `BranchAuthzFilter`). Phase 2 outbox/rebuild read helpers (such as `load_unit_facts`) are deferred until the external projection worker is actually introduced.
   - **`KnowledgeGraphQueryPort` (Phase 1 — Query-only, backend-independent):**
     - Exposes **only read/query operations** in Phase 1: `find_seed_entities(...)` and `traverse_subgraph(...)` using pure domain DTOs (`GraphTraversalQuery`, `GraphSeedCandidate`, `RawGraphSubgraph`) with zero SQL, zero Cypher, zero PostgreSQL connections, and zero fake no-op mutation methods.
     - Implemented in Phase 1 by `PostgresKnowledgeGraphQueryAdapter`.
   - **`DerivedGraphProjectionSyncPort` (Phase 2 — Introduced ONLY with external projection worker):**
     - A separate, narrow projection-lifecycle `Protocol` (`upsert_unit_projection`, `retire_unit_projection`, `prune_unit_sources`, `verify_unit_sources_absent`, `health_check`) introduced alongside the independent `GRAPH_PROJECTION` outbox consumer and external KG adapter.
     - External derived adapters (e.g., a future `Neo4jKnowledgeGraphAdapter`) implement both `KnowledgeGraphQueryPort` and `DerivedGraphProjectionSyncPort`; `PostgresKnowledgeGraphQueryAdapter` never carries fake no-op lifecycle methods.
   - **`RetrievalBranchPort` & `MemoryRetrievalPort` (Phase 1):**
     - `RetrievalBranchPort` formalizes the branch contract inside `HybridMemoryRetriever` (FTS, Vector, Graph, Temporal, and future B2B peer branches). `RetrievalBranchPort.execute()` MUST be a thin single-path adapter delegating directly to the branch's authoritative execution logic—never creating a second execution path with divergent authorization or error semantics.
     - `MemoryRetrievalPort` formalizes the read boundary for `tools/memory.py`, `mod01_telegram/bindings.py`, `MemoryResolutionEngine`, and future Brain API/MCP clients.
   - **No Generic `MemoryRepository`:** Do NOT wrap all of `MemoryFoundationStore` in a generic CRUD repository, since PostgreSQL permanently owns the authoritative `MemoryUnit` ledger, locking, and outbox.

2. **Prohibit Synchronous Dual-Writes:**
   - Synchronous dual-writes between PostgreSQL and any external graph database are strictly prohibited.
   - All future external graph projection updates and deletions MUST flow asynchronously via PostgreSQL's transactional outbox with idempotent `MERGE`/prune semantics, monotonic `source_version` guards, authoritative pre-write `deletion_state == 'ACTIVE'` re-checks, bounded retries, and `DEAD_LETTERED` handling.

3. **Track & Remediate Unconsumed Outbox Events Separately Before External KG Integration:**
   - The latent unconsumed `METADATA_UPDATE` and `RETIRE_BELIEF` rows in `orbi_memory.memory_sync_outbox` MUST be investigated and remediated as a **separate, dedicated pre-external-KG workstream** (not bundled into Phase 1's migration-free refactor).
   - Before any external KG adapter is enabled, `memory_sync_outbox` MUST be upgraded with explicit `target_consumer` routing (e.g., `ACL`, `EMBEDDING`, `GRAPH_PROJECTION`, `DELETION_COORDINATOR`), monotonic `source_version` tracking, clean disposition of historical/unconsumed `METADATA_UPDATE` and `RETIRE_BELIEF` rows, and decoupled `graph_recomputed_done` verification against `DerivedGraphProjectionSyncPort.verify_unit_sources_absent()`.

---

## Consequences

### Positive
- Preserves exact PostgreSQL ACID transaction boundaries while cleanly removing raw graph SQL from `MemoryResolutionEngine`, `EntityResolver`, and `GraphRetrievalBranch`.
- Eliminates misleading no-op lifecycle methods from the PostgreSQL-only implementation while keeping the eventual external adapter seam clean via Interface Segregation.
- Prevents stale unconsumed `METADATA_UPDATE` / `RETIRE_BELIEF` backlog from causing a replay storm or outbox index bloat when an external graph consumer is introduced.

### Negative / Risks
- Maintaining two graph interfaces (`AuthoritativeGraphFactStore` + `KnowledgeGraphQueryPort`) requires discipline so callers never route graph traversal through `AuthoritativeGraphFactStore` or authoritative entity resolution through an eventually consistent external `KnowledgeGraphQueryPort`.
- Outbox remediation requires a targeted follow-up migration prior to Phase 2/3 external KG work.
