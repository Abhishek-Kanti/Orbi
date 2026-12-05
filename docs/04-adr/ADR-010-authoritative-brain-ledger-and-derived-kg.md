# ADR-010: PostgreSQL Authoritative Brain Ledger & Benchmark-Gated Derived Knowledge Graph

- **Status**: Accepted *(Derived External KG Backend Pending Multi-Source Benchmark Gate)*
- **Date**: `2026-12-03`
- **Reassessment Reference**: Brain KG ADR-01
- **Drivers**: Orbi's Brain independent persistent knowledge vision, Personal/Household Brain governance, Principles `AP-04`, `AP-08`, `AP-09`
- **Extends**: [ADR-007](file:///f:/Projects/Orbi/docs/04-adr/ADR-007-memory-manager-abstraction-over-cognee.md), [ADR-008](file:///f:/Projects/Orbi/docs/04-adr/ADR-008-hybrid-memory-retrieval-architecture.md)

---

## Context

Orbi's Brain is evolving from an internal assistant memory module into a persistent, independently usable Personal/Household knowledge system capable of ingesting multi-source knowledge (emails, meetings, calendars, documents, GitHub, wearables), serving multiple LLM clients (Orbi, Claude, ChatGPT), reasoning over entities, relationships, events, and decisions over time, and later connecting Brain-to-Brain (B2B) or scaling toward Company Brain deployments.

Currently, `MOD-10` stores both canonical memories (`orbi_memory.memory_units`) and source-attributed relational graph facts (`memory_entities`, `memory_entity_assertions`, `memory_edges`, `memory_edge_sources`) in PostgreSQL, with 1–2 hop Python BFS traversal in `MemoryFoundationStore.traverse_authorized_graph`. While PostgreSQL satisfies ACID governance, lineage deletion, anti-resurrection, and lightweight Personal Brain deployments cleanly, multi-source graphs over years can grow dense with hub supernodes and require bounded 3–5 hop relational/causal path reasoning where a dedicated graph query engine may provide a material advantage.

However, adopting a dedicated graph database prematurely—or allowing it to become an authoritative store—would introduce unnecessary operational overhead for lightweight Personal Brain deployments and jeopardize MOD-10's ACID bitemporal, lineage-deletion, and authorization guarantees.

---

## Decision

1. **PostgreSQL Is Permanently the Authoritative Brain Ledger:**
   - PostgreSQL (`orbi_memory`) remains the sole authoritative system of record for:
     - `MemoryUnit` records (content, summary, trust tier, visibility scope, provenance, bitemporal `valid_from`/`valid_to` and `recorded_from`/`recorded_to`, `superseded_by`, `resolution_origin`, `deletion_state`, and hash-only anti-resurrection tombstones).
     - **Authoritative graph facts** (`memory_entities`, `memory_entity_assertions`, `memory_edges`, `memory_edge_sources`) committed atomically in the same PostgreSQL transaction as `memory_units`.
     - Clarification quarantine (`memory_resolution_candidates`), durable outbox state (`memory_sync_outbox`, `memory_sync_processed_events`), and deletion verification state (`memory_deletion_requests`).
   - Plaintext memory content (`MemoryUnit.content`, `MemoryUnit.summary`) MUST NEVER be replicated into any external graph database.

2. **PostgreSQL Is the Default Personal Brain Deployment:**
   - PostgreSQL-only remains the default, first-class deployment profile for Personal and lightweight Household Brains (single database, low memory footprint, zero cross-store sync lag).

3. **External Knowledge Graph Backends Are Strictly Derived, Rebuildable Candidates — Not a Production Commitment:**
   - Any external graph backend (such as **Neo4j** or **Apache AGE**—both treated as **candidates**, not a committed production dependency) MUST operate strictly as a **derived, asynchronously synchronized, deterministically rebuildable query projection** sourced from PostgreSQL's authoritative ledger.
   - Adopting an external graph backend for production is explicitly **gated on a quantitative multi-source synthetic benchmark** comparing:
     1. Tuned PostgreSQL-native graph queries (indexed / recursive CTE + `pg_trgm`),
     2. Derived **Neo4j**, and
     3. **Apache AGE** (evaluated as an in-PostgreSQL openCypher option),
     across realistic multi-source densities (10k / 100k / 500k edges with hub supernodes and bounded 2–5 hop entity/event/decision queries) and operational memory/latency budgets.
   - Rollback from any future external graph backend to PostgreSQL MUST remain a configuration switch with zero authoritative data loss.

---

## Consequences

### Positive
- Preserves single-database ACID correctness for bitemporal updates, supersession lineage deletion, tombstones, and entity resolution.
- Keeps local/self-hosted Personal Brain deployments lightweight and operationally simple on PostgreSQL by default.
- Prevents premature lock-in or operational sprawl while keeping a clear, benchmark-gated path to Neo4j or another graph engine when scale or 3–5 hop query complexity justifies it.
- Guarantees any future external graph store can be wiped and deterministically rebuilt from PostgreSQL.

### Negative / Risks
- PostgreSQL retains normalized graph-fact tables permanently even if a derived external graph engine is later enabled, adding modest storage overhead in exchange for authoritative recoverability.
- Introducing an external derived graph engine in a future phase will require outbox synchronization, projection versioning, and drift-reconciliation tooling (tracked in [ADR-011](file:///f:/Projects/Orbi/docs/04-adr/ADR-011-split-graph-ports-and-async-outbox-boundary.md)).
