# ADR-014: Brain Independence, Small Versioned Extensible Ontology & Future B2B Seams

- **Status**: Accepted *(Ontology Conventions & Seams Required Now; Standalone Physical Extraction & B2B Protocol Deferred)*
- **Date**: `2026-12-03`
- **Reassessment Reference**: Brain KG ADR-05
- **Drivers**: Independent Orbi's Brain vision, multi-source connectors (email, meetings, calendar, docs, GitHub, wearables), multi-LLM clients (Orbi, Claude, ChatGPT), future B2B protocol & Company Brain evolution
- **Related ADRs**: [ADR-002](file:///f:/Projects/Orbi/docs/04-adr/ADR-002-household-openfga-and-two-stage-discovery.md), [ADR-010](file:///f:/Projects/Orbi/docs/04-adr/ADR-010-authoritative-brain-ledger-and-derived-kg.md), [ADR-011](file:///f:/Projects/Orbi/docs/04-adr/ADR-011-split-graph-ports-and-async-outbox-boundary.md)

---

## Context

Orbi's Brain must serve as a persistent, independently usable knowledge system for a personal administrator or household—not an Orbi-only internal store—while avoiding premature implementation of Brain-to-Brain (B2B) federation or Company Brain features.

Inspection of the current `orbi_memory` schema (`0007`–`0010`) shows two friction points for this evolution:
1. `orbi_memory` currently holds hard cross-schema foreign keys to `orbi_app.tenants`, `orbi_app.tenant_memberships`, `orbi_app.tasks`, and `orbi_app.interaction_requests`, and `memory_extraction_jobs.task_id` is `NOT NULL REFERENCES orbi_app.tasks(task_id)`.
2. `memory_entities.entity_type` and `memory_edges.predicate` are unconstrained free-text columns with no normalization or ontology versioning, which risks predicate fragmentation across future connectors (email, meetings, calendars, docs, GitHub, wearables).

---

## Decision

1. **Preserve Brain Independence & Freeze New Orbi-Runtime Coupling:**
   - Treat `tenant_id` consistently as a globally unique **`brain_id` (UUID)**; all entities, edges, assertions, and `MemoryUnit`s remain strictly namespaced by `brain_id`.
   - **Freeze new dependencies** from `MOD-10` / `orbi_memory` onto `orbi_app.tasks`, `orbi_app.interaction_requests`, or MOD-04/MOD-03/MOD-01 runtime internals. Existing FKs remain untouched in Phase 1 (zero migrations), while all new Brain ports, retrieval DTOs, and future connector ingestion contracts MUST NOT require an Orbi `task_id`.
   - Keep `MOD-04` runtime, `MOD-03` conversations, `MOD-01` Telegram handlers, and existing `memory.search` / `memory.remember` / `memory.forget` tool contracts completely decoupled from graph storage implementations via `MemoryRetrievalPort`.

2. **Adopt a Small, Versioned, Extensible, Non-Destructive Core Ontology (No Rigid Ontology Framework):**
   - Introduce a lightweight, pure-Python ontology helper (`ontology.py`) versioned by an explicit semantic version constant (`ONTOLOGY_VERSION = "1.0.0"`), requiring **zero database migrations**.
   - **Canonical core entity types:** `person`, `organization`, `place`, `project`, `topic`, `preference`, `asset`, `event`, `decision`, `commitment`, `artifact`.
   - **Explicit, tested predicate & type synonym normalization:** Apply only explicit, unit-tested synonym mappings (e.g., `works_for` / `employed_at` → `works_at`, `resides_in` / `lives_at` → `lives_in`, `made_decision` / `decided_on` → `decided_in`, `participated_in` → `attended`) while **passing unknown/extension entity types and predicates through cleanly** without error.
   - **Strictly non-destructive guarantees:**
     - Ontology introduction MUST NOT change existing entity identity (`entity_id`), `canonical_key`, or historical assertion semantics as a side effect.
     - Original predicates and original entity types MUST be preserved alongside `ontology_version` in provenance metadata whenever normalization is applied.
     - Ontology helpers MUST NOT perform automatic entity merging or historical graph rewrites.
   - Do NOT build a heavy OWL/RDF schema engine or enforce rigid database `CHECK` enums on `entity_type`/`predicate`.

3. **Preserve Future Brain-to-Brain (B2B) & Company Brain Compatibility Without Implementing Them Now:**
   - **No DB or graph merging:** Future B2B connections will query permitted knowledge strictly through Source-Brain-authorized `MemoryRetrievalPort` APIs (pluggable as a remote `RetrievalBranchPort`), keeping every Brain's PostgreSQL ledger and derived graph isolated.
   - **Source-Brain OpenFGA authority:** Authorization always executes inside the owning Source Brain before any fact leaves that Brain. Never assume flat `private_user` vs. `shared_tenant` as the only visibility model in graph or retrieval code—keep OpenFGA + `MemoryVisibilityPolicy` authoritative so future per-connection B2B grants or Company Brain team/RBAC relations extend cleanly.
   - **Revocable `memory_unit_id`-keyed provenance:** Every derived graph assertion, edge, and retrieval result remains keyed by `(brain_id, memory_unit_id)` with extensible provenance metadata so future cross-Brain provenance attribution and revocation/cache invalidation layer on without schema rewrites.

---

## Consequences

### Positive
- Prevents predicate fragmentation across future multi-source connectors while remaining lightweight, reversible, and migration-free.
- Protects Brain independence and future B2B / Company Brain evolution at near-zero immediate engineering cost.
- Avoids overengineering a premature ontology engine or distributed B2B protocol.

### Negative / Risks
- Existing `orbi_memory` foreign keys to `orbi_app.*` remain until a future standalone-Brain packaging phase physically separates Brain identity/membership from `orbi_app`.
- Ontology normalization rules will require versioned migration notes whenever canonical mappings change in future `ONTOLOGY_VERSION` releases.
