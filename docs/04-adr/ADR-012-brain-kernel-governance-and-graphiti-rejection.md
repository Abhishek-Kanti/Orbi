# ADR-012: Brain Kernel Governance Ownership & Rejection of External Lifecycle Frameworks (Graphiti)

- **Status**: Accepted
- **Date**: `2026-12-03`
- **Reassessment Reference**: Brain KG ADR-03
- **Drivers**: Multi-source trust dominance, deterministic entity resolution, OpenFGA household/B2B privacy, verified lineage deletion & anti-resurrection, token budget control
- **Extends**: [ADR-007](file:///f:/Projects/Orbi/docs/04-adr/ADR-007-memory-manager-abstraction-over-cognee.md), [ADR-008](file:///f:/Projects/Orbi/docs/04-adr/ADR-008-hybrid-memory-retrieval-architecture.md)

---

## Context

Orbi's Brain will ingest knowledge from heterogeneous sources with vastly different trust levels—including `SYSTEM_VERIFIED`, `USER_EXPLICIT`, `USER_INFERRED`, and `UNTRUSTED_EXTERNAL` (emails, shared documents, third-party calendar invites, web clips)—across single-owner and multi-member household Brains.

Frameworks such as **Graphiti** market themselves as temporal knowledge graph memory layers over Neo4j/FalkorDB. However, Graphiti is not a passive graph query engine: it is an opinionated end-to-end memory lifecycle framework that internally owns LLM-driven episode extraction, entity deduplication/merging, automatic temporal edge invalidation, and hybrid search.

---

## Decision

1. **Orbi's Brain Kernel Exclusively Owns Memory & Knowledge Governance:**
   - The Brain Kernel (`MOD-10`) remains the sole authority for:
     - **Trust-tier dominance:** Strict enforcement of `SYSTEM_VERIFIED > USER_EXPLICIT > USER_INFERRED > UNTRUSTED_EXTERNAL`, preventing lower-trust or external sources from silently overwriting higher-trust beliefs.
     - **Deterministic canonical entity resolution:** Extractors emit only turn-scoped `ProvisionalEntityMention` records and are strictly prohibited from supplying canonical `entity_id` values; `EntityResolver` exclusively owns 3-tier attribute matching (`STABLE_IDENTITY`, `TIME_VARYING`, `CONTEXTUAL`), canonical ID allocation, and human disambiguation (`DISAMBIGUATE_ENTITY`).
     - **Sensitivity & clarification quarantine:** Deterministic Tier-A secret blocking, Tier-B explicit confirmation latching, and conflict/sharing/deletion quarantine in `orbi_memory.memory_resolution_candidates`.
     - **Bitemporal versioning & lineage-aware deletion:** Explicit separation of `SUPERSEDE_SUCCESSION` vs. `SUPERSEDE_CORRECTION`, verified supersession-lineage deletion cascades, hash-only anti-resurrection tombstones, and fail-closed zero-retrievability verification.
     - **Provider-independent retrieval orchestration & cost control:** Deterministic query understanding, selective branch activation, RRF fusion, and bounded LLM token/call budgets.

2. **Do Not Adopt Graphiti (or Equivalent Autonomous Memory Frameworks) as the Core Knowledge Lifecycle Layer:**
   - Graphiti is explicitly **rejected** as a dependency or lifecycle layer because its internal LLM entity merging, automatic temporal edge invalidation, lack of per-source OpenFGA zero-permission-unioning, lack of lineage-verified deletion/anti-resurrection, and internal LLM call loops directly violate Orbi's Brain invariants.
   - Conceptual patterns inspired by temporal KG systems (e.g., modeling Events and Decisions as first-class entity types and projecting temporal validity bounds onto derived edges) SHALL be implemented inside Orbi's governed Brain Kernel rather than delegated to an external lifecycle framework.

---

## Consequences

### Positive
- Preserves strict security, trust, privacy, and deletion invariants across multi-member households and untrusted external connectors.
- Avoids opaque third-party prompt templates, uncontrolled LLM token spend, and framework lock-in.
- Keeps any future graph backend strictly confined to a passive, replaceable derived query engine behind `KnowledgeGraphQueryPort`.

### Negative / Risks
- Orbi's Brain team owns maintaining its own extraction prompts, entity resolution heuristics, and ontology evolution rather than outsourcing them to a turnkey memory framework.
