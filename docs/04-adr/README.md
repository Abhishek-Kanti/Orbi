# Orbi — Architecture Decision Records (ADRs)

- **Phase**: `04-ADR`
- **Last Updated**: `2026-12-03`

---

## Index of Architectural Decisions

| ADR ID | Title | Status | Evaluation Gate(s) | Related Decisions / Principles |
| :--- | :--- | :--- | :--- | :--- |
| **[ADR-001](file:///f:/Projects/Orbi/docs/04-adr/ADR-001-modular-monolith-and-resource-isolation.md)** | Governed Modular Monolith Runtime & Three-Zone Resource Isolation | **Accepted** *(VM Sizing Pending Eval)* | `EVAL-05` *(OCI VM Benchmark)*, `OQ-01` *(Dashboard UI)* | Decisions 1, 5; Clarification E; `AP-05`, `AP-08`, `AP-09` |
| **[ADR-002](file:///f:/Projects/Orbi/docs/04-adr/ADR-002-household-openfga-and-two-stage-discovery.md)** | Household-Extensible OpenFGA Model & Two-Stage Tool Discovery | **Accepted** | `—` | Decision 2; Clarification A; `AP-01`, `AP-02`, `AP-10` |
| **[ADR-003](file:///f:/Projects/Orbi/docs/04-adr/ADR-003-provider-independent-decision-and-llm-adapters.md)** | Provider-Independent Decision Service & LLM Model Adapters | **Accepted** *(Jev Optional Pending Eval)* | `EVAL-01` *(Jev Benchmark)*, `OQ-04` *(Initial LLM/Budgets)* | Decisions 3, 4; Clarification B; `AP-08`, `AP-09` |
| **[ADR-004](file:///f:/Projects/Orbi/docs/04-adr/ADR-004-cryptographic-action-bound-approvals.md)** | Cryptographic Action-Bound Approval Integrity | **Accepted** | `EVAL-04` *(`CONDITIONAL PASS`, 2026-11-18)*, `OQ-08` *(Matrix/TTLs)* | Decision 8; Clarification C; `AP-03`, `AP-06`, `AP-07` |
| **[ADR-005](file:///f:/Projects/Orbi/docs/04-adr/ADR-005-markdown-skill-packages-and-script-sandboxing.md)** | Versioned Markdown Skill Packages & Supporting Script Sandboxing | **Accepted** *(Sandbox Runtime Pending Eval)* | `EVAL-06` / `OQ-11` *(Sandbox Tech)* | Decision 7; Clarification D; `AP-01`, `AP-04`, `AP-06` |
| **[ADR-006](file:///f:/Projects/Orbi/docs/04-adr/ADR-006-layered-windows-companion-execution.md)** | Layered Windows Companion Execution & Home IoT Boundary | **Accepted** *(UIA/Vision Thresholds Pending Eval)* | `EVAL-02` *(UIA/Vision Spike)*, `OQ-12` | Decisions 9, 10; `AP-05`, `AP-06`, `AP-10` |
| **[ADR-007](file:///f:/Projects/Orbi/docs/04-adr/ADR-007-memory-manager-abstraction-over-cognee.md)** | `MOD-10: Memory Manager` Ownership & Replaceable `CogneeAdapter` Boundary | **Accepted** *(Capabilities & Backends Pending Eval)* | `EVAL-03` / `OQ-06` *(6-Dim Audit & Backends)* | Decision 6; `AP-04`, `AP-09` |
| **[ADR-008](file:///f:/Projects/Orbi/docs/04-adr/ADR-008-hybrid-memory-retrieval-architecture.md)** | Hybrid Memory Retrieval Architecture & Per-Branch OpenFGA Authorization | **Accepted** *(BM25, RRF & Reranker Pending Eval)* | `EVAL-03`, `EVAL-07`, `OQ-06`, `OQ-13`, `OQ-14` | Hybrid Retrieval Mandate; `FR-MS-08`–`13`; `AP-02`, `AP-04`, `AP-09` |
| **[ADR-009](file:///f:/Projects/Orbi/docs/04-adr/ADR-009-autonomous-agent-automation-platform.md)** | Autonomous Agent-Driven Automation Platform & Non-Inherited Delegation | **Accepted** *(Quotas, Condition DSL & Phabric Packaging Pending Eval)* | `EVAL-05`, `EVAL-08`, `OQ-15`–`OQ-17` | Autonomous Automation Clarification; `FR-AT-01`–`10`; `AP-01`–`10` |
| **[ADR-010](file:///f:/Projects/Orbi/docs/04-adr/ADR-010-authoritative-brain-ledger-and-derived-kg.md)** | PostgreSQL Authoritative Brain Ledger & Benchmark-Gated Derived Knowledge Graph *(Brain KG ADR-01)* | **Accepted** *(External KG Backend Pending Benchmark Gate)* | `PG vs. Neo4j vs. Apache AGE Benchmark` | Orbi's Brain Vision; `ADR-007`, `ADR-008`; `AP-04`, `AP-08`, `AP-09` |
| **[ADR-011](file:///f:/Projects/Orbi/docs/04-adr/ADR-011-split-graph-ports-and-async-outbox-boundary.md)** | Split Graph Ports, Query-First Derived Port, Zero Dual-Writes & Outbox Remediation *(Brain KG ADR-02)* | **Accepted** *(Projection Sync Port & Outbox Remediation Gated Before External KG)* | `Pre-External-KG Outbox Remediation` | `ADR-010`, `ADR-013`; `AP-04`, `AP-09` |
| **[ADR-012](file:///f:/Projects/Orbi/docs/04-adr/ADR-012-brain-kernel-governance-and-graphiti-rejection.md)** | Brain Kernel Governance Ownership & Rejection of External Lifecycle Frameworks (Graphiti) *(Brain KG ADR-03)* | **Accepted** | `—` | `ADR-007`, `ADR-008`; Trust Dominance, Entity Resolution & Lineage Deletion |
| **[ADR-013](file:///f:/Projects/Orbi/docs/04-adr/ADR-013-two-phase-authorized-multi-hop-graph-retrieval.md)** | Mandatory Two-Phase Zero-Permission-Unioning Authorization for Bounded 3–5 Hop Graph Retrieval *(Brain KG ADR-04)* | **Accepted** | `Multi-Hop Authz Regression Suite` | `ADR-002`, `ADR-008`; `FR-MS-12`, `NFR-SEC-04` |
| **[ADR-014](file:///f:/Projects/Orbi/docs/04-adr/ADR-014-brain-independence-extensible-ontology-and-b2b-seams.md)** | Brain Independence, Small Versioned Extensible Ontology & Future B2B Seams *(Brain KG ADR-05)* | **Accepted** *(Physical Extraction & B2B Protocol Deferred)* | `—` | `ADR-002`, `ADR-010`, `ADR-011`; Personal/Household Brain & B2B Compatibility |
| **[ADR-015](file:///f:/Projects/Orbi/docs/04-adr/ADR-015-noca-execution-bridge-and-hil-intelligence.md)** | NVIDIA NOCA Execution Bridge, Desktop Concurrency & Governed HIL Semantics | **Accepted** *(Phase 0 Protocol Verified; Live WSL2/OpenShell Pending Host Provisioning)* | `NOCA Phase 0 (P0-01–P0-07)` | `ADR-002`, `ADR-004`, `ADR-006`, `ADR-010`; 3-Tier Kill-Switch & Dual Concurrency |

---

## Status Definitions

- **Accepted**: Architectural decision confirmed by the project owner and locked for HLD/LLD.
- **Accepted *(Pending Eval)***: Architectural pattern is confirmed, while specific vendor inclusion or sizing parameters remain explicitly gated on empirical spike verification (`EVAL-01`–`EVAL-08`) before finalizing HLD.
- **Superseded**: Replaced by a later ADR.
