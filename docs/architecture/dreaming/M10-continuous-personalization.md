# Orbi MOD-11 Dreaming — M10: Continuous Personalization Architecture

- **Status**: Implemented (Unit, In-Memory & Benchmark verified; Live PostgreSQL/OpenFGA offline)
- **Branch**: `feature/dreaming`
- **Module**: `src/orbi/modules/mod11_dreaming/personalization.py`

## 1. Goals & Non-Goals
- **Goals**: Evidence-backed, context-aware, reversible continuous personalization routed through M8 review and MOD-10 governance.
- **Non-Goals**: M11 autonomy, M12 operational hardening, autonomous memory mutation/retirement, or duplicating MOD-10's authoritative ledger.

## 2. Data Flow
```text
[MOD-03 Experiences] ─▶ [M2-M5 Pipeline + M9-B Temporal + M9-C Feedback + M9-E Strategy]
                                   │
                                   ▼
                     [PersonalizationSignal]
                                   │
[MOD-10 Read-Only] ────▶ [ContinuousPersonalizationEngine] ──(Proposals/MemoryCandidate)──▶ [M8 ProposalReviewService] ──▶ [MOD-10]
                                   │
[Downstream Orbi] ◀──── [PersonalizationContextProvider (fail-closed, read-only)] ◀── [MOD-10 + M9-C Feedback Filter]
```

## 3. Domain Contracts & Lifecycle
- `PersonalizationDimension`: `communication`, `response_detail`, `formatting`, `interaction`, `workflow`, `constraint`, `exclusion`.
- `PersonalizationLifecycleState`: `EVIDENCE_COLLECTION` -> `SIGNAL_EXTRACTION` -> `CANDIDATE` -> `EVALUATION` -> `REVIEW_PENDING` -> `ACTIVE` -> `REVISED` / `SUPERSEDED` / `EXPIRED` / `WITHDRAWN` (validated by `validate_personalization_transition`).
- `PersonalizationProfile.resolve_for_context(...)`: Exact `(dimension, contextual_scope)` match wins; conflicting exact entries fail conservatively (`None`); global fallback requires `is_explicit` or `confidence >= 0.65`.

## 4. Anti-Overpersonalization & MOD-10 Governance
- Single unconfirmed inferred observations are deferred (`min_inferred_evidence_count >= 2`).
- `TrustTier.UNTRUSTED_EXTERNAL` signals are rejected.
- Weaker inferred signals cannot overwrite explicit user preferences (`CLARIFICATION_REQUIRED`).
- Change hysteresis (`hysteresis_confidence_margin=0.10`) prevents profile oscillation.
- `PersonalizationContextProvider` fails closed when `MemoryGatewayPort` is unavailable or denies access, and filters out `POST_APPROVAL_CORRECTION` claims.

## 5. Persistence & Runtime Integration (Stage G Completed)
- **No new database migration**: Active personalization state is derived dynamically from authoritative MOD-10 `MemoryUnit`s + M8 reviews + M9-C `dreaming_feedback_events` (`0024`), with zero stale cache.
- **Downstream Consumer**: `ContextManager.build_startup_context(...)` (`src/orbi/modules/mod04_runtime/context_manager.py`) consumes `PersonalizationContextProvider` via `PersonalizationProviderPort`, injecting a bounded `[Continuous Personalization Context]` `PromptSection` (scoped by goal/context, skipping sensitive entries, failing closed on error/denial).
- **Runtime Wiring**: `OrbiRuntimeContainer` (`src/orbi/app/container.py`) passes `dreaming_personalization_provider` to `AgentRuntime` -> `ContextManager`, and `DreamingOrchestrator` invokes `ContinuousPersonalizationEngine.evaluate_and_propose(...)` inside `DreamingStage.CANDIDATE_GENERATION` (failure-isolated, checkpointed).
- **API Route**: `GET /api/v1/dreaming/personalization` in `src/orbi/app/main.py` enforces `_enforce_local_api_access`, tenant/user scoping, and sensitive redaction.
- **Infrastructure Note**: Live PostgreSQL (`127.0.0.1:5432`) and Docker/OpenFGA remain offline in this environment; E2E integration tests exercise real `ContextManager`, `DreamingOrchestrator`, `ProposalReviewService`, and FastAPI `TestClient` with an in-memory MOD-10 ledger at the external DB boundary.
