# Orbi MOD-11 Dreaming — M9: Learning Quality & Adaptive Intelligence Design

- **Status**: Stage A Design Proposal (Audit & Architecture — No Implementation Yet)
- **Branch**: `feature/dreaming`
- **Target Module**: `MOD-11` (`src/orbi/modules/mod11_dreaming/`)
- **Prerequisite Baseline**: M1–M8 Stage C (verified `66 passed, 1 skipped` unit/fake-DB suite; live PostgreSQL/OpenFGA remains unverified while Docker Desktop is offline).

---

## 1. Executive Summary

M1–M8 established Orbi's end-to-end Dreaming pipeline: episode formation (M2), deterministic/semantic pattern discovery (M3), multi-dimensional evaluation & contradiction handling (M4), candidate abstraction (M5), durable checkpointed orchestration (M6), PostgreSQL + MOD-03 + MOD-10 integration (M7), and user activation/scheduling/review control (M8).

M9 (**Learning Quality and Adaptive Intelligence**) focuses on **how well Dreaming learns** without expanding into M10 personalization or M11 autonomy, and without weakening MOD-10's authoritative ledger or governance. Specifically, M9 introduces:
1. **M9.1 Learning-Quality Evaluation**: Offline/online quality telemetry (acceptance rate, rejection/correction rate, contradiction rate, Brier/calibration error, stability, and precision/recall on curated golden datasets).
2. **M9.2 Feedback-Based Learning**: Granular, scope-aware feedback signals from M8 `ProposalReviewRecord`s (`APPROVED`, `REJECTED`, `FAILED_PERMANENT`) and subsequent user corrections—preventing single-proposal rejections from blacklisting entire categories.
3. **M9.3 Temporal Intelligence**: Explicit half-life/stability modeling distinguishing ephemeral spikes, recurring routines, context-dependent preferences, and durable shifts without silently mutating MOD-10 memories.
4. **M9.4 Confidence Calibration**: Empirical reliability mapping (isotonic/binned calibration) comparing predicted confidence against downstream approval, corroboration, and non-correction—explicitly decoupled from authorization.
5. **M9.5 Adaptive Learning Strategy**: Bounded, reversible, audit-logged adaptation of M2–M5 thresholds (`PatternDiscoveryConfig`, `EvaluatorConfig`, `CandidateBuilderConfig`) per user/tenant with automatic rollback on quality regression.

---

## 2. Verified Repository Baseline

- **Git Branch**: `feature/dreaming` (base `main` at `4a7b34d`).
- **Independently Verified Test Run**: `.venv\Scripts\python.exe -m pytest tests\dreaming\ -q` → **66 passed, 1 skipped in 5.56s**.
  - `test_live_postgres_dreaming_cycle_roundtrip` skipped because local PostgreSQL (`127.0.0.1:5432` / `54329`) and Docker Desktop are offline.
  - OpenFGA multi-process execution remains unverified in this environment.
- **M1–M8 Files Verified**: `contracts.py` (1318 lines), `episode_former.py` (394), `pattern_discoverer.py` (735), `evaluator.py` (682), `candidate_builder.py` (414), `orchestrator.py` (674), `postgres_cycle_store.py` (601), `mod10_adapter.py` (190), `experience_source.py` (199), `config_store.py` (400), `activation.py` (440), `scheduler.py` (344), `review_service.py` (714), `query_port.py` (220), `alembic/versions/0022_*` & `0023_*`.

---

## 3. Existing M1–M8 Architecture Relevant to M9

- **Scoring & Evaluation**: `ScoreBreakdown` (M3) separates `confidence` (evidential strength), `recency`, `importance`, `recurrence_count`, `source_reliability`, and `contradiction_penalty`. `PatternEvaluation` (M4) separates `pattern_existence_confidence`, `interpretation_confidence`, `current_preference_confidence`, and `recency`.
- **Feedback & Audit Trail**: `ProposalReviewService` (M8) persists `dreaming_proposal_reviews` with `review_state` (`APPROVED`, `REJECTED`, `FAILED_PERMANENT`), `mod10_resolution_outcome` (including `NEEDS_CLARIFICATION`), `decision_reason`, and `audit_snapshot_json` (no `ON DELETE CASCADE`).
- **MOD-10 Boundary**: `Mod10MemoryGatewayAdapter` enforces `allow_proposal_submission=False` globally and `AUTONOMOUS_RETIREMENT_FORBIDDEN`, exposing `submit_approved_proposal(...)` only for explicit user-approved M8 flows.
- **Existing Evals Pattern**: `evals/` (`eval-04-*`, `eval-08-*`) demonstrates Orbi's deterministic scenario-benchmark convention.

---

## 4. Current Learning-Quality Capabilities

Already reusable in M1–M8:
- Anti-inflation deduplication (per-episode + `content_hash` + `duplicate_experience_ids`).
- Separation of `pattern_existence_confidence`, `interpretation_confidence`, `current_preference_confidence`, and `recency`.
- Rule-based opposing-dimension contradiction detection (`PREFERENCE_SHIFT`, `FACTUAL_CORRECTION`, `WORKFLOW_REGRESSION`, `DIRECT_CONFLICT`, `TEMPORAL_OVERLAP`).
- Conservative context compatibility (`matched`, `disjoint`, `unknown`).
- Single-observation preference guard (`MemoryCandidate.__post_init__` + `CandidateBuilder`).
- Durable `dreaming_proposal_reviews` + `dreaming_cycles` + `ProvenanceRecord` lineage.

---

## 5. Gap Analysis

| Area | Existing Evidence | Actual Limitation | Proposed M9 Solution | Impact / Risk / Acceptance |
| :--- | :--- | :--- | :--- | :--- |
| **M9.1 Quality Metrics** | `dreaming_cycles` counts + `dreaming_proposal_reviews` | No unified quality metrics (precision proxy, Brier score, contradiction/correction rates, or golden-set eval harness). | `LearningQualityEvaluator` + deterministic golden-dataset benchmark suite (`tests/dreaming/evals/`). | Zero MOD-10 impact; enables regression-gated tuning. |
| **M9.2 Feedback Loop** | `dreaming_proposal_reviews` stores `APPROVED`/`REJECTED` | Dreaming never reads past review outcomes or subsequent user corrections to adjust future candidate generation. | `FeedbackSignalExtractor` classifying granular feedback (`INDIVIDUAL_REJECT`, `FACTUAL_CORRECTION`, `CATEGORY_DAMPEN`, `TEMPORARY_DISAGREEMENT`) with decay. | Risk: over-suppression after 1 rejection. Mitigation: require repeated scope-matched rejections (`>= 3`) before dampening. |
| **M9.3 Temporal Intelligence** | `recency_half_life_days=30`, `weakening_age_days=21` in `PatternDiscoverer` | Fixed global half-life; cannot distinguish daily routines from one-off project sprints or durable life preferences. | `TemporalStabilityAnalyzer` computing inter-arrival regularity, burstiness, and category-specific half-lives (`PREFERENCE` slow decay vs `WORK`/`EVENT` fast decay). | Risk: misclassifying bursty sprints as permanent. Mitigation: burst-penalized stability score. |
| **M9.4 Calibration** | Heuristic linear weights (`0.55*episode + 0.45*reliability`) in `_compute_score` | Uncalibrated raw scores; no empirical mapping from predicted confidence to observed reliability. | `ConfidenceCalibrator` using bounded binned/Platt-style calibration table fitted on historical review + corroboration outcomes, with raw + calibrated scores both preserved. | Risk: feedback loop if approvals = truth. Mitigation: combine approvals, non-correction survival, and cross-episode corroboration; cap adjustment (`±0.15`). |
| **M9.5 Adaptive Strategy** | Static `PatternDiscoveryConfig`, `EvaluatorConfig`, `CandidateBuilderConfig` | Thresholds (`min_episodes_for_pattern`, `min_existence_confidence`, `semantic_similarity_threshold`) are static code defaults. | `AdaptivePolicyManager` proposing bounded, versioned, auditable parameter overrides (`dreaming_adaptive_policies`) with instant rollback. | Risk: opaque drift. Mitigation: hard min/max bounds, `AuditService` logging, and auto-revert on quality drop. |

---

## 6. Proposed M9 Architecture

```text
[MOD-03 Experiences] ─▶ [M2 EpisodeFormer] ─▶ [M3 PatternDiscoverer (reads bounded M9 Policy)]
                                                       │
[MOD-10 Read-Only] ──────────────────────────▶ [M4 PatternEvaluator + M9.3 TemporalStabilityAnalyzer]
                                                       │
[M9.2 FeedbackSignals + M9.4 Calibrator] ─────▶ [M5 CandidateBuilder] ─▶ [M8 ProposalReviewService]
                                                                                  │
                                               [M9.1 LearningQualityEvaluator] ◀──┘
                                                       │
                                               [M9.5 AdaptivePolicyManager] (bounded, auditable, reversible)
```

- **Strict Boundary**: M9 *never* writes to `orbi_memory.memory_units` or bypasses `ProposalReviewService` / MOD-10 `MemoryResolutionEngine`.

---

## 7. Detailed M9.1–M9.5 Designs

### M9.1 — Learning-Quality Evaluation
- **Offline Golden-Set Benchmark**: Curated deterministic scenarios (true preferences, noise, paraphrases, preference shifts, factual corrections, contextual splits, temporary exceptions) scored for **Candidate Precision**, **Recall**, **Contradiction F1**, **False-Positive Promotion Rate**, and **Expected Calibration Error (ECE)**.
- **Online Telemetry (`LearningQualityReport`)**: Computed from `dreaming_cycles` + `dreaming_proposal_reviews` + subsequent MOD-10 corroboration/corrections:
  - `approval_rate`, `rejection_rate`, `clarification_rate` (`NEEDS_CLARIFICATION`), `post_approval_correction_rate`, `stale_proposal_rate`, `calibration_brier_score`.

### M9.2 — Feedback-Based Learning
- **`FeedbackKind` taxonomy** (never conflating individual rejection with category-wide rejection):
  1. `INDIVIDUAL_INFERENCE_REJECTED`: Suppresses re-proposing the exact `(content_hash, contextual_scope)` for a cooldown window (e.g., 30 days) unless new explicit user evidence appears.
  2. `FACTUAL_CORRECTION`: Feeds negative weight onto the corrected claim while boosting the explicit correction.
  3. `TEMPORARY_DISAGREEMENT`: Single rejection with `reason` indicating timing/context; does **not** penalize category or strategy.
  4. `REPEATED_SCOPE_REJECTION`: Only when `>= 3` distinct proposals in the same `(kind, contextual_scope)` are rejected within a window does Dreaming raise `min_existence_confidence` locally (`+0.05` step, capped).
  5. `EXPLICIT_PREFERENCE_OVERRIDE`: Always preserves `TrustTier.USER_EXPLICIT` dominance over inferred patterns.

### M9.3 — Temporal Intelligence
- **`TemporalProfile`** attached to pattern evaluation:
  - `burstiness` (`1.0` if all episodes occur within `< 24h`, decaying toward `0.0` as observations span multiple days/weeks) — prevents a single intense 2-hour debugging session from being mistaken for a permanent habit.
  - `regularity_score`: variance of inter-episode intervals (identifies recurring routines).
  - **Category-aware half-lives**: `PREFERENCE` / `CONSTRAINT` (90 days), `PROJECT` / `WORK` (30 days), `EVENT` / transient context (7 days).
  - **Non-destructive**: Influences `current_preference_confidence` and `ARCHIVE`/`EXPIRE` *proposals* only; never silently retires MOD-10 units.

### M9.4 — Confidence Calibration
- **Anti-Feedback-Loop Principle**: User approval is **necessary** for promotion but **insufficient** as ground truth. Calibration targets a composite outcome label:
  - `1.0` if `APPROVED` AND not corrected/superseded within 30 days (or corroborated later).
  - `0.5` if `NEEDS_CLARIFICATION` resolved positively.
  - `0.0` if `REJECTED` or `FACTUAL_CORRECTION` later invalidated it.
- **Bounded Empirical Binning**: 5 confidence bins (`[0.0-0.2)`, ..., `[0.8-1.0]`). Requires `>= 20` labeled outcomes per bin before applying a bounded calibration offset (`max_delta = ±0.15`), preserving `raw_confidence` alongside `calibrated_confidence`.

### M9.5 — Adaptive Learning Strategy
- **Safe Adaptable Parameters** (hard-bounded in `AdaptivePolicyBounds`):
  - `min_existence_confidence` (`[0.40, 0.75]`)
  - `min_episodes_for_pattern` (`[2, 5]`) — never `< 2`!
  - `semantic_similarity_threshold` (`[0.75, 0.92]`)
  - `burst_penalty_weight` (`[0.0, 0.25]`)
- **Governance**: Every adaptation creates a versioned `AdaptivePolicySnapshot` (`policy_version`, `reason`, `metrics_before`, `metrics_after`), emits an `AuditService` event (`dreaming.policy.adapted`), and supports one-step `revert_to_version(...)` (automatic revert if `post_approval_correction_rate` rises or `approval_rate` drops below floor).

---

## 8. Domain Models & Contracts (Proposed Additions)

- `LearningQualityMetrics`, `FeedbackSignal`, `FeedbackKind`, `TemporalProfile`, `CalibrationBin`, `CalibrationModel`, `AdaptivePolicy`, `AdaptivePolicyBounds`, `AdaptivePolicyAuditRecord` (frozen dataclasses in `mod11_dreaming/learning_quality.py` / `contracts.py`).
- `FeedbackStorePort` & `AdaptivePolicyPort` (Protocols with `InMemory*` and `Postgres*` implementations).

---

## 9–14. Methodology, Controls, Persistence, Boundaries & Observability

- **Persistence & Migration (`alembic/versions/0024_dreaming_m9_adaptive_learning.py`)**:
  - `orbi_memory.dreaming_feedback_signals` (tenant- and user-scoped, derived from `dreaming_proposal_reviews` + corrections, with `cooldown_until`).
  - `orbi_memory.dreaming_adaptive_policies` (`PRIMARY KEY (tenant_id, actor_user_id, policy_version)`, storing bounded parameters, `is_active`, `metrics_snapshot_json`, `reverted_from_version`).
  - `orbi_memory.dreaming_quality_reports` (periodic/cycle quality snapshots for trend tracking).
- **MOD-03 / MOD-10 Boundaries**: Strictly read-only on MOD-03; strictly proposal-only toward MOD-10. Calibration/adaptation never alters `TrustTier` or bypasses `ProposalReviewService`.
- **Observability**: Structured `log_event` (`dreaming.quality.evaluated`, `dreaming.feedback.recorded`, `dreaming.policy.adapted`, `dreaming.policy.reverted`) with `tenant_id`, `policy_version`, and zero raw sensitive content.

---

## 15–17. Testing, Performance & Security

- **Evaluation & Test Strategy**:
  - Deterministic golden-dataset suite (`tests/dreaming/test_m9_learning_quality.py`) measuring Precision, Recall, Contradiction F1, and ECE.
  - Unit tests for feedback isolation (1 rejection ≠ category ban), burstiness vs routine separation, bounded calibration (`±0.15`), and policy rollback.
  - Security/privacy tests: cross-tenant feedback/policy isolation, `is_sensitive` exclusion from feedback/calibration text, and no confidence-as-authorization escalation.
- **Performance**: Quality/calibration updates run asynchronously post-review or at cycle end on bounded windows (`<= 500` recent reviews), keeping per-cycle overhead `< 20ms` in-process.

---

## 18. Staged Implementation Plan & Dependencies

1. **Stage M9-A — Quality Evaluation Harness (`M9.1`)**: `LearningQualityEvaluator` + golden-set fixtures + metrics reporting. *(Depends on M1–M8)*
2. **Stage M9-B — Temporal Intelligence (`M9.3`)**: `TemporalStabilityAnalyzer` (burstiness, regularity, category half-lives) integrated into `PatternEvaluator`. *(Depends on M4)*
3. **Stage M9-C — Feedback Model (`M9.2`)**: `FeedbackSignalExtractor` + `dreaming_feedback_signals` migration/store + cooldown suppression in `CandidateBuilder`. *(Depends on M8 `ProposalReviewService`)*
4. **Stage M9-D — Confidence Calibration (`M9.4`)**: `ConfidenceCalibrator` (binned calibration with `±0.15` cap) + ECE evaluation tests. *(Depends on M9-A, M9-C)*
5. **Stage M9-E — Bounded Adaptive Strategy (`M9.5`)**: `AdaptivePolicyManager` + `dreaming_adaptive_policies` + audit & auto-revert + end-to-end M9 regression suite. *(Depends on M9-A..D)*

---

## 19–21. Risks, Exclusions & Milestone Acceptance Criteria

- **Risks & Unresolved Decisions**:
  1. *Cold-start calibration*: Until `>= 20` reviews exist per bin, calibrator must be a no-op (`calibrated == raw`).
  2. *Per-user vs tenant-wide policy*: Default to per-`(tenant_id, actor_user_id)` adaptation to prevent one user's rejections from skewing another household member's learning.
  3. *Live PostgreSQL/OpenFGA*: Remains an infrastructure prerequisite for live migration `0022`/`0023`/`0024` verification.
- **Explicit Exclusions**: M10 continuous personalization, M11 proactive autonomous execution, M12 production optimization, autonomous MOD-10 writes, and ML model training infrastructure.
- **M9 Acceptance Criteria**:
  1. Golden-dataset benchmark suite runs deterministically and reports Precision, Recall, Contradiction F1, and ECE.
  2. Single proposal rejection suppresses only the specific claim/scope cooldown without disabling the category.
  3. Burstiness/regularity cleanly separates 1-day sprints from multi-week routines.
  4. Calibrator requires minimum sample size, caps adjustment, and never alters `TrustTier` or authorization.
  5. Every adaptive parameter change is bounded, audit-logged, and reversible.
  6. All M1–M8 tests + M9 tests pass with strict tenant/user isolation.

---

## 22. M9 Stage A (M9.1) Implementation Record

- **Status**: Implemented (`M9-B` through `M9-E` remain unimplemented).
- **Implemented Modules**:
  - `src/orbi/modules/mod11_dreaming/learning_quality.py`: `LearningQualityEvaluator`, `LearningQualityReport`, `GoldenScenario`, `ScenarioEvaluationResult`, `ConfidenceDimensionEvaluation`, `ConfidenceBinStats`, `MetricDefinition`, `MetricCategory`, and `METRIC_DEFINITIONS`.
  - `src/orbi/modules/mod11_dreaming/golden_dataset.py`: `build_golden_dataset()` providing 12 deterministic scenarios across all required categories.
  - `tests/dreaming/test_m9_stage_a_learning_quality.py`: 6 unit and benchmark tests covering metric math, empty datasets/bins, ECE boundary handling, regression detection, determinism, and online-telemetry isolation.
- **Metric Categories & Limitations**:
  - `directly_measurable`: `candidate_precision`, `candidate_recall`, `false_positive_inference_rate`, `contradiction_precision`, `contradiction_recall`, `contradiction_f1`, `duplicate_detection_effectiveness`, `evidence_sufficiency_rate`, and `expected_calibration_error` (when labeled).
  - `proxy`: `candidate_rejection_ratio`, `clarification_rate`, `ambiguous_conflict_rate`.
  - `requires_user_feedback`: `approval_rate`, `rejection_rate`, `post_approval_correction_rate`, `candidate_stability_rate`.
  - `requires_manual_ground_truth`: true recall and false-positive rate on unlabeled production cycles.
  - **Confidence dimensions**: `pattern_existence_confidence`, `interpretation_confidence`, and `current_preference_confidence` support 5-bin equal-width ECE (`is_empirical_calibration=False` on synthetic labels); `recency` is marked `supports_calibration=False` because it is a temporal-decay signal, not a correctness probability.
- **Benchmark Execution Procedure**:
  - Run `.venv\Scripts\python.exe -m pytest tests\dreaming\test_m9_stage_a_learning_quality.py -v` or invoke `LearningQualityEvaluator().evaluate_golden_dataset(build_golden_dataset())` in-memory (zero DB writes, zero MOD-10 mutations).
- **Baseline Benchmark Results (12 Golden Scenarios)**:
  - `total_scenarios=12`, `passed_scenarios=12`, `failed_scenarios=0`
  - `candidate_precision=1.0`, `candidate_recall=1.0`, `false_positive_inference_rate=0.0`
  - `contradiction_precision=0.4167`, `contradiction_recall=1.0`, `contradiction_f1=0.5883`
  - `duplicate_detection_effectiveness=1.0`, `evidence_sufficiency_rate=1.0`, `candidate_rejection_ratio=0.3846`
  - `pattern_existence_confidence`: `ECE=0.2811`, `Brier=0.0798` (`n=7`, synthetic)
  - `interpretation_confidence`: `ECE=0.2629`, `Brier=0.1607` (`n=7`, synthetic)
  - `current_preference_confidence`: `ECE=0.2273`, `Brier=0.0563` (`n=7`, synthetic)
  - `recency`: `ECE=None` (non-probabilistic temporal signal)
- **Known Limitations & Deferred M9 Requirements**:
  - Without a superseding pattern, M5 `CandidateBuilder` currently promotes unreinforced old observations (e.g., 75-day-old inferred preferences with `recency=0.088`) because it gates on `pattern_existence_confidence` rather than `recency`; deferred to **M9-B (`M9.3` Temporal Intelligence)**.
  - M4 emits symmetric contradictions on both patterns in a pair, lowering raw `contradiction_precision` (`0.4167`) when scenarios specify one expected contradiction.
  - Feedback-signal extraction (`M9-C`), empirical confidence calibration (`M9-D`), and bounded adaptive strategy (`M9-E`) remain deferred.

---

## 23. M9 Stage B (M9.3) Implementation Record

- **Status**: Implemented (`M9-C`, `M9-D`, and `M9-E` remain unimplemented; no database migration required).
- **Implemented Modules**:
  - `src/orbi/modules/mod11_dreaming/temporal.py`: `TemporalStabilityAnalyzer`, `TemporalAnalyzerConfig`, `TemporalProfile`, `TemporalClassification`, `DEFAULT_CATEGORY_HALF_LIFE_DAYS`, `compute_half_life_decay`.
  - `src/orbi/modules/mod11_dreaming/candidate_builder.py`: Integrated `TemporalStabilityAnalyzer` into `CandidateBuilder` (`enable_temporal_gating=True`, `min_inferred_category_recency=0.60`).
  - `src/orbi/modules/mod11_dreaming/golden_dataset.py` & `learning_quality.py`: Added 10 temporal scenarios (`build_temporal_golden_dataset()`, `build_full_golden_dataset()` = 22 scenarios) and `temporal_classification_accuracy` + `mean_persistence_score`.
  - `tests/dreaming/test_m9_stage_b_temporal.py`: 6 focused M9-B tests.
- **Decay Mathematics & Category Defaults**:
  - Exact exponential half-life decay: `category_recency = 0.5 ** (age_days / half_life_days)`, strictly separated from `pattern_existence_confidence` and `interpretation_confidence`.
  - Category half-lives (`DEFAULT_CATEGORY_HALF_LIFE_DAYS`): `PREFERENCE=90d`, `CONSTRAINT=90d`, `FACT=90d`, `PERSON=90d`, `RELATIONSHIP=90d`, `LOCATION=60d`, `PROJECT=30d`, `WORK=30d`, `GENERAL=30d`, `EVENT=7d`.
- **Classification Methodology (`TemporalClassification`)**:
  - Precedence: `AMBIGUOUS` (has contradictions) -> `ONE_OFF` / `INSUFFICIENT_DATA` (`< 2` episodes/observations) -> `STALE` (`category_recency < 0.25`) -> `DECLINING` (`category_recency < 0.50`) -> `SHORT_LIVED_BURST` (`duration < 24h` or `burstiness >= 0.85`) -> `DURABLE_PREFERENCE` (`PREFERENCE`/`CONSTRAINT`, `>= 3` episodes, `>= 7d`, `burstiness < 0.50`) -> `RECURRING_ROUTINE` (`>= 3` observations, `regularity >= 0.60`, `>= 7d`) -> `STABLE_PATTERN` (`>= 2` episodes, `>= 3d`, `burstiness < 0.65`) -> `EMERGING_PATTERN`.
- **Candidate-Generation Integration**:
  - Applies only to new `CREATE` proposals (never blocks `UPDATE`/`MERGE`/`ARCHIVE`/`EXPIRE` or `USER_EXPLICIT`/`SYSTEM_VERIFIED` statements, except transient `EVENT` patterns that are `STALE`/`DECLINING`/`SHORT_LIVED_BURST`).
  - Rejects inferred `STALE`, `SHORT_LIVED_BURST`, and unreinforced patterns with `category_recency < 0.60` (`low_temporal_recency_unreinforced`).
- **Contradiction-Handling & M9-A Metric Finding**:
  - Verified that M9-A `contradiction_precision=0.4167` stems from metric granularity (`_extract_detected_contradictions` counting symmetric per-pattern M4 `Contradiction` entries + `MemoryComparison` entries) rather than an M4 evaluator defect; M4 symmetric provenance and M9-A expected labels were preserved untouched.
- **Benchmark Results (Before vs After M9-B)**:
  - Original 12-scenario M9-A suite: `12/12 passed`, `candidate_precision=1.0`, `candidate_recall=1.0`, `false_positive_inference_rate=0.0`, `contradiction_precision=0.4167`, `contradiction_recall=1.0`, `contradiction_f1=0.5883`, `mean_persistence_score=0.7158`.
  - Extended 22-scenario M9-A + M9-B suite: `22/22 passed`, `candidate_precision=1.0`, `candidate_recall=1.0`, `false_positive_inference_rate=0.0`, `contradiction_precision=0.4615`, `contradiction_recall=1.0`, `contradiction_f1=0.6315`, `temporal_classification_accuracy=1.0`, `mean_persistence_score=0.7354`.
- **Limitations & Deferred Work**:
  - `M9-C` (Feedback-Based Learning), `M9-D` (Confidence Calibration), and `M9-E` (Bounded Adaptive Learning Strategy) remain deferred.

---

## 24. M9 Stage C (M9.2) Implementation Record

- **Status**: Implemented (`M9-D` and `M9-E` remain unimplemented).
- **Implemented Modules & Migration**:
  - `src/orbi/modules/mod11_dreaming/feedback.py`: `FeedbackEvent`, `FeedbackType`, `FeedbackSource`, `FeedbackLifecycleStatus`, `CorrectionKind`, `FeedbackStorePort`, `InMemoryFeedbackStore`, `PostgresFeedbackStore`, `FeedbackSignalExtractor`, `FeedbackSignalKind`, `FeedbackInfluence`, and `events_from_m8_review_records`.
  - `alembic/versions/0024_dreaming_m9_feedback_events.py`: Adds `orbi_memory.dreaming_feedback_events` (`down_revision = "0023_dreaming_m8_control"`) with `UNIQUE (tenant_id, idempotency_key)` and `(tenant_id, actor_user_id, occurred_at DESC)` index.
  - `src/orbi/modules/mod11_dreaming/candidate_builder.py`: Integrated optional `feedback_events` + `FeedbackSignalExtractor` into `CandidateBuilder.build_candidates(...)` and `feedback_influences` onto `CandidateGenerationResult`.
  - `src/orbi/modules/mod11_dreaming/learning_quality.py` & `golden_dataset.py`: Added 18 feedback scenarios (`build_feedback_golden_dataset()`, `build_all_golden_datasets()` = 40 scenarios) and `correction_rate`, `feedback_coverage`, `feedback_attribution_accuracy`, and `feedback_label_source`.
  - `tests/dreaming/test_m9_stage_c_feedback.py`: 5 focused M9-C tests.
- **Feedback Lifecycle, Provenance & Authorization**:
  - Feedback cannot originate from `TrustTier.UNTRUSTED_EXTERNAL`, must redact `is_sensitive` payloads and pass `scrub_tier_a_secrets`, and binds to `proposal_snapshot_hash`.
  - `InMemoryFeedbackStore` and `PostgresFeedbackStore` enforce `auth_ctx` ownership, idempotency (`FeedbackConflictError` on payload mismatch), and non-destructive supersession (`APPROVED` -> `SUPERSEDED` by `POST_APPROVAL_CORRECTION` while preserving full chronological history).
- **Learning Signals & Candidate Integration**:
  - Reuses `compute_half_life_decay` from `temporal.py` (`feedback_half_life_days=60.0`, `min_recency_weight=0.25`).
  - Deduplicates repeated feedback on the same `(proposal_id, feedback_type)`.
  - `EXACT_CLAIM_COOLDOWN` (30d) suppresses re-proposing an exact rejected `(content_hash, contextual_scope)` for non-explicit `CREATE`; `REPEATED_SCOPE_DAMPENING` (`>= 3` distinct proposals across `>= 2` sessions) raises the local inferred `CREATE` bar (`+0.20`); `AMBIGUOUS_FEEDBACK_HOLD` sets `requires_clarification=True`; `POST_APPROVAL_CORRECTION_PENALTY` suppresses invalidated claims and flags clarification.
- **Benchmark Results (40 Scenarios: M9-A + M9-B + M9-C)**:
  - `40 / 40` passed, `candidate_precision=1.0`, `candidate_recall=1.0`, `false_positive_inference_rate=0.0`, `contradiction_precision=0.4615`, `contradiction_recall=1.0`, `contradiction_f1=0.6315`, `temporal_classification_accuracy=1.0`, `feedback_attribution_accuracy=1.0`, `mean_persistence_score=0.7341`.
- **Known Limitations & Deferred Work**:
  - `PostgresFeedbackStore` and migration `0024` are not exercised against live PostgreSQL while Docker Desktop / local PostgreSQL is offline.
  - `M9-D` (Confidence Calibration) and `M9-E` (Bounded Adaptive Learning Strategy) remain deferred.

---

## 25. M9 Stage D (M9.4) Implementation Record

- **Status**: Implemented (`M9-E` remains unimplemented; no database migration required).
- **Implemented Modules**:
  - `src/orbi/modules/mod11_dreaming/calibration.py`: `ConfidenceDimension`, `LabelProvenance`, `SUPERVISED_ELIGIBLE_PROVENANCES`, `CalibrationSample`, `DimensionCalibrationDiagnostics`, `ReliabilityBin`, `StratifiedCalibrationStats`, `ConfidenceCalibrator`, `CalibratorModel`, `CalibratedScore`, `CalibrationLeakageError`, and `extract_calibration_samples_from_feedback`.
  - `src/orbi/modules/mod11_dreaming/learning_quality.py` & `golden_dataset.py`: Extended `LearningQualityEvaluator.evaluate_calibration_diagnostics(...)` and added `build_calibration_samples_benchmark()`.
  - `tests/dreaming/test_m9_stage_d_calibration.py`: 5 focused M9-D tests.
- **Confidence Dimensions & Calibration Targets**:
  - Evaluated independently: `pattern_existence_confidence`, `interpretation_confidence`, and `current_preference_confidence`. `recency` is excluded as a non-probabilistic temporal signal.
  - Eligible label provenances: `SYNTHETIC_BENCHMARK`, `EXPLICIT_USER_CONFIRMATION`, `EXPLICIT_USER_CORRECTION`, `SYSTEM_VERIFIED_OUTCOME`. `INFERRED_OUTCOME` and `UNKNOWN` are excluded.
  - Feedback exclusion rules: rejections never label `PATTERN_EXISTENCE` as `0.0` (`rejection_does_not_disprove_pattern_existence`); `AMBIGUOUS`, temporary, superseded, withdrawn, cross-tenant, cross-user, and `UNTRUSTED_EXTERNAL` events are excluded.
- **Calibration Methodology & Production Application Decision**:
  - Equal-width 5-bin diagnostics with stratified ECE/Brier (`by_trust_tier`, `by_evidence_sufficiency`, `by_temporal_class`, `by_label_provenance`) and `min_samples_required=20`.
  - `ConfidenceCalibrator.fit_calibrator(...)` fits a bounded (`max_delta=0.15`), monotonic (weighted Pool-Adjacent-Violators) binned mapping strictly on `split=='train'` samples (`CalibrationLeakageError` on eval leakage) and falls back deterministically to raw confidence when inactive or on empty bins.
  - **Production Application**: Diagnostic-only in M9-D. Because zero real-world empirical user-review calibration samples exist in production yet, `CandidateBuilder` retains raw M4 confidence scores rather than applying synthetic transformations.
- **Benchmark Diagnostics (`build_calibration_samples_benchmark()`)**:
  - `pattern_existence_confidence`: `n=30`, `ECE=0.0583`, `Brier=0.2104`
  - `interpretation_confidence` (overconfident synthetic): `n=22`, `ECE=0.35`, `Brier=0.3725`
  - `current_preference_confidence` (underconfident synthetic): `n=20`, `ECE=0.35`, `Brier=0.2125`
  - Existing 40-scenario M9-A/B/C golden benchmark remains `40/40 passed`.
- **Persistence Decision & Deferred Work**:
  - No migration added; calibration diagnostics and fitted tables are computed deterministically in memory from existing M8/M9-C records.
  - `M9-E` (Adaptive Learning Strategy) remains deferred.

---

## 26. M9 Stage E (M9.5) Implementation Record

- **Status**: Implemented (`M10` and later milestones remain unimplemented; no database migration required).
- **Implemented Modules**:
  - `src/orbi/modules/mod11_dreaming/adaptive_strategy.py`: `AdaptiveStrategyKind`, `StrategyLifecycleState`, `StrategyParameters`, `AdaptiveStrategyConfig`, `AdaptiveStrategyDefinition`, `StrategyRegistry`, `StrategySelectionContext`, `StrategySelectionDecision`, `AdaptiveStrategySelector`, `StrategyEffectivenessEvaluator`, and `StrategyEffectivenessReport`.
  - `src/orbi/modules/mod11_dreaming/orchestrator.py`: Integrated optional `strategy_selector`, `strategy_config`, and `feedback_store` into `DreamingOrchestrator` (`CANDIDATE_GENERATION` stage applies bounded strategy parameters and records `strategy_kind`, `strategy_version`, `strategy_priority_rule`, and `strategy_explanation` in the durable checkpoint).
  - `src/orbi/modules/mod11_dreaming/golden_dataset.py`: Added `AdaptiveGoldenScenario` and `build_adaptive_strategy_golden_dataset()` (30 deterministic scenarios).
  - `tests/dreaming/test_m9_stage_e_adaptive_strategy.py`: 5 focused M9-E tests.
- **Strategy Selection Precedence & Bounds**:
  - Precedence: `P1_ADAPTIVE_DISABLED` / `P1_GOVERNANCE_OVERRIDE` -> `P2_BUDGET_EXHAUSTED` / `P2_INSUFFICIENT_EVIDENCE` -> `P3_UNRESOLVED_CONTRADICTION` / `P3_AMBIGUOUS_FEEDBACK` -> `P4_FEEDBACK_SIGNAL` -> `P5_TEMPORAL_INSTABILITY` -> `P6_CALIBRATION_DISAGREEMENT` -> `P7_BASELINE_DEFAULT`.
  - Hard bounds (`StrategyParameters`): `min_existence_confidence` `[0.40, 0.80]`, `min_recurrence_for_inferred_preference` `[2, 5]`, `min_inferred_category_recency` `[0.40, 0.85]`, `clarification_threshold` `[0.30, 0.85]`, `contradiction_strictness` `[0.50, 1.00]`.
  - Disabled, deprecated, or non-permitted strategies deterministically fall back to `STANDARD`.
- **Effectiveness & Anti-Loop Safeguards**:
  - `StrategyEffectivenessEvaluator.compare_reports(...)` requires `>= 10` scenarios/samples, evaluates against `STANDARD` on identical inputs, prevents precision-only recall collapse, and never mutates permissions or strategy bounds.
- **Benchmark Results**:
  - 30/30 adaptive strategy golden scenarios pass deterministically (`ga_01`–`ga_30`).
  - Existing 40-scenario M9-A/B/C golden benchmark remains 40/40 passed.
- **Persistence Decision**: No migration added; strategy definitions/selection are deterministic in memory and cycle-level attribution is persisted in existing `DreamingStage.CANDIDATE_GENERATION` checkpoint payloads.
