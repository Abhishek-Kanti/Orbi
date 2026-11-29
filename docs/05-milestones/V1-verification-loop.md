# Verification Loop V1 — Deterministic Post-Action Verification (`V1.1`, `V1.2` & `V1.3` Closed)

- **Milestone**: `Verification Loop V1` (`v0.1` / `v0.2` Reliability Hardening)
- **Overall Status**: `Closed` *(All planned V1 stages — `V1.1`, `V1.2`, and `V1.3` — implemented and verified)*
- **V1.1 Status**: `Closed` *(Foundation contracts, probe gateway, evidence persistence & explicit probe version pinning)*
- **V1.2 Status**: `Closed` *(Deterministic runtime verification loop & correctness hardening verified on `2026-11-28`)*
- **V1.3 Status**: `Closed` *(Verification-aware `MOD-18` user-facing delivery disclosure verified on `2026-11-29`)*
- **Last Updated**: `2026-11-29`
- **Migration Head**: `0012_verification_foundation` ([0012_verification_foundation.py](file:///f:/Projects/Orbi/alembic/versions/0012_verification_foundation.py)) *(introduced in `V1.1`; no additional migrations in `V1.2` or `V1.3`)*
- **Depends On**: `M0`–`M5` (`v0.1` Core Spine), `M6.1`–`M6.5` (`MOD-10` Memory), `M7` Stage 1 & `MOD-04` Structured Conversational Choice Integration

---

## 1. Stage Status Overview

| Stage | Scope | Status |
| :--- | :--- | :---: |
| **V1.1** | `MOD-07` Verification Contracts (`ToolVerificationSpec`), `MOD-08` `READ_ONLY` Probe Gateway & 6-Probe Task Budget, `MOD-03` Append-Only `verification_records`, `MOD-15` Verification Audit Events & Migration `0012_verification_foundation` | **`Closed`** |
| **V1.1 Hardening** | Option A Explicit Probe Version Pinning (`probe_tool_version` SemVer validation, exact `(probe_tool_id, probe_tool_version)` registration & runtime lookup, zero silent fallback) | **`Closed`** |
| **V1.2** | Deterministic Runtime Verification Loop (`MOD-04` `verify_step` & `verify_goal`, `notes.add_note@1.1.0 → notes.list_notes@1.0.0` pilot, operation-scoped failure supersession, queued-call suppression, exact immutable tool-version policy resolution, monotonic policy-aware aggregation) | **`Closed`** |
| **V1.3** | User-Facing `MOD-18` Verification-Aware Delivery Disclosure (`VERIFIED`, `NOT_REQUIRED`, `UNVERIFIED`, `FAILED` vs. execution failure, authoritative `MOD-03` resolution, fail-safe malformed metadata handling, idempotent retry/dedup) | **`Closed`** |

---

## 2. Approved Design Decisions & Non-Negotiable Constraints

1. **Option A Orthogonal Completion Representation**: `TaskStatus` remains `COMPLETED` / `FAILED`; verification status (`NOT_REQUIRED`, `VERIFIED`, `UNVERIFIED`, `FAILED`) is orthogonal and persisted as append-only evidence in `orbi_app.verification_records` and summarized in `tasks.result_payload["verification"]` and `TurnOutcome`.
2. **Deterministic-Only in V1**: No LLM-based evaluator or judge. Assertions (`exists`, `non_empty`, `provider_ref_present`, `equals`, `contains`, `sha256_matches`) and path projection (`action_args.*`, `action_output.*`, dotted paths, `[*]` wildcards) are strictly deterministic.
3. **Explicitly Version-Pinned `READ_ONLY` Probes**: `READ_BACK_PROBE` requires a SemVer-validated `probe_tool_version` verified `ACTIVE` and `READ_ONLY` at `MOD-07` registration and resolved strictly at `MOD-08` dispatch with zero fallback to other versions.
4. **Reserved Bounded Probe Budget**: Hard cap `max_verification_probes_per_task = 6`, enforced atomically in `MOD-08` via `pg_advisory_xact_lock`, separate from agent reasoning `max_steps`.
5. **No Automatic Write Replay**: Neither `MOD-08` nor `verify_step` automatically re-dispatches write actions on verification failure. Non-idempotent tools (`idempotent=False`, `NON_IDEMPOTENT_NO_RECONCILE`) are hard-blocked from model retry (`NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED`) after ambiguous or failed verification.
6. **Preserved Safety Locks & Scope Boundaries**:
   - No new migrations in `V1.2` or `V1.3` (`0012_verification_foundation` from `V1.1` remains head).
   - Zero safety-flag changes: `ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`, `ORBI_MEMORY_TOOLS_ENABLED=false`, `ORBI_MEMORY_EXTRACTION_ENABLED=false`.
   - Sensitive and irreversible actions (`SENSITIVE_WRITE`, `IRREVERSIBLE`) remain hard-locked (`allow_sensitive_tool_execution=False`, `allow_approval_interrupts=False`).
   - No dynamic DAG/planner, no compensation/saga framework, no LLM evaluator, and no additional verification pilots beyond `notes.add_note@1.1.0 → notes.list_notes@1.0.0`.

---

## 3. Delivered Architecture & Hardening (`V1.1`, `V1.2` & `V1.3`)

### 3.1 Runtime Verification Flow (`Action → Verification → Evidence → Completion Gate`)
- **`MOD-04` `verify_step`** ([graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [verification.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/verification.py)):
  - Triggered immediately after `_execute_tool_node` commits a `CONFIRMED_SUCCESS` `ACTION` receipt for any tool whose `verification_spec.policy != NONE` (unverified tools bypass `verify_step` with zero probe overhead).
  - Executes `READ_BACK_PROBE` (via `MOD-08` `execute_verification_probe` with pinned `probe_tool_version`, `parent_action_receipt_id`, and bounded `retry_delays_ms`), `RECEIPT_ASSERTION`, `EVIDENCE_PRESENCE`, or `BEST_EFFORT` (`method=None`).
  - Persists append-only `VerificationScope.STEP` evidence via `TaskManager.record_verification_evidence()` and emits `MOD-15` verification audit events (`VERIFICATION_STARTED`, `VERIFICATION_PASSED`, `VERIFICATION_FAILED`, `VERIFICATION_UNVERIFIED`).
  - Emits a single 1-to-1 paired `ModelRole.TOOL` message per tool call (`call_id`), returning structured verification feedback on `FAILED` / `UNVERIFIED`.
- **Operation-Scoped Failure Supersession** ([graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py)):
  - Supersession uses the exact persisted `MOD-08` `ACTION` receipt identity tuple:
    `(tool_id, tool_version, target_resource, canonical_arguments_hash)`
  - A later `VERIFIED` step may supersede an earlier `recoverable=True` `FAILED` step **only** when all four tuple components match identically.
  - Volatile argument changes (e.g., `request_nonce`) canonicalize to the same `canonical_arguments_hash` and preserve valid same-operation retry supersession.
  - Unrelated operations using the same tool (e.g., `notes.add_note("A")` `FAILED` followed by `notes.add_note("B")` `VERIFIED`), different target resources, or different action tool versions (`1.0.0` vs `1.1.0`) never supersede an earlier failure. Model-provided supersession claims are never trusted.
- **Queued Tool-Call Suppression After Required Verification Failure / Unverified Outcomes** ([graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py)):
  - When a `REQUIRED` step (or deterministic `FAILED` step) fails or returns `UNVERIFIED`, all remaining `queued_tool_calls` in the current multi-tool batch are immediately suppressed before reaching `MOD-08` (`0` gateway dispatches, `0` `ACTION` receipts).
  - Each skipped call emits a 1-to-1 paired `ModelRole.TOOL` message containing `"status": "SKIPPED_AFTER_VERIFICATION_FAILURE"`, `"executed": false`, `"prior_tool_id"`, `"prior_verification_status"`, and distinct `reason` wording distinguishing `FAILED` from `UNVERIFIED`, clears `queued_tool_calls=[]` and `pending_tool_call=None`, and routes directly back to `reason`.
- **Exact Immutable Tool-Version Policy Resolution & Monotonic Policy-Aware Aggregation** ([graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py)):
  - `TaskManager.summarize_task_verification()` joins `orbi_app.step_execution_receipts` with `orbi_app.tool_definitions` on the exact immutable `(tool_id, tool_version)` recorded on the action receipt (never latest SemVer).
  - Aggregation is monotonic and policy-aware:
    - Any unresolved `REQUIRED` step (`FAILED` or `UNVERIFIED`), any unresolved non-`BEST_EFFORT` `STEP` `FAILED`, or a `GOAL` `FAILED` record always yields `VerificationStatus.FAILED` (cannot be overridden by `GOAL` `VERIFIED`, `UNVERIFIED`, or `NOT_REQUIRED`).
    - Unresolved `UNVERIFIED` steps are never silently converted to `VERIFIED` or `NOT_REQUIRED`.
    - `BEST_EFFORT` `FAILED` / `UNVERIFIED` steps yield `VerificationStatus.UNVERIFIED` when all `REQUIRED` steps are `VERIFIED` and `GOAL` is not `FAILED`.
    - Summaries without a `GOAL` record are handled accurately and conservatively.
  - `MOD-04` `_verify_goal_node` gates `conclude` before completion: allows at most 1 bounded recovery bounce (`COMPLETION_GATE_BLOCKED`) when unmet `REQUIRED` steps are recoverable and budget remains, otherwise records `GOAL` `FAILED` and halts with `VERIFICATION_FAILED` (`TaskStatus.FAILED`).
- **Pilot Contract** ([starter.py](file:///f:/Projects/Orbi/src/orbi/tools/starter.py)):
  - `notes.add_note@1.1.0` configured with `policy=REQUIRED`, `method=READ_BACK_PROBE`, `probe_tool_id="notes.list_notes"`, `probe_tool_version="1.0.0"`, `probe_arg_mapping={"query": "action_output.title"}`, deterministic `note_id` and `title` assertions, and `retry_delays_ms=(0, 50)`.

### 3.1A Verification-Aware User-Facing Delivery (`V1.3` — `MOD-18`)
- **`DeliveryService` Outcome Presentation** ([service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/service.py)):
  - Resolves verification state from `MOD-03`'s authoritative `summarize_task_verification()` (with zero verification logic duplicated in `MOD-18` and zero inference from free-form LLM text). When no persisted `MOD-03` `verification_records` exist, falls back to structured `task.result_payload["verification"]`, defaulting to `NOT_REQUIRED` when absent/null and failing safe to `UNVERIFIED` when malformed.
  - **`VERIFIED` & `NOT_REQUIRED`**: Deliver the normal sanitized completion message (`final_answer` or `"Done."`) without exposing verification internals.
  - **`UNVERIFIED`**: Leads with `**Completed — Outcome Unverified**`, explicitly discloses that the outcome could not be independently verified, lists attempted action(s) and the sanitized `Could not confirm` reason from evidence, and labels any assistant response as `**Response (unverified):**`.
  - **`FAILED` (Verification Failure vs. Execution Failure)**:
    - Verification failures (`TASK_FAILED` with `error_code="VERIFICATION_FAILED"` or `TASK_FAILED` with authoritative `MOD-03` `FAILED`, plus defense-in-depth `TASK_COMPLETED` with authoritative `MOD-03` `FAILED`) render `**Verification Failed**` with attempted action(s) and sanitized reason, suppressing any optimistic `final_answer`.
    - Execution failures render `Stopped due to task budget limit (<code>): ...` or `Execution failed — unable to complete your request (<code>): ...`, clearly distinct from verification failures.
  - Preserves existing `ContentFormat.MARKDOWN` → `MOD-01` Telegram HTML formatting/chunking, secret redaction (`sanitize_user_message` / `sanitize_user_error_message`), write-ahead `DISPATCHING`/`UNKNOWN_OUTCOME`, retry, and terminal `SENT` deduplication/idempotency.

### 3.2 Files Delivered Across `V1.1`, `V1.2` & `V1.3`

| Component | File(s) |
| :--- | :--- |
| **Migration (`V1.1`)** | [0012_verification_foundation.py](file:///f:/Projects/Orbi/alembic/versions/0012_verification_foundation.py) |
| **Config & Wiring** | [config.py](file:///f:/Projects/Orbi/src/orbi/config.py), [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py) |
| **MOD-07 Contracts & Registry** | [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod07_tool_registry/models.py), [repository.py](file:///f:/Projects/Orbi/src/orbi/modules/mod07_tool_registry/repository.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod07_tool_registry/__init__.py) |
| **MOD-08 Probe Gateway** | [errors.py](file:///f:/Projects/Orbi/src/orbi/modules/mod08_gateway/errors.py), [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod08_gateway/models.py), [gateway.py](file:///f:/Projects/Orbi/src/orbi/modules/mod08_gateway/gateway.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod08_gateway/__init__.py) |
| **MOD-03 Evidence & Summary** | [verification.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/verification.py), [contracts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/contracts.py), [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/__init__.py) |
| **MOD-04 Runtime Loop** | [verification.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/verification.py), [graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/models.py), [runtime.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/runtime.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/__init__.py) |
| **MOD-15 Audit** | [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod15_audit/service.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod15_audit/__init__.py) |
| **MOD-18 Verification-Aware Delivery (`V1.3`)** | [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/service.py) |
| **Pilot Starter Tool** | [starter.py](file:///f:/Projects/Orbi/src/orbi/tools/starter.py) |
| **Tests** | [test_v11_verification_foundation.py](file:///f:/Projects/Orbi/tests/verification/test_v11_verification_foundation.py), [test_v12_runtime_verification_loop.py](file:///f:/Projects/Orbi/tests/verification/test_v12_runtime_verification_loop.py), [test_v13_verification_aware_delivery.py](file:///f:/Projects/Orbi/tests/verification/test_v13_verification_aware_delivery.py), [test_telegram_and_app.py](file:///f:/Projects/Orbi/tests/m5/test_telegram_and_app.py) |

---

## 4. Automated Verification & Regression Results (`2026-11-29`)

- **Focused Verification Suite** (`pytest tests/verification/ -v`):
  - **Result**: **`29 passed`** (`8` V1.1 + `11` V1.2 + `10` V1.3, `0 failed`).
  - Verified (`V1.1` & `V1.2`): deterministic path/assertion evaluation, `notes.add_note@1.1.0 → notes.list_notes@1.0.0` happy path, silent-drop completion-gate halt, recoverable same-semantic-operation retry (with volatile `request_nonce` change) supersession, unrelated same-tool operation (`A` failed + `B` verified) non-supersession, cross-version (`1.0.0` vs `1.1.0`) non-supersession, queued tool-call suppression on `REQUIRED` `FAILED` and `UNVERIFIED` (`executed: false`, `0` `MOD-08` dispatches, `0` `ACTION` receipts, 1-to-1 `ToolMessage` pairing), non-idempotent retry prohibition, probe execution failure & probe budget exhaustion fail-closed, `BEST_EFFORT` `UNVERIFIED` & unverified `NOT_REQUIRED` flows, probe retry delays & version pinning, and monotonic policy-aware `MOD-03` goal aggregation against exact receipt tool versions and inconsistent/stale `GOAL` records.
  - Verified (`V1.3`): `VERIFIED` and `NOT_REQUIRED` (including legacy missing-key) normal delivery, `UNVERIFIED` explicit disclosure + secret redaction + Telegram HTML formatting + empty-answer guard, `FAILED` verification failure vs. execution failure distinction + defense-in-depth authoritative `MOD-03` override on `TASK_COMPLETED`, fail-safe `UNVERIFIED` on malformed verification metadata, authoritative `MOD-03` `UNVERIFIED` on missing payload key, and transient retry + pre-ack crash duplicate delivery idempotency.
- **Full `M0`–`M7` + Verification Regression Suite** (`pytest tests/m0 tests/m1 tests/m2 tests/m3 tests/m4 tests/m5 tests/m6 tests/m7 tests/verification -q`):
  - **Result**: **`195 passed, 4 skipped, 0 failed`** *(the `4` skips are credential-gated live external API smoke tests)*.

---

## 5. Remaining Limitations & Deferred Scope

1. **Semantic-Argument Changes During Recovery**: Because supersession strictly requires an exact `(tool_id, tool_version, target_resource, canonical_arguments_hash)` match, changing a *semantic* argument during recovery (rather than only volatile fields) does not supersede a prior failed operation. This fail-closed constraint is intentionally deferred pending explicit plan/operation lineage in a future milestone.
2. **Mixed Execution + Verification Failures (`Deferred`)**: If a task halts with a non-verification execution error (e.g., `BUDGET_EXCEEDED_STEPS`) after a prior `STEP` verification failed, `MOD-18` reports the terminal execution/budget error code rather than blending both categories into a single message. Combined multi-cause failure reporting is intentionally deferred beyond Verification Loop V1.
3. **Sensitive Actions Locked**: `SENSITIVE_WRITE` and `IRREVERSIBLE` tool approvals and execution remain hard-locked (`ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`).
