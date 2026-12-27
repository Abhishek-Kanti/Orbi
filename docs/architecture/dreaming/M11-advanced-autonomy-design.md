# Orbi MOD-11 Dreaming — M11: Advanced Autonomy Architecture & Design

- **Status**: M11 Implementation Design (Branch: `feature/dreaming`)
- **Module**: `src/orbi/modules/mod11_dreaming/autonomy.py`
- **Scope**: Bounded, explicitly authorized, revocable, human-oversight-enforced autonomous action coordination. Excludes M12 Production Hardening and any autonomous MOD-10 memory mutation/approval/retirement.

---

## 1. Authoritative Scope & Architectural Boundaries

- **MOD-11 (Dreaming Autonomy)**: Detects opportunities from experience/personalization, generates `ActionProposal`s, classifies risk (`LOW`, `MEDIUM`, `HIGH`, `PROHIBITED`), evaluates explicit `AutonomyAuthorization` + `AutonomyPolicy` bounds, requires action-hash-bound human `ApprovalRecord`s where required, coordinates bounded execution, and records `AutonomyAuditEvent`s + M9-C feedback outcomes.
- **MOD-10**: Remains the sole authoritative memory ledger. Autonomy authorization **never** grants memory approval, memory mutation, or memory retirement.
- **MOD-04 / Runtime**: Receives authorized autonomy capability context only through explicit runtime contracts; prompts/models/confidence **never** grant or escalate permissions.

## 2. Domain Contracts & Lifecycle

- **`ActionRiskClassification`**: `LOW` (safe read/draft within explicit scope), `MEDIUM` (bounded external/stateful action within explicit grant), `HIGH` (requires explicit per-action human approval), `PROHIBITED` (never autonomous).
- **`AutonomyLifecycleState`** & `ALLOWED_AUTONOMY_TRANSITIONS`:
  - `PROPOSED` -> `RISK_CLASSIFIED` -> `AUTHORIZATION_CHECKED` -> `AWAITING_APPROVAL` | `READY_TO_EXECUTE` | `DENIED`
  - `AWAITING_APPROVAL` -> `READY_TO_EXECUTE` | `DENIED` | `EXPIRED` | `REVOKED`
  - `READY_TO_EXECUTE` -> `EXECUTING` | `REVOKED` | `EXPIRED` | `DENIED`
  - `EXECUTING` -> `SUCCEEDED` | `FAILED_RETRYABLE` | `FAILED_PERMANENT` | `REVOKED`
  - `FAILED_RETRYABLE` -> `EXECUTING` | `FAILED_PERMANENT` | `REVOKED`
- **`ActionSpecification`**: Immutable `action_type`, `target_resource`, `parameters`, `prohibited_flags`, and canonical `spec_hash` (SHA-256).
- **`AutonomyPolicy`**: Enforceable bounds (`permitted_action_types`, `prohibited_action_types`, `permitted_tools`, `max_execution_depth`, `max_retries`, `max_executions_per_window`, `time_limit_seconds`, `require_approval_for_medium_risk`, `never_allow_memory_mutation=True`).
- **`AutonomyAuthorization`**: Explicit, attributable, revocable grant (`authorization_id`, `tenant_id`, `actor_user_id`, `granted_by_principal`, `permitted_actions`, `prohibited_actions`, `resource_scope`, `issued_at`, `expires_at`, `revoked_at`, `revocation_reason`).
- **`ApprovalRecord`**: Bound to `(proposal_id, action_spec_hash, tenant_id, actor_user_id, approved_by_principal, expires_at)`. Any modification to `ActionSpecification` changes `spec_hash` and invalidates the approval!
- **`ExecutionRecord` & `AutonomyAuditEvent`**: Idempotent (`idempotency_key`), checkpointed, redacted audit trail (`scrub_tier_a_secrets`, sensitive masking).

## 3. Mandatory Enforcement Call Graph

```text
ActionProposal (with ActionSpecification + spec_hash)
  └─▶ AutonomyCoordinator.evaluate_proposal(...)
        ├─▶ RiskClassifier (LOW / MEDIUM / HIGH / PROHIBITED)
        ├─▶ AutonomyPolicyEnforcer.validate(...)  [fail-closed if policy missing/violated]
        ├─▶ AutonomyAuthorizationValidator.validate(...) [tenant, user, scope, expiry, revocation]
        └─▶ ApprovalRequirementCheck -> AWAITING_APPROVAL (hash-bound) or READY_TO_EXECUTE
              └─▶ AutonomyExecutor.execute(...)
                    ├─▶ Re-verify authorization + revocation + emergency stop + policy budget + approval spec_hash
                    ├─▶ Execute bounded handler (with retry & checkpointing; re-check revocation before retry)
                    └─▶ Record ExecutionRecord + AutonomyAuditEvent + optional M9-C FeedbackEvent
```

## 4. Persistence, Executor & Orchestration Integration (Stage I)
- **Executor Boundary**: `AutonomyExecutorPort` + `BoundedAutonomyExecutor` (`SUPPORTED_SAFE_ACTIONS = {"read_summary", "draft_message", "prepare_brief", "analyze_schedule"}`), rejecting unsupported or prohibited actions independently without deciding authorization.
- **Orchestrator Integration**: `DreamingOrchestrator.run_cycle(..., action_proposals=())` evaluates explicit `ActionProposal`s via `AutonomyCoordinator` inside `CANDIDATE_GENERATION` (failure-isolated; `MemoryCandidate`s are never auto-executed as actions).
- **Concurrency & In-Flight Safety**: Per-`(tenant_id, proposal_id)` locking serializes concurrent `execute_proposal(...)` calls; an in-flight `EXECUTING` record prevents blind replay of ambiguous interrupted operations.
- **Persistence**: `InMemoryAutonomyStore` is non-durable across process restarts (`M12` dependency for PostgreSQL autonomy tables).
