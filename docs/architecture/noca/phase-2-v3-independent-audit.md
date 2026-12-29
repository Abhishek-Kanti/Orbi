# Orbi × NVIDIA NOCA — Phase 2 Revised v3 Independent Architectural & Implementation-Contract Audit

- **Audit Target:** [phase-2-integration-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-integration-design.md) *(Stage A — Revised v3, 953 lines)*
- **Verified Repository Baseline:** Branch `feature/noca`, HEAD `2bc2e3c9f9e692c3bb0666a0b5b58213e204cb66` (Phase 1), parent `7f02a6d3ecb27a1781eb755ab1ebcc4ac520db10` (Phase 0), `main` untouched at `4a7b34d0ff8bb7116dbe500a2028ad4b71d3dd0d`
- **Audited Primary Sources:** [phase-2-integration-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-integration-design.md), [ADR-015](file:///f:/Projects/Orbi/docs/04-adr/ADR-015-noca-execution-bridge-and-hil-intelligence.md), [0022_noca_execution_bridge.py](file:///f:/Projects/Orbi/alembic/versions/0022_noca_execution_bridge.py), [alembic/env.py](file:///f:/Projects/Orbi/alembic/env.py), [transport.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py), [protocol.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py), [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/models.py), [store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/store.py), [bridge.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/bridge.py), [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py), [config.py](file:///f:/Projects/Orbi/src/orbi/config.py), [logging_config.py](file:///f:/Projects/Orbi/src/orbi/logging_config.py), Phase 0 fixtures (`tests/fixtures/noca_phase0/p0_01`–`p0_07`)
- **Audit Scope:** Strictly read-only design review. Zero source code, migration, test, configuration, `MOD-14`, `MOD-01`, Phase 0, or Phase 1 files were modified. PostgreSQL was not started. No remediation was implemented.

---

## 1. Executive Verdict

**Final Approval Recommendation: `NOT APPROVED FOR STAGE B`**

Revised v3 represents a substantial architectural improvement over v1 and v2—particularly in its three-plane separation concept, single-use PostgreSQL grant consumption model (`orbi_app.noca_consumed_grants`), HKDF-SHA256 key derivation, `pg_advisory_xact_lock` idempotency serialization, explicit removal of `_issued_by_factory` as a security claim, and 7-category lookup classification.

However, an independent forensic audit against the actual Phase 1 repository code, PostgreSQL 16 concurrency semantics, and NOCA v0.0.2 protocol behavior uncovered **three P0 safety/correctness failures** and **four P1 contract/operational defects** that violate the Stage B approval criteria:

1. **P0-1 (`FAIL` — Audit B): `launch_attempted_at IS NULL` cannot safely prove an execution was never launched.** Migration `0023` backfills existing/Phase 1 rows as `NULL`, Phase 1 `bridge.start_execution` / `store.create_execution(STARTING)` / `activate_queued_execution` leave it `NULL`, and v3's own `request_execution(queue_only=False)` does not stamp it. Category 1(i) (§8.1) would prematurely transition an actively initializing task to `FAILED` and release its desktop slot!
2. **P0-2 (`FAIL` — Audit E): Durable `STOP_REQUESTED` / `STOPPING` executions become permanently stranded after a crash before `noca task stop` reaches NOCA.** Plane 2's background reconciler is specified as read-only observation (`get_task_status` only) and never re-issues `stop_task`. If Orbi crashes after committing `STOP_REQUESTED` / `STOPPING` (or NOCA is briefly unreachable), the NOCA agent continues controlling the desktop indefinitely until a human manually calls `stop_execution` again with a new grant!
3. **P0-3 (`FAIL` — SQL/Concurrency Race): Concurrent `NocaReconciliationWorker` silently overwrites `STOPPING` back to `RUNNING`.** `stop_execution` commits `status='STOPPING'` without invalidating an active reconciler's `lease_token`, and §12.5's `update_execution_state` SQL has no `AND status <> 'STOPPING'` or terminal-state guard. A reconciler that polled `running` 100ms before `stop_execution` committed `STOPPING` will commit `status='RUNNING'` under its still-valid `lease_token`, violating §9.1's forbidden `STOPPING -> RUNNING` transition and erasing the emergency stop!
4. **P1-1 (`FAIL` — Audit C): Emergency-stop transport/timeout/telemetry mismatches.** (a) §13.2 reports `noca_emergency_stop_available=True` even when `SubprocessNocaTransport.allow_live_execution=False` rejects `task stop` with `NocaDisabledError`; (b) `protocol.py:786` defaults `stop_task` timeout to **`65.0s`** (`max(default_timeout, 65.0)`), exceeding v3's `noca_reconcile_lease_ttl_seconds = 60s` and `command_timeout = 30s`; (c) `emergency_stop_execution()` is referenced in prose without specifying an atomic single-TX `(STOPPED, NOCA_TASK_STOP_CONFIRMED, queued_query=NULL)` commit (Phase 1 `bridge.py:771-789` uses two separate transactions).
5. **P1-2 (`CONDITIONAL PASS` — Audit A): Cross-sandbox duplicate-execution prevention is overstated as absolute in §5.2.** A dispatcher paused past the 45s grace window between Step 5 (`assert_lease_alive`) and OS process spawn can still launch on Sandbox A after Category 1(ii) releases the desktop slot and Sandbox B starts on the **same** desktop target—where NOCA's per-sandbox `UNIQUE(task_id)` and `flock(runner.lock)` provide **zero** cross-sandbox protection.
6. **P1-3 (`CONDITIONAL PASS` — Audit D): Grant issuance authorization contract & grant-free idempotency recovery gap.** `container.noca_grant_issuer` lacks an explicit issuance-time authorization/audit contract, and there is no read-only `get_execution_by_idempotency_key` method—forcing callers recovering from a post-commit crash (who lack `execution_id`) to scan `list_executions` or mint and burn an unnecessary second grant.
7. **P1-4 (`CONDITIONAL PASS` — Audit F): Operational discovery & Phase 3 break-glass gate for permanent `RECOVERY_REQUIRED` slots.** Missing `list_executions(status=...)` filter, `recovery_required_count` readiness metric, periodic `WARNING` log, operator evidence checklist, and explicit blocking gate requiring break-glass decommission before Phase 3 live enablement.

All seven issues are straightforward to remediate in a focused **Revised v4** design pass prior to Stage B authorization.

---

## 2. Seven-Finding Verification Matrix

| # | Original Finding & Problem | Exact v3 Section(s) | Proposed Mechanism in v3 | Supporting Evidence | Remaining Weakness | Audit Verdict |
| :-: | :--- | :--- | :--- | :--- | :--- | :---: |
| **A** | **Emergency Stop When Execution Is Disabled:** Disabling `noca_enabled=False` must never block emergency stop or termination verification, and must never imply tasks stopped. | §3, §4.1, §7, §10 (#7), §13.2 | Three-plane split (Plane 2 Emergency Control always wired); `stop_execution` persists `STOP_REQUESTED`/`STOPPING` before calling NOCA; 3-tier kill-switch requires positive evidence. | Correctly removes caller-supplied proofs; separates Plane 2 vs Plane 3 in gating matrix (§4.1); keeps `NocaQueueDispatcher=None` when disabled. | **Three concrete failures:** (1) Stranded `STOP_REQUESTED` on crash because Plane 2 reconciler is observation-only (Audit E); (2) concurrent reconciler can overwrite `STOPPING -> RUNNING` (§12.5); (3) misleading `noca_emergency_stop_available=True` when `SubprocessNocaTransport.allow_live_execution=False` + 65s `stop_task` timeout mismatch (`protocol.py:786`). | **FAIL** |
| **B** | **Dispatcher Lease Safety:** `NocaQueueDispatcher` lacked lease heartbeats, cancellation, pre-launch fencing, and complete crash analysis. | §5, §10 (#1–#4), §12.3–§12.7 | Shared `_NocaLeaseHeartbeat`, renewal-failure `op_cancel_event`, pre-launch `mark_launch_attempted`, lease-fenced Phase 3 commits, 4-scenario crash table. | Eliminates DB lock holding across CLI I/O; fences stale DB commits via `(worker_id, lease_token, lease_expires_at > now())`; honestly disclaims PG/NOCA 2PC. | (1) **`launch_attempted_at IS NULL` is ambiguous** for Phase 1 / pre-0023 / `request_execution(queue_only=False)` rows (Audit B); (2) §12.5 SQL omits `AND status = 'STARTING'` / `AND status <> 'STOPPING'` guards; (3) §5.2 overstates cross-sandbox duplicate prevention after Category 1(ii) slot release (Counterexample 1). | **FAIL** |
| **C** | **Governance Grant Replay & Issuance:** Grants lacked atomic replay protection, key separation, rotation, and crash-after-consumption recovery. | §6.1–§6.2, §10 (#5–#6), §11, §15.1 | Atomic `orbi_app.noca_consumed_grants` (`ON CONFLICT DO NOTHING RETURNING`) inside same TX as domain insert; dual `clock_timestamp()`; `pg_advisory_xact_lock` idempotency serialization; HKDF-SHA256 domain separation; `key_id` rotation; 24h pruning floor. | Sound RFC 5869 HKDF-SHA256 separation from raw `approval_hmac_secret`; single-TX atomicity eliminates orphaned consumed grants on pre-commit crash; advisory lock prevents concurrent-retry `NocaSandboxBusyError`. | (1) `NocaGovernanceGrantIssuer.issue_grant` authorization & MOD-15 issuance audit contract not explicitly specified; (2) no grant-free `get_execution_by_idempotency_key` read API so post-commit crash recovery without `execution_id` must scan `list_executions` or burn a second grant. | **CONDITIONAL PASS** |
| **D** | **Caller Context Provenance:** v2 falsely claimed private `_issued_by_factory=True` was a security boundary. | §6.3, §15.2 | Removes `_issued_by_factory` security claim; forbids exposing `NocaCallerContext` as external DTO; revalidates live PG `users`, `tenant_memberships`, tenant ownership, fail-closed OpenFGA, and single-use grants on every call. | Explicitly states in-process Python trust limitation; enforces defense-in-depth at service boundary; adversarial test matrix covers forged contexts & cross-tenant IDs. | `NocaGovernanceGrantIssuer` sits directly on `OrbiRuntimeContainer`—needs explicit issuance-boundary guardrails so in-process callers cannot mint grants without independent authorization checks (Audit D). | **CONDITIONAL PASS** |
| **E** | **`queued_query` Retention Lifecycle:** v2 contradicted itself by clearing `queued_query` on ambiguous failure (`INTERRUPTED`). | §1, §5.3, §6.4, §9.1, §11, §13.2 | Retains `queued_query` across `QUEUED`, `STARTING`, and ambiguous post-launch `INTERRUPTED`/`RECOVERY_REQUIRED`; clears strictly on durable NOCA acceptance, confirmed terminal state, or explicit operator `scrub_queued_query`; adds log/audit exclusions and 24h warning. | Fully resolves v2's contradiction; adds `ck_noca_executions_queued_query_nonblank` and partial retention index; excludes content from `logging_config.py` and MOD-15; adds `extract_secrets_from_settings()` for grant secrets. | Minor: `NocaExecutionRecord` in `models.py` must be explicitly split from external/summary DTOs so `queued_query` cannot leak via `__repr__` or accidental serialization; also `scrub_queued_query` on `STARTING` with an *expired* lease must acquire/invalidate the lease atomically so a stale dispatcher cannot overwrite it. | **CONDITIONAL PASS** |
| **F** | **Authoritative Absence vs. Transient Failure:** Failed or premature lookups must never release active slots. | §1, §2.6, §8, §9.1, §12.1, §15.2 | 7-category lookup classifier; configurable 45s visibility grace + `list_tasks` corroboration for NOCA v0.0.2's `nohup` startup race; bounded exponential backoff; fail-closed escalation to `RECOVERY_REQUIRED`. | Correctly distinguishes all 7 error classes; explicitly states elapsed time alone never proves absence; holds slots on timeouts/errors/malformed/permission failures. | **Fails on Category 1(i):** relies on `launch_attempted_at IS NULL` as proof of pre-launch crash, which is **false** for Phase 1 / pre-0023 / `request_execution(queue_only=False)` rows (Counterexample 2)! Also needs explicit PG server-clock-only rule (`clock_timestamp()`, never Python `datetime.now()`). | **FAIL** |
| **G** | **Clarify Live Execution Safety:** Exact precedence across `noca_enabled`, `noca_allow_live_execution`, `SubprocessNocaTransport`, and `NocaExecutionBridge`. | §3.1, §4.2, §13.1, §15.2 | Four-layer precedence model; `noca_allow_live_execution` hard-locked `False` in Phase 2 (`ValueError` if `True`); `SubprocessNocaTransport(allow_live_execution=False)` unconditionally blocks `Popen`; full truth table; zero caller overrides. | Clean, unambiguous proof that zero real OS subprocesses can spawn in Phase 2 even when `noca_enabled=True` without a fake transport. | Minor: Phase 3+ emergency-control transport capability (`allow_emergency_control` + command allowlist) should be explicitly specified on `SubprocessNocaTransport` (both flags locked `False` in Phase 2) and reflected accurately in readiness telemetry (Audit C). | **CONDITIONAL PASS** |

---

## 3. Five Original Approval-Requirement Assessments

| # | Requirement | Verdict | Independent Forensic Assessment |
| :-: | :--- | :---: | :--- |
| **1** | **Launch and lease race** | **FAIL** | Lease acquisition (`SKIP LOCKED`), heartbeat renewal, and Phase 3 token fencing are well-structured, **but** (a) `launch_attempted_at IS NULL` fails on Phase 1/direct-start provenance (Counterexample 2); (b) §12.5 SQL omits `AND status = 'STARTING'` / `AND status <> 'STOPPING'` guards (Counterexample 4); and (c) §5.2 overstates cross-sandbox duplicate prevention after Category 1(ii) slot release (Counterexample 1). |
| **2** | **Grant consumption recovery** | **CONDITIONAL PASS** | Single-TX atomic grant consumption + `noca_executions` insert + `pg_advisory_xact_lock` idempotency serialization + dual `clock_timestamp()` + HKDF-SHA256 domain separation are strong and crash-safe. Conditions: (a) specify issuance-time authorization & audit inside `NocaGovernanceGrantIssuer`; (b) add grant-free `get_execution_by_idempotency_key` read API; (c) handle `NocaApplicationService` crash after TX commit when `queue_only=False` (must set `launch_provenance='CLAIMED_NOT_LAUNCHED'` and follow dispatcher pre-launch stamp protocol). |
| **3** | **Emergency termination while disabled** | **FAIL** | Plane 2 separation is architecturally right in intent, **but** fails on three concrete execution paths: (a) `STOP_REQUESTED`/`STOPPING` strands permanently if Orbi crashes before `stop_task` reaches NOCA because Plane 2 reconciler never re-issues `stop_task` (Counterexample 3); (b) concurrent reconciler overwrites `STOPPING -> RUNNING` (Counterexample 4); (c) `noca_emergency_stop_available=True` misstates live transport capability when `allow_live_execution=False`, and `stop_task`'s 65s timeout (`protocol.py:786`) conflicts with 60s lease / 30s command timeout. |
| **4** | **Reconciliation safety** | **FAIL** | 7-category error taxonomy, backoff, and fail-closed `RECOVERY_REQUIRED` escalation are solid, **but** fails on: (a) Category 1(i) trusting `launch_attempted_at IS NULL` (Counterexample 2); (b) reconciler Phase 3 commit overwriting `STOPPING` (Counterexample 4); (c) reconciler not actively driving `STOPPING` rows to termination; (d) mixing server time (`clock_timestamp()`) vs Phase 1 Python `_utc_now()` unless explicitly forbidden. |
| **5** | **Migration `0023`** | **CONDITIONAL PASS** *(Live PG: **NOT VERIFIED**)* | **Note: Live PostgreSQL verification has NOT occurred** (`orbi-postgres` is stopped; Stage B will execute live round-trip). Static SQL audit against PostgreSQL 16 and `alembic/env.py` confirms valid DDL syntax, transactional DDL rollback safety, non-cascading `ON DELETE RESTRICT` FKs on `noca_consumed_grants`, valid partial indexes, explicit named `CHECK` constraints, and honest downgrade data-loss analysis. **Required additions before Stage B:** (1) add `launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN'` + named `CHECK` constraint on `noca_executions` (to fix Defect P0-1); (2) clarify that `idx_noca_executions_reconcile_claimable` aids filtering (not zero-sort ordering) due to leading `OR/<=` range predicates; (3) add `ck_noca_executions_terminal_no_queued_query` or enforce scrubbing on terminal transitions. |

---

## 4. Six Additional Mandatory Safety Assessments (A–F)

### Audit A — Lease Fencing and External Launch Race: **`CONDITIONAL PASS`**

**Exact Ordering Audited (§5.2):**
1. `TX1` (`claim_next_queued_for_dispatch`): `QUEUED -> STARTING`, sets `(wA, tok1, lease_expires_at = now() + 60s, launch_attempted_at = NULL)`, commits.
2. Start `_NocaLeaseHeartbeat(wA, tok1)`.
3. In-memory monotonic `assert_lease_alive(>=2s)`.
4. `TX2` (`mark_launch_attempted`): `UPDATE launch_attempted_at = COALESCE(..., clock_timestamp()) WHERE status='STARTING' AND wA AND tok1 AND lease_expires_at > now()`.
5. Final in-memory monotonic `assert_lease_alive(>=2s)`.
6. `transport.execute(["noca", "task", "start", ...])` (`subprocess.Popen`).
7. `TX3` (lease-fenced outcome commit).

**Explicit Distinction of the Four Guarantees:**

| Guarantee Dimension | Actual Strength in v3 | Exact Reality |
| :--- | :--- | :--- |
| **1. Database fencing** | **Strong (Deterministic in PG)** *(once §12.5 status guards are added)* | Every DB mutation in `TX2` and `TX3` requires matching `(claimed_by_worker_id, lease_token, lease_expires_at > now())`. A stale dispatcher cannot modify PostgreSQL after takeover. |
| **2. External side-effect fencing** | **Best-Effort / Probabilistic ONLY** | PostgreSQL and NOCA share no distributed lock or 2PC. If Dispatcher A pauses **after Step 5 and before OS `Popen`** (or after `nohup` detaches inside OpenShell), PostgreSQL lease expiry **cannot** stop the OS process or detached `nohup` runner from executing. |
| **3. Duplicate-launch prevention** | **Strong within ONE sandbox; Probabilistic across TWO sandboxes sharing ONE desktop target** | Within **one sandbox**, NOCA's `UNIQUE(task_id)` in `tasks.sqlite3` + OS `flock(runner.lock)` + `rejectConflictingActiveTask` prevent two concurrent tasks on that sandbox. Across **two distinct sandboxes (Sandbox A & Sandbox B) sharing one desktop target**, NOCA has **zero** cross-sandbox lock: if Dispatcher A freezes past lease expiry AND past the 45s visibility grace window (Counterexample 1), Category 1(ii) releases the desktop slot, Sandbox B launches Task 2, and waking Dispatcher A can launch Task 1 on Sandbox A simultaneously! |
| **4. Recovery when launch outcome is uncertain** | **Strong (Fail-Closed)** *(once P0-1 provenance is fixed)* | Active slots and `queued_query` are retained; no automatic blind re-launch ever occurs; reconciler probes status/events and adopts live tasks or escalates to `RECOVERY_REQUIRED`. |

**Conclusion:** The system **cannot** guarantee mathematical at-most-once external launch across OS scheduling pauses or absolute two-sandbox mutual exclusion without a target-host fencing lock (Phase 3+ `MOD-14` companion). v3 §5.2 MUST replace *"Why duplicate execution is STILL prevented across the PG/NOCA boundary"* with an honest probabilistic-bound statement and also pass a monotonic deadline into `SubprocessNocaTransport.execute()` checked immediately before `subprocess.Popen`.

---

### Audit B — Phase 1 Launch Provenance: **`FAIL`**

Inspected directly in [bridge.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/bridge.py) (`start_execution`, lines 113–183) and [store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/store.py) (`create_execution`, `activate_queued_execution`, lines 424–531):
- **Historical / pre-0023 records:** Any `noca_executions` row created before Migration `0023` gets `launch_attempted_at = NULL` via `ADD COLUMN ... TIMESTAMPTZ`.
- **Preserved Phase 1 paths:** `NocaExecutionBridge.start_execution()` and `PostgresNocaStore.create_execution(initial_status=STARTING)` / `activate_queued_execution()` are explicitly preserved as backward-compatible in Phase 2, and NONE of them write `launch_attempted_at`.
- **Direct Phase 2 start (`request_execution(queue_only=False)`):** v3 §6.2 Sequence B1 Step 9 inserts `status = 'STARTING'` directly without setting `launch_attempted_at` or specifying a `mark_launch_attempted` call before `start_new_task`.
- **Consequence:** `launch_attempted_at IS NULL` is **provably ambiguous**—it can mean (a) dispatcher crashed before `mark_launch_attempted`, (b) pre-0023 row that WAS launched, (c) Phase 1 `bridge.start_execution` crash mid-launch, or (d) Phase 2 `request_execution(queue_only=False)` crash mid-launch!
- **Why this fails Audit B:** v3 §8.1 Category 1(i) treats `status == 'STARTING' AND launch_attempted_at IS NULL` + a single `task_not_found` as authoritative proof of pre-launch crash and **immediately releases the active desktop slot without waiting the 45s visibility grace or calling `list_tasks`** (Counterexample 2).
- **Required Fix:** Introduce explicit non-null `launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN'` (`CHECK (launch_provenance IN ('UNKNOWN', 'CLAIMED_NOT_LAUNCHED', 'LAUNCH_ATTEMPTED', 'LAUNCH_CONFIRMED'))`), default all historical/Phase 1 rows to `'UNKNOWN'`, restrict Category 1(i) fast-path strictly to `'CLAIMED_NOT_LAUNCHED'`, and route `'UNKNOWN'` through full grace window (anchored to `COALESCE(launch_attempted_at, updated_at, created_at)`) + `list_tasks` corroboration.

---

### Audit C — Actual Emergency-Stop Capability: **`FAIL`**

Inspected directly in [transport.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py) (lines 38–75), [protocol.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py) (lines 774–795), and [bridge.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/bridge.py) (lines 725–857):

1. **Can an existing execution actually be stopped when `noca_enabled=False`?**
   - **Under `FakeNocaTransport`:** Yes, Plane 2 `emergency_stop_execution()` bypasses `bridge._enabled` while still requiring PG `ACTIVE` + `OWNER` + OpenFGA `tenant#admin` & `instance#operator` + single-use `noca.execution.stop` grant.
   - **Under real `SubprocessNocaTransport` in Phase 2:** **No.** `SubprocessNocaTransport.execute()` unconditionally raises `NocaDisabledError` whenever `allow_live_execution=False` (`transport.py:66-70`). While intentionally preventing live subprocess execution in Phase 2 (when no real NOCA task can be started either), this creates **three concrete design-vs-code mismatches** in Revised v3:
     - **Mismatch C1 (Misleading Readiness Flag):** §13.2 sets `noca_emergency_stop_available = True` unconditionally, which falsely implies live NOCA termination can execute when `SubprocessNocaTransport.allow_live_execution=False` actually rejects `task stop`! Must expose distinct `noca_emergency_stop_api_enabled` vs `noca_emergency_stop_transport_live` (which is `False` in Phase 2).
     - **Mismatch C2 (`stop_task` 65s Timeout vs. 60s Lease / 30s Command Timeout):** `protocol.py:786` defaults `stop_task` to `timeout_seconds or max(self._default_timeout, 65.0)` because NOCA cooperative stop + async operation settlement can take up to ~60s! v3 sets `noca_reconcile_lease_ttl_seconds = 60` and clamps every CLI call to `min(command_timeout=30.0, remaining_lease - 2.0)`—which would **prematurely abort `noca task stop`** at 30s before NOCA finishes stopping! Dedicated `noca_stop_command_timeout_seconds = 65.0` and lease TTL `>= 90s` (or heartbeat-renewed stop lease where `effective_timeout` respects active heartbeat renewal rather than single-TTL clamping, bounded by `stop_command_timeout_seconds` and cancelled immediately on heartbeat loss!) must be specified explicitly.
     - **Mismatch C3 (Underspecified `emergency_stop_execution()` & Split-TX Bug in Phase 1 `bridge.py`):** Phase 1 `bridge.py:771-789` updates `status='STOPPED'` in one DB transaction and `kill_switch_state='NOCA_TASK_STOP_CONFIRMED'` in a **second** DB transaction—a crash between lines 779 and 781 leaves `status='STOPPED'` (slot released!) with `kill_switch_state='STOP_REQUESTED'` and `queued_query` still non-null! v3 references `emergency_stop_execution()` in prose without specifying its exact single-TX atomic commit of `(status='STOPPED', kill_switch_state='NOCA_TASK_STOP_CONFIRMED', queued_query=NULL, completed_at=clock_timestamp())`.
2. **NOCA Unavailability & Retry Safety:** `stop_execution` commits `STOP_REQUESTED`/`STOPPING` before calling NOCA and preserves active slots when NOCA is unavailable; monotonic `validate_kill_switch_transition` makes retries idempotent—**except** for Audit E's stranded-stop crash defect and Counterexample 4's reconciler overwrite race.

---

### Audit D — Governance Grant Issuance Trust Boundary: **`CONDITIONAL PASS`**

- **Cryptographic Validity vs. Issuance Authority:**
  - `NocaGovernanceGrantVerifier` enforces valid domain-separated HMAC-SHA256 (RFC 5869 HKDF-SHA256 over `salt="orbi:mod19:noca-governance-grant:v1"`, `info="kid:<key_id>"`), exact `(tenant_id, user_id, action, resource_id, request_fingerprint, idempotency_key)` match, dual `clock_timestamp()` checks, and atomic PK consumption in `orbi_app.noca_consumed_grants`.
  - **HOWEVER**, v3 §3.1 attaches `self.noca_grant_issuer` publicly to `OrbiRuntimeContainer` without defining whether `issue_grant(...)` itself verifies caller authorization (live PG `ACTIVE` + `OWNER` + OpenFGA) and writes a MOD-15 `noca.authz.grant_issued` audit event! While `NocaApplicationService` still blocks an unauthorized user at consumption time, requiring `issue_grant(...)` to enforce live PG + OpenFGA checks + MOD-15 issuance audit (and keeping raw derived key material private inside the issuer/verifier) cleanly closes the distinction between cryptographic validity and authority to mint a grant!
- **Key Protection & Rotation:** `noca_grant_hmac_secret` and `noca_grant_previous_hmac_secret` use Pydantic `SecretStr`, are registered in `extract_secrets_from_settings()` for log masking, and never persist `signature_hmac` in PostgreSQL. Rotation pairing (`previous_key_id` iff `previous_hmac_secret`) is well-defined.
- **Replay Protection Across Concurrency & Restarts:** Backed durably by `orbi_app.noca_consumed_grants(grant_id UUID PRIMARY KEY)` with 24h post-expiry pruning floor—survives both concurrent `threading.Barrier` requests and full process restarts.
- **Idempotent Recovery Without Burning Unnecessary Grants:** **Gap identified.** Because `NocaApplicationService` lacks a read-only `get_execution_by_idempotency_key(ctx, idempotency_key)` endpoint (Plane 1, `tenant#member`, **zero grant consumed**), a caller that crashed before receiving `execution_id` must either scan `list_executions` (which doesn't even document returning `idempotency_key`) or mint and burn a second single-use grant `grant_2` via `request_execution`. Adding `get_execution_by_idempotency_key` cleanly enables grant-free crash recovery!

---

### Audit E — Durable Emergency-Stop Recovery: **`FAIL`**

Tracing all seven stop lifecycle stages exposes a **critical stranding defect** (Counterexample 3) and a **critical overwrite race** (Counterexample 4):

| Stage | Crash Window | What Happens in Revised v3 | Assessment |
| :---: | :--- | :--- | :---: |
| 1 | Crash after receiving stop request, before persisting `STOP_REQUESTED` | Nothing committed; caller gets error and retries. | Safe |
| 2 | **Crash AFTER persisting `STOP_REQUESTED` + `STOPPING`, BEFORE calling `noca task stop`** | **STRANDED!** Plane 2 reconciler ONLY runs read-only `get_task_status` (§3.1, §7.4). NOCA is still `running`. Reconciler NEVER sends `noca task stop`! Task keeps running on the user's desktop forever until human manually calls `stop_execution` again with a new grant! | **FAIL** |
| 3 | **Crash DURING `noca task stop` (or transient NOCA outage before stop reaches NOCA)** | Same **STRANDED** state if NOCA never received the stop! | **FAIL** |
| 4 | Crash AFTER NOCA accepted stop & transitioned to `stopped`, BEFORE Orbi persisted `STOPPED` | Plane 2 reconciler polls `get_task_status` -> sees `stopped` -> advances to `STOPPED` + Tier 1 (`queued_query=NULL`). *(Safe ONLY if reconciler also persists Tier 1 evidence atomically with `STOPPED`!)* | Conditional |
| 5 | Crash BETWEEN `update_execution_state(STOPPED)` and `update_kill_switch_state(NOCA_TASK_STOP_CONFIRMED)` (Phase 1 `bridge.py:771-789` split TX!) | Leaves `status='STOPPED'` (slot released!) with `kill_switch_state='STOP_REQUESTED'`! | **FAIL** *(must be 1 atomic TX!)* |
| 6 | Crash AFTER Tier 1 `NOCA_TASK_STOP_CONFIRMED`, BEFORE Tier 2/3 verification | Safe; operator can retry `stop_execution(verify_controller_drain=True, verify_desktop_halt=True)` monotonically without re-running `stop_task`. | Safe |
| 7 | **Concurrent reconciler in-flight when `stop_execution` commits `STOPPING`** | Reconciler finishes stale `get_task_status` (`running`) and executes §12.5 `UPDATE SET status='RUNNING' WHERE lease_token=tok1` -> **OVERWRITES `STOPPING` BACK TO `RUNNING`!!** | **FAIL** |

**Required Fix:**
1. `stop_execution` durable-intent TX MUST atomically invalidate any active worker lease (`claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL`) while setting `status='STOPPING'` and `kill_switch_state='STOP_REQUESTED'`.
2. Plane 2 `NocaReconciliationWorker` (even when `noca_enabled=False`!) MUST actively resume `STOPPING` / `STOP_REQUESTED` executions by invoking `stop_task` + independent `get_task_status` confirmation (respecting Layer 2 `allow_live_execution` in Phase 2 and `allow_emergency_control` in Phase 3+), with bounded exponential backoff on NOCA unavailability—so a committed `STOP_REQUESTED` NEVER strands!
3. Tier 1 confirmation MUST commit `(status='STOPPED', kill_switch_state='NOCA_TASK_STOP_CONFIRMED', kill_switch_evidence, queued_query=NULL, completed_at=clock_timestamp())` in **one atomic PostgreSQL transaction**.

---

### Audit F — Permanent `RECOVERY_REQUIRED` States: **`CONDITIONAL PASS`**

- **No unsafe automatic timeout:** Properly upheld—background workers never auto-release `RECOVERY_REQUIRED` slots.
- **Identified Operational Gaps (Must Be Addressed in v4):**
  1. **Discovery:** Add explicit `status` filter to `list_executions(ctx, status=..., limit=...)`, add non-secret `noca_recovery_required_count` to `get_status_report()` / `check_readiness()`, and emit a periodic structured `WARNING` log (`noca.recovery_required.attention_needed`) for rows in `RECOVERY_REQUIRED`.
  2. **Operator Evidence Checklist:** Document the mandatory pre-release evidence operators must collect: (a) latest PostgreSQL execution + `noca_hil_requests` + error history, (b) NOCA/OpenShell sandbox existence check (`openshell sandbox list` / `noca task list`), (c) target VM controller status (`noca vm services status`), and (d) host/target desktop inspection confirming no active automation.
  3. **Authorization, Audit & Phase Placement:** Deferring break-glass force-release of permanently destroyed sandboxes to **Phase 3 (as a mandatory blocking prerequisite BEFORE `noca_allow_live_execution=True` is ever enabled)** is acceptable for Phase 2 ONLY because Phase 2 cannot launch live sandboxes—provided v4 explicitly locks the Phase 3 break-glass contract (requires `OWNER` + OpenFGA `tenant#admin` & `instance#operator` + dedicated single-use grant `noca.execution.force_close_destroyed` + mandatory non-empty reason + immutable MOD-15 audit recording `desktop_isolation_verified=False` unless verified by host halt verifier!).

---

## 5. Concrete Counterexample Execution Sequences

### Counterexample 1 — Two-Sandbox Cross-Target Duplicate Execution After Dispatcher Freeze (Audit A)
```text
T=0s   : Target T has Sandbox A (sbx-a) and Sandbox B (sbx-b).
         Q1 (sbx-a, task_id="t1") and Q2 (sbx-b, task_id="t2") are both QUEUED.
T=1s   : Dispatcher A claims Q1 -> status='STARTING', lease=(wA, tok1, exp=T+61s).
T=2s   : Dispatcher A commits TX2 mark_launch_attempted -> launch_attempted_at=T+2s.
T=2.01s: Dispatcher A passes Step 5 assert_lease_alive(>=2s).
T=2.02s: OS preempts / suspends Dispatcher A process right BEFORE subprocess.Popen executes!
T=61s  : Dispatcher A's lease expires.
T=65s  : Reconciler B claims Q1 (tok2). Now (T+65s) >= launch_attempted_at(T+2s) + 45s grace!
         Reconciler B runs get_task_status("sbx-a","t1") -> task_not_found,
         and list_tasks("sbx-a") -> [].
         Category 1(ii) transitions Q1 -> FAILED (launch_confirmed_absent_after_grace)
         and RELEASES uq_noca_executions_one_active_per_desktop_target on Target T!
T=66s  : Dispatcher C claims Q2 on sbx-b -> launches t2 on sbx-b -> t2 is RUNNING on Target T!
T=70s  : Dispatcher A resumes from OS preemption and executes subprocess.Popen:
         `noca task start sbx-a --task-id t1 --query q1`.
         sbx-a has NO active task (t2 is on sbx-b!), so NOCA's per-sandbox flock & UNIQUE(task_id)
         DO NOT BLOCK IT!
RESULT : Both sbx-a (t1) AND sbx-b (t2) simultaneously drive physical Desktop Target T!
         (Dispatcher A's TX3 DB commit fails with NocaStaleLeaseError, but external side effect already happened!)
```

### Counterexample 2 — Premature Slot Release via `launch_attempted_at IS NULL` on Phase 1 / Direct-Start Row (Audit B — **P0**)
```text
T=0s : Phase 1 `bridge.start_execution(...)` OR Phase 2 `request_execution(queue_only=False)` inserts
       execution E1 (status='STARTING', launch_attempted_at=NULL, noca_task_id="t1").
T=1s : Process invokes `noca task start sbx-a --task-id t1 --query q1`.
       NOCA spawns detached `nohup python3 -m noca_agent run ...` inside sbx-a (SQLite row not committed yet).
T=2s : Orbi process crashes BEFORE updating E1 to RUNNING!
T=5s : Orbi restarts (after Migration 0023 or on same schema). E1 has:
       status='STARTING', launch_attempted_at=NULL, lease_expires_at=NULL.
T=6s : NocaReconciliationWorker claims E1 and polls get_task_status("sbx-a","t1").
       Because nohup python3 is still booting, NOCA returns structured `task_not_found` (exit 4)!
T=6s : Reconciler evaluates v3 §8.1 Category 1(i):
       `status == 'STARTING' AND launch_attempted_at IS NULL` -> TRUE!
       Reconciler skips the 45s visibility grace AND skips list_tasks, immediately sets
       E1.status = 'FAILED' ('dispatcher_crashed_before_launch'), and RELEASES Target T's active slot!
T=8s : Dispatcher promotes E2 onto Target T; meanwhile E1's detached nohup runner finishes booting!
RESULT : Two live NOCA tasks collide on Target T because NULL provenance was treated as proof of non-launch!
```

### Counterexample 3 — Permanently Stranded Emergency Stop After Crash Before `noca task stop` (Audit E — **P0**)
```text
T=0s : Execution E1 is RUNNING on Target T. User sets ORBI_NOCA_ENABLED=false to halt automation
       and calls `stop_execution(E1)`.
T=1s : `stop_execution` commits single-use grant consumption + `kill_switch_state='STOP_REQUESTED'`
       + `status='STOPPING'` + MOD-15 audit `noca.kill_switch.stop_requested`.
T=1.1s: Orbi process crashes BEFORE calling `noca task stop` (or WSL2/NOCA returns NocaTimeoutError).
T=10s : Orbi restarts with `noca_enabled=False`.
T=15s : Plane 2 `NocaReconciliationWorker` wakes up in observation-only mode (§3.1, §7.4).
        It calls ONLY `get_task_status` -> NOCA reports `state == "running"`!
        Because Plane 2 reconciler never re-issues `stop_task`, E1 stays in `STOPPING` forever!
RESULT : An authorized, durably committed emergency stop NEVER reaches NOCA; desktop automation
         keeps running indefinitely until a human notices and manually retries with a brand-new grant!
```

### Counterexample 4 — Concurrent Reconciler Overwrites `STOPPING` Back to `RUNNING` (SQL Race — **P0**)
```text
T=0.0s: Execution E1 is RUNNING.
T=0.1s: Reconciler W1 claims E1 (lease_token=tok1, lease_expires_at=T+60s) and commits Phase 1 TX.
T=0.2s: W1 calls `get_task_status` (outside DB TX) -> NOCA returns `state="running"`.
T=0.3s: User calls `stop_execution(E1)`.
        `stop_execution` commits `status='STOPPING'`, `kill_switch_state='STOP_REQUESTED'`
        WITHOUT invalidating W1's `lease_token=tok1`!
T=0.4s: W1 executes v3 §12.5 Phase 3 commit:
        `UPDATE orbi_app.noca_executions SET status='RUNNING', ...
         WHERE execution_id=E1 AND claimed_by_worker_id='w1' AND lease_token=tok1 AND lease_expires_at > now()`
        -> MATCHES 1 ROW AND COMMITS `status='RUNNING'`!
RESULT : §9.1's forbidden transition `STOPPING -> RUNNING` occurs silently in PostgreSQL!
         The emergency stop intent is erased from `status`, and if `stop_execution` crashes before
         reaching NOCA, not even a `STOPPING` reconciler will see it!
```

### Counterexample 5 — Premature Abort of Cooperative `noca task stop` Due to 65s vs 30s Timeout Mismatch (Audit C — **P1**)
```text
T=0s : E1 has an active computer_controller action batch in flight (up to 120s deadline;
       NOCA `task stop` waits up to ~60s for cooperative runner drain; `protocol.py:786` sets 65.0s default).
T=1s : `stop_execution` / reconciler invokes `stop_task` clamped to v3's `command_timeout = 30.0s`
       (or `min(30.0, remaining_lease - 2.0)`).
T=31s: SubprocessNocaTransport kills the `noca task stop` CLI process via `NocaTimeoutError`
       while NOCA's cooperative drain is still legitimately running!
RESULT : Spurious timeout failure + unnecessary `STOPPING` retries on every slow-draining stop!
```

---

## 6. SQL and Transaction Correctness Findings

1. **CRITICAL (`§12.5` Missing State-Transition Guards):** `update_execution_state` (`§12.5`) MUST enforce DB-level terminal and stop-protection predicates:
   - Never overwrite terminal rows: `AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')`.
   - Non-stop worker updates (dispatcher & normal poll): `AND status <> 'STOPPING'` (and for dispatcher launch completion: `AND status = 'STARTING'`).
   - `stop_execution` durable-intent TX MUST clear/rotate `(claimed_by_worker_id, lease_token, lease_expires_at)` inside `SELECT ... FOR UPDATE` to fence out any in-flight reconciler or dispatcher immediately!
2. **CRITICAL (`§11.1` Missing `launch_provenance` Column):** Migration `0023` MUST add `launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN'` with `CONSTRAINT ck_noca_executions_launch_provenance CHECK (launch_provenance IN ('UNKNOWN', 'CLAIMED_NOT_LAUNCHED', 'LAUNCH_ATTEMPTED', 'LAUNCH_CONFIRMED'))` so `NULL` `launch_attempted_at` is never overloaded to mean "proven unlaunched".
3. **IMPORTANT (`§11.1` Terminal `queued_query` Invariant):** Add a PostgreSQL `CHECK` constraint on `orbi_app.noca_executions` — `CONSTRAINT ck_noca_executions_terminal_no_queued_query CHECK (status NOT IN ('COMPLETED', 'FAILED', 'STOPPED') OR queued_query IS NULL)` — so the database itself enforces §6.4 / §9.1's guarantee that terminal executions NEVER retain `queued_query`! *(Backward compatible with Migration `0022` because all existing rows have `queued_query IS NULL`!)*
4. **IMPORTANT (Server-Time-Only Clock Invariant):** Explicitly mandate PostgreSQL server time (`clock_timestamp()` / `now()`) for ALL lease expiry, `launch_attempted_at`, visibility-grace elapsed checks, `next_reconcile_after`, `completed_at`, and grant expiry checks—never mixing Python `datetime.now(timezone.utc)` with PostgreSQL `TIMESTAMPTZ`.
5. **IMPORTANT (`§12.7` Dispatcher Batch Loop on Contention):** When two dispatchers race on two `QUEUED` rows for the same `desktop_target_id` and Dispatcher 2 hits `UniqueViolation` (`NocaDesktopTargetBusyError`), `NocaQueueDispatcher.dispatch_once()` MUST catch the conflict, roll back, add the conflicted `execution_id` (or `desktop_target_id`) to the pass's exclusion list, and continue attempting eligible `QUEUED` rows on other idle desktop targets!
6. **MINOR (`§11.1` Index #4 Access-Pattern Honesty):** Clarify that `idx_noca_executions_reconcile_claimable` provides fast partial-index filtering over the tiny active row set (followed by an in-memory sort for `ORDER BY last_polled_at, created_at, execution_id`), rather than a zero-sort index scan, because leading columns `lease_expires_at` and `next_reconcile_after` use `IS NULL OR <= now()`.
7. **MINOR (`§6.4` `scrub_queued_query` Lease Coordination):** If `scrub_queued_query` runs on a `STARTING` row whose lease just expired (or on `INTERRUPTED`/`RECOVERY_REQUIRED`), it should lock the row `FOR UPDATE` and avoid racing an active unexpired lease—already noted for `STARTING`, and should also check active unexpired leases on `INTERRUPTED`/`RECOVERY_REQUIRED` before modifying.
8. **VERIFIED GOOD:**
   - `LIMIT 1 FOR UPDATE OF e SKIP LOCKED` grammar in §12.1 and §12.7 is valid PostgreSQL 16.
   - `NOT (e.execution_id = ANY(%s::uuid[]))` handles empty `[]` safely in PostgreSQL 16.
   - `pg_advisory_xact_lock(hashtextextended('orbi:noca:idemp:' || %s || ':' || %s, 0))` in §6.2 Sequence B1 is transaction-scoped, deadlock-free (acquired before any row lock), and eliminates spurious `NocaSandboxBusyError` on concurrent identical-`idempotency_key` retries.
   - `alembic/env.py` executes `0023` inside a single PostgreSQL DDL transaction (`with context.begin_transaction():`), guaranteeing atomic rollback to `0022_noca_execution_bridge` if interrupted.
   - `orbi_app.noca_consumed_grants` FKs (`ON DELETE RESTRICT`), named `CHECK` constraints, and `downgrade()` data-loss documentation are accurate.
   - **Live PostgreSQL status:** **`NOT VERIFIED`** (no live `orbi-postgres` run has occurred yet; mandatory in Stage B).

---

## 7. Crash-Recovery Analysis

- **Strong / Verified in v3:**
  - Pre-commit grant + execution insert crash (atomic single-TX rollback -> zero stranded grants).
  - Post-commit grant + execution insert crash (replaying `grant_1` rejected; fresh `grant_2` + same `idempotency_key` deduplicates cleanly).
  - Post-launch crash after NOCA accepted task (`STARTING -> adopted live state`, `queued_query=NULL`).
  - Reconciler crash mid-poll (monotonic `GREATEST(noca_revision)` / `GREATEST(last_event_seq)` + idempotent HIL upserts).
  - Container shutdown (`_noca_cancel_event.set()` -> 20ms subprocess termination -> lease release without incrementing `lookup_failure_count`).
  - Interrupted Migration `0023` (PostgreSQL transactional DDL rolls back cleanly to `0022`).
- **Broken / Incomplete in v3 (Must Fix Before Stage B):**
  1. **Crash after committing `STOP_REQUESTED`/`STOPPING` before `noca task stop` reaches NOCA** -> stranded forever (Counterexample 3).
  2. **Crash between Phase 1 `bridge.py` `update_execution_state(STOPPED)` and `update_kill_switch_state(NOCA_TASK_STOP_CONFIRMED)`** -> split-TX inconsistency (must be 1 atomic TX in `emergency_stop_execution()`).
  3. **Crash during Phase 1 `bridge.start_execution` or Phase 2 `request_execution(queue_only=False)`** -> `launch_attempted_at IS NULL` triggers unsafe Category 1(i) slot release (Counterexample 2).

---

## 8. Security and Trust-Boundary Findings

- **Verified Strong:**
  - Caller-supplied `independent_host_halt_proof` completely removed; `UnconfiguredHostHaltVerifier` prevents Tier 3 in Phase 2.
  - `_issued_by_factory` honestly downgraded from security claim to programming discipline; live PG (`users.status='ACTIVE'`, `tenant_memberships`, tenant ownership) + fail-closed OpenFGA + single-use signed grants enforced on every mutating service call.
  - HKDF-SHA256 domain separation cleanly isolates NOCA grant keys from raw `approval_hmac_secret` (ADR-004).
  - `extract_secrets_from_settings()` masks new grant secrets; `_EXCLUDED_CONTENT_KEYS` excludes prompt/HIL/grant-signature fields from operational logs.
  - Zero-subprocess Phase 2 enforcement (`noca_allow_live_execution=False` + `SubprocessNocaTransport.allow_live_execution=False`) is airtight against accidental desktop launches.
- **Remaining Security Gaps to Close in v4:**
  1. **Grant Issuance Authority Boundary (Audit D):** Explicitly specify that `NocaGovernanceGrantIssuer.issue_grant(...)` validates caller authorization (live PG + fail-closed OpenFGA) and emits a MOD-15 `noca.authz.grant_issued` audit event—never blindly signing arbitrary `(tenant_id, user_id, action, resource_id)` tuples—and keep derived key bytes private.
  2. **Read-Only Grant-Free Recovery Endpoint (Audit D):** Add `get_execution_by_idempotency_key(ctx, idempotency_key)` (Plane 1, PG + OpenFGA `tenant#member`, tenant-scoped) so post-commit crash recovery does not require minting an unnecessary grant.
  3. **`NocaExecutionRecord` vs. Public Summary DTO Separation:** Explicitly specify that `NocaApplicationService` returns a redacted `NocaExecutionSummary` DTO (never containing `queued_query`) so prompt text cannot leak through service responses or logs.

---

## 9. Unresolved Assumptions

1. **No Cross-Sandbox Target-Host Lock in Phase 2:** Because NOCA only locks per sandbox (`flock(runner.lock)`), absolute physical-desktop mutual exclusion under arbitrary multi-minute OS process freezes (Counterexample 1) requires a target-side fencing lock (Phase 3+ `MOD-14` Windows Companion lease). Phase 2 bounds—but cannot mathematically eliminate—that post-check/pre-`Popen` window.
2. **NOCA v0.0.2 Startup Visibility Lag Under Extreme Starvation:** Default `45.0s` grace exceeds `nativeWaitStarted = 30s`, but severely starved hosts (>45s before SQLite `CREATE`) require operator tuning of `noca_launch_visibility_grace_seconds` (up to `300s`).
3. **Permanent Sandbox Destruction Break-Glass:** Acceptable to defer to Phase 3 ONLY if explicitly recorded as a mandatory blocking prerequisite before `noca_allow_live_execution=True` is enabled.
4. **Live Infrastructure Unverified Until Stage B:** Both `orbi-postgres` (`127.0.0.1:54329`) and `orbi-openfga` (`127.0.0.1:8080`) remain stopped during Stage A; all PostgreSQL DDL, index, and concurrency proofs are **`NOT VERIFIED`** until executed live in Stage B.
5. **Phase 0 Live WSL2/OpenShell Gates:** Remain `UNVERIFIED` per ADR-015 and strictly deferred to Phase 3+ live enablement.

---

## 10. Exact Changes Required Before Approval (Prioritized Remediation List for Revised v4)

### Priority 0 — Mandatory Blockers (Must Be Resolved Before Stage B Approval)

1. **Fix Launch Provenance Ambiguity (Audit B / Counterexample 2):**
   - Add `launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN'` (`CHECK (launch_provenance IN ('UNKNOWN', 'CLAIMED_NOT_LAUNCHED', 'LAUNCH_ATTEMPTED', 'LAUNCH_CONFIRMED'))`) to Migration `0023` (`orbi_app.noca_executions`).
   - Set `'CLAIMED_NOT_LAUNCHED'` atomically in `claim_next_queued_for_dispatch` AND in `request_execution(queue_only=False)` (which MUST also follow the `mark_launch_attempted` stamp before calling `start_new_task`, and hold a worker lease!).
   - Restrict Category 1(i) fast-path absence release **strictly** to `launch_provenance == 'CLAIMED_NOT_LAUNCHED'`. Route `'UNKNOWN'` (historical/Phase 1 rows) through full Category 1(ii) grace window (anchored to `COALESCE(launch_attempted_at, updated_at, created_at)`) + `list_tasks` corroboration.
2. **Make Durable `STOP_REQUESTED` / `STOPPING` Self-Recovering Across Crashes (Audit E / Counterexample 3):**
   - Authorize Plane 2 `NocaReconciliationWorker` (even when `noca_enabled=False`!) to actively resume `status == 'STOPPING'` / `kill_switch_state == 'STOP_REQUESTED'` executions by invoking `stop_task` + independent `get_task_status` confirmation with bounded exponential backoff on NOCA unavailability—strictly keeping `start_new_task`, `resume_task`, `pause_task`, `respond_*`, and `QUEUED` promotion forbidden!
   - Define `NocaExecutionBridge.emergency_stop_execution()` explicitly with **one atomic PostgreSQL transaction** committing `(status='STOPPED', kill_switch_state='NOCA_TASK_STOP_CONFIRMED', kill_switch_evidence, queued_query=NULL, completed_at=clock_timestamp())` (closing Phase 1 `bridge.py:771-789`'s split-TX crash window).
3. **Close the Concurrent Reconciler `STOPPING -> RUNNING` Overwrite Race (SQL Race / Counterexample 4):**
   - In `stop_execution`'s durable-intent TX (`SELECT ... FOR UPDATE`), atomically clear/invalidate `(claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL)` when transitioning to `STOPPING`, immediately fencing out any in-flight dispatcher or reconciler.
   - Strengthen §12.5 `update_execution_state` SQL with explicit DB-level transition guards (`AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')`, plus `AND status <> 'STOPPING'` for non-stop updates and `AND status = 'STARTING'` for dispatcher launch transitions).

### Priority 1 — High-Priority Contract Clarifications (Required for Implementation Readiness)

4. **Align Emergency-Stop Telemetry, Timeouts & Transport Contract (Audit C / Counterexample 5):**
   - Replace misleading `noca_emergency_stop_available=True` with honest `noca_emergency_stop_api_enabled=True` AND `noca_emergency_stop_transport_live=False` (in Phase 2).
   - Add dedicated `noca_stop_command_timeout_seconds = 65.0` (matching `protocol.py:786`) and specify heartbeat-sustained lease handling (`lease_ttl_seconds = 60s` renewed every `20s` while `stop_task` runs up to `65s`, aborting immediately via `op_cancel_event` if renewal fails—rather than clamping `stop_task` to `30s`!).
   - Define `SubprocessNocaTransport(..., allow_live_execution=False, allow_emergency_control=False)` explicitly (BOTH hard-locked `False` in Phase 2, with the exact read/stop command allowlist documented for Phase 3+).
5. **Tighten External Launch-Race Honesty & Pre-`Popen` Check (Audit A / Counterexample 1):**
   - Correct §5.2 wording to state honestly that external duplicate-launch prevention is deterministic within a single sandbox (via NOCA `flock`/`UNIQUE`) and best-effort/probabilistic across two sandboxes sharing one desktop target after a multi-minute OS pause exceeding the 45s grace window.
   - Pass monotonic lease deadline into `SubprocessNocaTransport.execute()` checked immediately before `subprocess.Popen`.
6. **Tighten Grant Issuance Boundary & Grant-Free Recovery (Audit D):**
   - Require `NocaGovernanceGrantIssuer.issue_grant(...)` to enforce live PG + OpenFGA authorization and write a MOD-15 `noca.authz.grant_issued` audit event.
   - Add read-only `NocaApplicationService.get_execution_by_idempotency_key(ctx, idempotency_key)` (Plane 1, `tenant#member`, zero grant consumed).
7. **Complete `RECOVERY_REQUIRED` Operational Discovery & Phase 3 Break-Glass Gate (Audit F):**
   - Add `status` filter to `list_executions`, add `noca_recovery_required_count` to status/readiness reports, add periodic `WARNING` logging, document the operator pre-release evidence checklist, and formally mark operator-attested break-glass release as a mandatory Phase 3 pre-live gate.

### Priority 2 — Schema & Hygiene Tightening

8. **Migration `0023` Polish:**
   - Add `ck_noca_executions_terminal_no_queued_query` (`status NOT IN ('COMPLETED', 'FAILED', 'STOPPED') OR queued_query IS NULL`).
   - State the PostgreSQL server-time-only clock policy (`now()`/`clock_timestamp()`, never Python `datetime.now()` for leases/grace/grants).
   - Document `NocaQueueDispatcher.dispatch_once()` continuing past a `NocaDesktopTargetBusyError` conflict to serve idle targets in the same pass, and separate internal `NocaExecutionRecord` from redacted `NocaExecutionSummary` DTOs.

---

## 11. Final Approval Recommendation

**`NOT APPROVED FOR STAGE B`**

Stage B MUST remain blocked until the three P0 blockers and four P1 contract defects in Section 10 are resolved in a **Revised v4** design and re-approved by the human reviewer.
