# Orbi × NVIDIA NOCA — Phase 2: Orbi Integration Layer Design (Stage A — Revised v7.2)

- **Document Status:** Consolidated Stage A Implementation Handoff Baseline — **Revised v7.2** *(M0 Documentation Verified; Stage B / M1 Not Started; No Runtime Code, Migrations, DB Operations, or Live NOCA Subprocesses Executed)*
- **Verified Baseline:** Branch `feature/noca`, HEAD `2bc2e3c9f9e692c3bb0666a0b5b58213e204cb66` (Phase 1), parent `7f02a6d3ecb27a1781eb755ab1ebcc4ac520db10` (Phase 0), `main` untouched at `4a7b34d0ff8bb7116dbe500a2028ad4b71d3dd0d`
- **Governing Contracts:** [ADR-015](file:///f:/Projects/Orbi/docs/04-adr/ADR-015-noca-execution-bridge-and-hil-intelligence.md), [noca-phase0-pin.json](file:///f:/Projects/Orbi/docs/05-milestones/noca-phase0-pin.json), Phase 0 fixtures (`tests/fixtures/noca_phase0/p0_01`–`p0_07`), Migration [0022_noca_execution_bridge.py](file:///f:/Projects/Orbi/alembic/versions/0022_noca_execution_bridge.py), Prior v3 Audit [phase-2-v3-independent-audit.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-v3-independent-audit.md)
- **Strict Scope Boundary:** Standalone consolidated v7.2 design specification only. Live new-task execution remains hard-disabled in Phase 2 (`noca_enabled=False`, `noca_allow_live_execution=False`, `SubprocessNocaTransport.allow_live_execution=False`). Zero modifications to `MOD-01`, `MOD-14`, `MOD-09`/`model.fga`, `docker-compose.yml`, Phase 0 fixtures, or Migration `0022`; zero autonomous approvals/denials; zero break-glass force-close in Phase 2.

---

## Revision History (v1 → v7.2)

| Version | Key Architectural Changes |
| :--- | :--- |
| **v1–v5** | Established three-plane separation, `OrbiRuntimeContainer` DI, single-use PostgreSQL `noca_consumed_grants`, HKDF-SHA256 key derivation, `pg_advisory_xact_lock`, non-null `launch_provenance`, immutable `visibility_grace_anchor_at`, unconditional Plane 2 stop recovery, opt-in stop-only transport + startup drain gate, disposable PostgreSQL round-trip testing, symmetric idempotency CHECK, honest queued cancellation, uniform active-lease scrub rejection, terminal stop idempotency, and `ck_noca_executions_provenance_timestamp_consistency`. |
| **v6** | Introduced immutable `orbi_app.noca_observations`, evidence-checked stop-completion transactions (`TX-STOP-2-*`), `NocaStopRecoverySupervisor`, centralized closed-grammar `validate_emergency_control_argv`, and crash-honest 5-event grant audit lifecycle (`grant_authorized` → `grant_signed` → `grant_consumed`/`grant_rejected`). |
| **v7** | Eliminated generic `NON_STOP_WORKER` terminal bypasses, separated external `captured_at` from DB `ingested_at` with SHA-256 response digests and `list_complete`, locked `TX-STOP-2-NEVER-LAUNCHED` strictly to `DEFENSIVE_ABSENCE`, hardened `trg_noca_observations_guard` and introduced `consume_noca_observation(...)`, corrected 3-stage cancellation/reaping/thread-join latency against `transport.py:120-163`, and reconciled `ck_noca_executions_stopping_has_op_id` with Step 1b legacy backfill. |
| **v7.1** | Closed `DISPATCHER_START -> FAILED` bypass (`CLAIMED_NOT_LAUNCHED AND launch_attempted_at IS NULL`), removed `launch_provenance` and `noca_reported_state` from generic §12.5, introduced `§12.9g` (`TX-OBSERVE-ACTIVE-STATE`), replaced commented privileges with executable Migration `0023` DDL + startup verification, hardened `SECURITY DEFINER` `search_path = pg_catalog, orbi_app`, separated trigger structural invariants from function contextual checks, completed full SQL for `§12.9a–g`, tightened kind-specific metadata NULL checks, removed `IF NOT EXISTS`, prohibited automatic production downgrade, and clarified emergency-control states & `to_thread` completion handles. |
| **v7.2 (Current — Consolidated M0 Baseline)** | Incorporates all **F-01–F-05** and **B-1–B-4** resolutions with complete executable SQL, Psycopg v3 transaction ownership, Role ACL Matrix, failure semantics, and PG 14–17 tests using the canonical finding IDs: **(F-01 — Bounded Lease Fencing)** formalizes bounded timeouts, worker/token/`version` fencing across `§12.1`–`§12.10` (keeping `version` unchanged in `§12.3` `renew_reconciliation_lease` to prevent self-fencing), uncertain-outcome handling, and strict prohibition on replacement assignment on uncertainty, plus full Psycopg v3 `with conn.transaction():` ownership (`§12.0`); **(F-02 — PostgreSQL Least-Privilege Audit & B-2)** delivers the complete Role ACL Matrix (§11.6), `PUBLIC` grant revocation, `WITH GRANT OPTION` (`is_grantable`) prohibition, column ACL (`has_any_column_privilege` + `attacl`) checks, table-linked sequence ACL (`pg_depend` + `has_sequence_privilege`) checks, function ownership/security & hardened `proconfig` validator (exact `regprocedure` OID, explicitly aliased `unnest(...) AS cfg(setting)`, closed exact-identifier regex `\Asearch_path=[ \t]*(?:pg_catalog|"pg_catalog")[ \t]*,[ \t]*(?:orbi_app|"orbi_app")[ \t]*\Z`), and continuous **30-second privilege-drift verification**; **(F-03 — `STOPPING` / `STOP_REQUESTED` Guard)** adds general table CHECK `ck_noca_executions_stopping_has_kill_switch` (`status <> 'STOPPING' OR kill_switch_state <> 'NONE'`) separately from the stricter locked-transition predicate `kill_switch_state = 'STOP_REQUESTED'` enforced on `STOPPING` rows in `§12.9b–d` and `§12.9g` (plus non-`NONE` in `§12.5 STOP_WORKER` and `§12.9a`); **(F-04 — Fail-Closed DDL & Migration Drift)** mandates strict `CREATE FUNCTION` (no `OR REPLACE`), zero DDL `IF NOT EXISTS`, and comprehensive Step 0 baseline/drift preflight checks; **(F-05 — Legacy Marker & Trusted-Owner Boundary)** enforces strict backfill-before-trigger ordering (Step 1 → Step 1b → Step 1c `trg_noca_executions_legacy_marker_guard` on immutable `is_legacy_0022_backfill`) and explicitly documents the trusted-owner boundary (never claiming trigger protection against the table owner `orbi_migrator` or superusers); **(B-3 / B-4)** specifies the ephemeral PG 14–17 test matrix without modifying `docker-compose.yml` and locks Phase 2 OpenFGA checks onto existing `MOD-09` `model.fga` relations without modifying `MOD-09`/`model.fga`. |

---

## 1. Provisional Operational Decisions & Mandatory Qualifications

| Decision | Default | Range | Mandatory Qualification |
| :--- | :---: | :---: | :--- |
| **NOCA visibility grace** (`noca_launch_visibility_grace_seconds`) | **45.0 s** | `30.0` – `300.0` s | Exceeds NOCA v0.0.2's 30s `nativeWaitStarted` timeout. **Elapsed time alone NEVER proves non-launch.** Immutable anchor is `COALESCE(launch_attempted_at, visibility_grace_anchor_at)`. Slot release requires a fresh, unconsumed `CORROBORATED_ABSENCE` observation whose external `captured_at` is **at or after** `anchor + grace` (except `CLAIMED_NOT_LAUNCHED` with `launch_attempted_at IS NULL`, which requires `DEFENSIVE_ABSENCE`). |
| **Observation freshness window** (`noca_observation_ttl_seconds`) | **60.0 s** | `15.0` – `120.0` s | Every row in `orbi_app.noca_observations` records external `captured_at` separately from DB-generated `ingested_at`, enforces `expires_at <= LEAST(captured_at, ingested_at) + INTERVAL '120 seconds'`, and is consumed atomically via `orbi_app.consume_noca_observation(...)` in the exact transaction it authorizes. |
| **Queued-query retention** (`noca_queued_query_max_retention_hours`) | **24 h** | `1` – `168` h | Excluded from logs, MOD-15 audits, and `NocaExecutionSummary`. Cleared (`NULL`) strictly on evidence-backed launch confirmation (§12.9g), confirmed terminal state (`ck_noca_executions_terminal_no_queued_query`), or uniform lease-safe `scrub_queued_query` (§12.10). |
| **Bounded command & lease timeouts (F-01)** | Stop `65.0 s`, Lease `60.0 s`, Heartbeat `20.0 s`, Reconcile CLI `15.0 s` | Stop `30–180s`, Lease `30–120s`, Heartbeat `<= lease/3` | Matches Phase 1 [protocol.py:786](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py#L786); sustained by `_NocaLeaseHeartbeat` renewing the `60s` lease every `20s` via `§12.3` (without incrementing `version`). Uncertain outcomes NEVER release slots or permit replacement assignment. |
| **Worker shutdown join bound (F-01)** (`noca_stop_recovery_shutdown_join_timeout_seconds`) | **10.0 s** | `5.0` – `30.0` s | Exceeds `SubprocessNocaTransport._terminate_process()` worst-case reap + pipe-drain latency (`~8.0s` in [transport.py:120-163](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py#L120-L163)); prevents shutdown hang on unresponsive OS threads while permanently fencing orphaned generations. |
| **Emergency stop-only transport** (`noca_emergency_control_enabled`) | **`False`** *(opt-in)* | `bool` | Separately governed stop/observation transport protected by closed-grammar `validate_emergency_control_argv` (§4.2). Distinct from `noca_emergency_stop_api_enabled` (§4.3). When `False`, startup drain gate fails closed if any active/`STOPPING` row exists. |
| **Least-privilege DB audit & 30s drift check (F-02)** (`noca_enforce_least_privilege_db_role`, `noca_privilege_audit_interval_seconds`) | **`True`**, **`30.0 s`** | `10.0` – `60.0` s | When `True`, `OrbiRuntimeContainer.start()` fails closed AND runs a **30-second periodic privilege-drift audit** verifying `PUBLIC` grants, `WITH GRANT OPTION`, column ACLs, table-linked sequence ACLs, function ownership/security, `proconfig`, and trigger state (§11.5). |
| **Stage B database verification (B-3)** | **Disposable PG 14–17 test DBs** | Mandatory in Stage B | Destructive migration round-trip, drift, privilege, and concurrency tests run exclusively on ephemeral DBs (`orbi_noca_p2_test_<uuid8>`) against local PG 16 (`orbi-postgres`) plus ephemeral `postgres:14/15/16/17-alpine` test containers / CI matrix, leaving [docker-compose.yml](file:///f:/Projects/Orbi/docker-compose.yml) unchanged (§14.1, §14.4). |

---

## 2. Verified Repository Reality & Component Boundaries

Verified directly on branch `feature/noca` at `2bc2e3c9f9e692c3bb0666a0b5b58213e204cb66`:

- **Container & Shared Pools ([container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py), [pool.py](file:///f:/Projects/Orbi/src/orbi/db/pool.py)):** `DatabasePools._app_pool` opens psycopg v3 connections with `autocommit=False`, `row_factory=dict_row`, and `options="-c search_path=orbi_app,public"`. Shared `AuthorizationService` (MOD-09) and `AuditService` (MOD-15, supporting same-TX `conn=` via `record_event`). `_reconcile_loop()` depends on `enable_background_workers`; Plane 2's `NocaStopRecoverySupervisor` starts independently and unconditionally.
- **Alembic ([alembic/env.py](file:///f:/Projects/Orbi/alembic/env.py)), Append-Only Precedent ([0001_foundation_and_audit.py](file:///f:/Projects/Orbi/alembic/versions/0001_foundation_and_audit.py)) & Migration `0022` ([0022_noca_execution_bridge.py](file:///f:/Projects/Orbi/alembic/versions/0022_noca_execution_bridge.py)):** Single PostgreSQL DDL transaction tracked in `orbi_app.alembic_version`; head is `0022_noca_execution_bridge` (**100% unmodified**). Existing migrations `0001`–`0022` contain **zero** `SECURITY DEFINER` functions (only 3 `SECURITY INVOKER` trigger functions). Migration `0022` permitted `status = 'STOPPING'` with `kill_switch_state = 'NONE'`, which Migration `0023` Step 1b normalizes and locks via F-03 & F-05.
- **OpenFGA Model ([model.fga](file:///f:/Projects/Orbi/src/orbi/modules/mod09_authz/model.fga) — B-4):** Defines `user`, `platform`, `tenant` (`admin`/`member`), `instance` (`operator`/`member_user`), `agent`, `tool`, `skill`, `resource`, `memory_unit`, `interaction_request`, `approval_request`, `responsibility`, `automation` — with **zero `noca_*` types**. Phase 2 leaves `MOD-09` and `model.fga` strictly untouched and maps NOCA checks onto existing `tenant` and `instance` relations (§8.1).
- **Transport Termination Code ([transport.py:120-163](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py#L120-L163)):** `SubprocessNocaTransport.execute()` polls `cancel_event` every `0.02s`, then runs `_terminate_process(proc)` (`proc.terminate()` + `proc.wait(timeout=2.0)` -> fallback `proc.kill()` + `proc.wait(timeout=2.0)`), followed by `out_thread.join(timeout=2.0)` and `err_thread.join(timeout=2.0)`.
- **Phase 1 CLI Shapes ([protocol.py:510-850](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py#L510-L850)):** Preserved 100% backward compatible. `start_new_task(...)` returns plain text `"Started harness task {tid} in sandbox {target}"`; therefore, evidence-backed launch confirmation follows `start_new_task(...)` with `get_task_status(...)` producing a `TASK_STATUS` observation consumed via `§12.9g` (or `§12.9e` if already terminal).
- **Strictly Untouched Files & Modules:** `MOD-14`, `MOD-01`, `MOD-03`, `MOD-04`, `MOD-08`, `MOD-09` (including `model.fga`), `MOD-10`, `MOD-13`, `MOD-18`, `docker-compose.yml`, Phase 0 fixtures, Migration `0022`.

---

## 3. Three-Plane Architecture & Supervised Recovery Cancellation Lifecycle (F-01)

1. **Plane 1 — Management Plane (Always Initialized):** Target/sandbox registration and read-only execution/HIL/kill-switch/idempotency queries. Zero CLI calls.
2. **Plane 2 — Emergency Control & Supervised Stop-Recovery Plane (ALWAYS Initialized & ALWAYS Supervised):** Owns `stop_execution`, 3-tier verification, `scrub_queued_query`, the **30-second periodic least-privilege drift verifier (F-02)**, and `NocaStopRecoverySupervisor` + `NocaEmergencyStopRecoveryWorker` (handling ONLY `status = 'STOPPING'`). Starts unconditionally regardless of `enable_background_workers`, `noca_reconcile_enabled`, or `noca_enabled`. Startup fails closed (`RuntimeError`) if supervisor fails to start, if any active/`STOPPING` row exists while `noca_emergency_stop_transport_live` is `False`, or if least-privilege DB audit fails when `noca_enforce_least_privilege_db_role=True` (§11.5).
3. **Plane 3 — Execution Plane (Strictly Gated by `settings.noca_enabled=True`):** `request_execution`, `NocaQueueDispatcher`, `pause_execution`, `respond_to_hil_request`, `reconcile_execution(probe_resume=True)`. Halts new dispatch/reconcile mutations immediately if the 30-second F-02 drift audit flags `noca_db_least_privilege_verified = False`.

### 3.1 `NocaStopRecoverySupervisor` State Machine & Dynamic Readiness

| State | Meaning | Readiness Impact (`check_readiness()`) |
| :--- | :--- | :--- |
| **`STARTING`** | `_lifecycle_lock` held; spawning initial supervisor & worker generation. | `noca_stop_recovery_worker_running = False`; `ready = False`. |
| **`HEALTHY`** | Outer supervisor AND current worker `asyncio.Task` alive (`not done()`), `consecutive_failures == 0`, zero orphaned unresponsive threads (`len(_orphaned_thread_futures) == 0`). | `noca_stop_recovery_worker_running = True`. |
| **`DEGRADED`** | Worker task crashed/exited unexpectedly (in bounded restart backoff `1s, 2s, 4s, 8s, 16s`, cap `30s`, `max_restarts = 5`), OR last tick errored, OR a cancelled prior generation's thread future is still draining. | `noca_stop_recovery_worker_running = False` while task dead/restarting; `degraded_components: ["noca_stop_recovery"]`; `ready = False` if any `STOPPING` row exists. |
| **`FAILED`** | Restart budget exhausted (`> max_restarts`) OR unrecoverable supervisor failure OR unresponsive thread detected past join bound during restart. | `noca_stop_recovery_worker_running = False`; **`ready = False` unconditionally** (NEVER false healthy). |
| **`STOPPING`** | Graceful `container.stop()` in progress (signaling `generation_cancel_event`, awaiting retained completion handle up to `10.0s`). | `noca_stop_recovery_worker_running = False`; `ready = False`. |
| **`STOPPED`** / **`STOPPED_UNCLEAN`** | `STOPPED`: all worker tasks & thread completion handles cleanly exited and reaped. `STOPPED_UNCLEAN`: shutdown join bound (`10.0s`) expired with an unresponsive OS thread (logged + audited; orphaned handle retained in `_orphaned_thread_futures`; generation permanently fenced). | `noca_stop_recovery_worker_running = False`; `ready = False`. |

### 3.2 Exact Cancellation, Process-Reaping & Thread-Completion Semantics (F-01)

> **Critical Concurrency Reality:**
> 1. Cancelling an `asyncio.Task` (`task.cancel()`) **DOES NOT** interrupt a synchronous blocking function executing inside `asyncio.to_thread(...)` or terminate its child OS subprocess.
> 2. Calling `asyncio.wait_for(asyncio.shield(worker_thread_future), timeout=10.0)` **DOES NOT terminate or interrupt the underlying OS/Python thread.** `asyncio.shield(...)` only prevents `wait_for` from cancelling the `Future` wrapper while allowing the supervisor coroutine to stop waiting after `10.0s`. Actual subprocess termination is driven cooperatively via `generation_cancel_event` and `SubprocessNocaTransport._terminate_process()`.

- **Supervisor Completion-Handle Ownership:** Whenever a worker generation dispatches a blocking recovery tick via `asyncio.to_thread(...)`, the supervisor MUST store a strong reference to the active completion handle (`_ActiveGenerationHandle(generation_id, worker_id, generation_cancel_event, worker_thread_future, started_monotonic)`). On crash-restart or `container.stop()` (serialized under `_lifecycle_lock`), the supervisor:
  1. Sets `handle.generation_cancel_event.set()` (permanently—never cleared).
  2. Cancels the worker `asyncio.Task`.
  3. Awaits `asyncio.wait_for(asyncio.shield(handle.worker_thread_future), timeout=10.0)` so the supervisor observes true thread exit within the `10.0s` bound (and retains `handle.worker_thread_future` in `_orphaned_thread_futures` with a done-callback if `TimeoutError` fires).

| Phase | Actual Mechanism (Verified Against [transport.py:120-163](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py#L120-L163)) | Real Latency Bound |
| :--- | :--- | :---: |
| **1. Cancellation-Request Latency** | Supervisor sets per-generation `generation_cancel_event.set()`. `SubprocessNocaTransport.execute()` checks `cancel_event.is_set()` on each poll tick (`poll_interval_seconds = 0.02s`), and `_NocaLeaseHeartbeat` wakes immediately on its event wait. | **`~20 ms`** *(request detection only—NOT process exit)* |
| **2. Process Termination, Escalation & Reaping Latency** | Inside `SubprocessNocaTransport._terminate_process(proc)`:<br>1. `proc.terminate()` + `proc.wait(timeout=2.0)` (up to `2.0s`).<br>2. If alive after `2.0s`, `proc.kill()` + `proc.wait(timeout=2.0)` (up to `2.0s`), reaping exit status (`proc.poll() is not None`).<br>3. `out_thread.join(timeout=2.0)` + `err_thread.join(timeout=2.0)` (up to `4.0s`).<br>Raises `NocaCancelledError`; worker thread's `finally` stops `_NocaLeaseHeartbeat` and releases lease via `§12.6`. | **Up to `~8.0 s`** (`0.02s + 2.0s + 2.0s + 4.0s`) |
| **3. Bounded Supervisor Await on Thread Completion Handle** | Supervisor awaits `asyncio.wait_for(asyncio.shield(handle.worker_thread_future), timeout=10.0)` (`noca_stop_recovery_shutdown_join_timeout_seconds = 10.0s > 8.0s`). On timeout, stops waiting while retaining handle in `_orphaned_thread_futures`. | **Up to `10.0 s`** *(bounded await; does NOT kill stuck OS thread)* |

- **Uncertain-Outcome & Permanent Late-Write Fencing (F-01):**
  1. Supervisor records timed-out `handle` in `_orphaned_thread_futures`, emits `ERROR` log (`noca.stop_recovery.unresponsive_thread`) + MOD-15 audit (`noca.stop_recovery.unresponsive_shutdown`).
  2. On shutdown: sets `state = STOPPED_UNCLEAN`, closes `DatabasePools`. On runtime crash/restart: transitions to `DEGRADED` (or `FAILED` if restart budget exhausted) and spawns next generation with a brand-new `worker_id` and `generation_cancel_event`.
  3. **No Replacement Assignment on Uncertainty:** An execution whose worker hit an uncertain outcome (timeout, lost heartbeat, transport drop, or unresponsive thread) stays in its active non-terminal state (`STARTING`/`INTERRUPTED`/`STOPPING`), holding its PostgreSQL sandbox and desktop-target partial unique slots (`uq_noca_executions_one_active_per_sandbox`, `uq_noca_executions_one_active_per_desktop_target`). Orbi **NEVER** assigns a replacement execution on that sandbox or desktop target, and **NEVER** allows another worker to reclaim the row until the prior lease expires (`lease_expires_at <= pg_catalog.clock_timestamp()`) or `TX-STOP-1` explicitly fences it with a new `lease_token` and incremented `version`.
  4. **Permanent Fencing:** Old `generation_cancel_event` stays permanently set; old `_NocaLeaseHeartbeat` stops immediately; every SQL write (`§12.3`–`§12.6`, `§12.9a–g`) requires `(claimed_by_worker_id = old_worker_id, lease_token = old_tok, lease_expires_at > pg_catalog.clock_timestamp())` (plus `version = expected_version` on state/evidence writes). Any late write from an unblocked orphaned thread affects **0 rows** (`NocaStaleLeaseError`) and can NEVER overwrite newer execution state.

---

## 4. Emergency-Stop Transport, Closed `argv` Grammar & Emergency Control Semantics

### 4.1 Hybrid Transport & Startup Drain Gate (Preserved)
- `ORBI_NOCA_EMERGENCY_CONTROL_ENABLED` (default `False`) governs `SubprocessNocaTransport.allow_emergency_control` while `allow_live_execution` remains hard-locked `False` in Phase 2 (`ValueError` if `noca_allow_live_execution=True`). Startup fails closed (`RuntimeError`) if any active/`STOPPING` row exists while `noca_emergency_stop_transport_live = False` until drained to 0 active rows or enabled.

### 4.2 Centralized Closed-Grammar Validator (`validate_emergency_control_argv`, Preserved)
Enforced unconditionally inside `SubprocessNocaTransport.execute()` before `subprocess.Popen(..., shell=False)` whenever `allow_live_execution=False` and `allow_emergency_control=True`. Rejects NUL/CR/LF/whitespace/shell metacharacters, `--flag=value`, unknown/duplicate flags, extra positionals, missing required flags, leading `-` identifiers, and any command outside the exact 8 closed shapes:
1. `<cli> task stop <sandbox> --task-id <task_id>` (6 tokens)
2. `<cli> task status <sandbox> --task-id <task_id>` (6 tokens)
3. `<cli> task result <sandbox> --task-id <task_id>` (6 tokens)
4. `<cli> task list <sandbox>` (4 tokens)
5. `<cli> task events <sandbox> --task-id <task_id> [--after <0..2^31-1>] [--limit <1..1000>]` (6/8/10 tokens)
6. `<cli> task feedback list <sandbox> --task-id <task_id>` (7 tokens)
7. `<cli> task feedback show <sandbox> --task-id <task_id> --request-id <req_id>` (9 tokens)
8. `<cli> vm services status <vm_name> -o json` (7 tokens)
- Regexes: `<sandbox>` `^[a-z0-9](?:[-a-z0-9]{0,17}[a-z0-9])?$`; `<task_id>`/`<req_id>` `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`; `<vm_name>` `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.

### 4.3 Explicit Distinction Between Emergency-Control States

| Concept | Signal / State | What It Guarantees | What It Explicitly Does **NOT** Imply |
| :--- | :--- | :--- | :--- |
| **1. Emergency Stop API Available** | `noca_emergency_stop_api_enabled = True` | Plane 2 `stop_execution` API and durable PostgreSQL `TX-STOP-1` (`STOPPING`/`STOP_REQUESTED`) path are wired and callable. | Does **NOT** imply emergency transport is enabled/live, does **NOT** imply NOCA is reachable, and **NEVER** implies a stop has succeeded. |
| **2. Emergency Transport Enabled / Live** | `noca_emergency_control_enabled = True` (or injected test transport) -> `noca_emergency_stop_transport_live = True` | `SubprocessNocaTransport` is authorized to execute the 8 closed-grammar stop/observation CLI commands. | Does **NOT** allow `task start`/`respond`/`pause`; does **NOT** guarantee a specific execution has been stopped. |
| **3. Stop Request Accepted** | `TX-STOP-1` committed -> `status = 'STOPPING'`, `kill_switch_state = 'STOP_REQUESTED'`, `active_stop_operation_id` non-NULL | Durable stop intent recorded in PostgreSQL, prior worker leases invalidated, Plane 2 recovery worker will drive convergence; sandbox & target slots remain **HELD**. | Does **NOT** prove NOCA stopped the task or released the desktop. |
| **4. Stop Confirmed** | `TX-STOP-2-POSITIVE-STOP` (§12.9a) committed -> `status = 'STOPPED'`, `kill_switch_state = 'NOCA_TASK_STOP_CONFIRMED'` | Backed by an atomically consumed `TASK_STATUS('stopped')` observation (`noca_stop_confirmed = true`). *(Distinct from `NOT_LAUNCHED_CONFIRMED_ABSENT` / `NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE` in §12.9b/c, where `kill_switch_state` stays `STOP_REQUESTED` and `noca_stop_confirmed = false`.)* | Does **NOT** claim Tier 2 (`CONTROLLER_ACTIVITY_DRAINED`) or Tier 3 (`DESKTOP_INPUT_HALT_VERIFIED`) without separate evidence. |

---

## 5. External-Observation Trust Boundary, Evidence Ledger & Trusted-Owner Boundary

### 5.1 Four-Part Trust Boundary Specification

> **Explicit Non-Overclaiming Principle:** NOCA v0.0.2 CLI stdout is **unsigned**. PostgreSQL **cannot** contact NOCA CLI, cryptographically authenticate unsigned NOCA stdout, or independently verify external producer `captured_at` timestamps or remote sandbox memory. Trust in external observation capture rests on the in-process `NocaProtocolClient`, `SubprocessNocaTransport` (`validate_emergency_control_argv`), and host `noca` binary integrity. PostgreSQL enforces **ingestion constraints, schema-enforced metadata validity, immutability for non-owner runtime roles, freshness/skew bounds, identity & version correlation, grace-window comparison, and single-use function-mediated atomic consumption**.

#### A. External Observation Capture (Trusted Producer = `NocaProtocolClient`)
- **Authoritative Producer & Transport:** Only `NocaProtocolClient` parsing a live `NocaCommandTransport` response produces an internal `VerifiedNocaObservation` dataclass (never exposed as an external API/service DTO). `SubprocessNocaTransport` tags `transport_source = 'SUBPROCESS_NOCA_CLI'`; `FakeNocaTransport` tags `'INJECTED_TEST_TRANSPORT'` (rejected in production where `required_transport_source = 'SUBPROCESS_NOCA_CLI'`).
- **Task & Sandbox Binding:** `NocaProtocolClient` runs the validated CLI command against the exact `sandbox.sandbox_name` and `execution.noca_task_id`. On `TASK_STATUS`, the parser enforces `parsed.task_id == execution.noca_task_id` (mismatch raises `NocaProtocolError`; zero observation created).
- **Response Integrity Digest:** `NocaProtocolClient` preserves canonical UTF-8 raw stdout bytes in memory during capture, computes `status_response_sha256 = hashlib.sha256(status_stdout_bytes).hexdigest()` (64-char lowercase hex), and stores non-secret structured metadata in `evidence_payload` (excluding raw `query`/prompt/HIL plaintext). *(NOCA v0.0.2 does NOT cryptographically sign CLI stdout; v7.2 invents zero fake NOCA-side crypto.)*
- **External Capture Timestamp (`captured_at`):** Recorded as timezone-aware UTC (`datetime.now(timezone.utc)`) by `NocaProtocolClient` immediately upon decoding the CLI response, strictly separate from PostgreSQL's `ingested_at`.
- **Contradictory Absence Fail-Closed Rule:** If `get_task_status` returns `task_not_found` (`exit 4`) but subsequent `list_tasks` contains `execution.noca_task_id`, `NocaProtocolClient` **refuses to create any absence observation**, logs `noca.observation.contradictory_absence`, and leaves the execution active for re-polling.

#### B. Database Ingestion (`orbi_app.noca_observations`)
- **Two Distinct Timestamps:** `captured_at TIMESTAMPTZ NOT NULL` (producer-recorded external capture time) vs. `ingested_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp()` (DB insertion time—**NEVER treated as proof of external query time**).
- **Ingestion Skew & Freshness Enforcement:**
  - At `INSERT`: `captured_at <= ingested_at + INTERVAL '5 seconds'` AND `(ingested_at - captured_at) <= INTERVAL '30 seconds'` AND `expires_at > ingested_at` AND `expires_at <= LEAST(captured_at, ingested_at) + INTERVAL '120 seconds'`.
  - At consumption (`orbi_app.consume_noca_observation(...)`): `obs.expires_at > pg_catalog.clock_timestamp()` AND `(pg_catalog.clock_timestamp() - obs.captured_at) <= (p_max_age_seconds * pg_catalog.make_interval(secs => 1))` AND (for post-grace absence) `obs.captured_at >= grace_deadline` AND `pg_catalog.clock_timestamp() >= grace_deadline`.

#### C. Absence Evidence Contract (`CORROBORATED_ABSENCE`)
1. Producer runs `noca task status <sandbox_name> --task-id <noca_task_id>` -> MUST receive `exit_code == 4` AND valid `noca-agent` structured error `code == "task_not_found"`; computes `status_response_sha256`.
2. Producer immediately runs `noca task list <sandbox_name>` -> MUST receive `exit_code == 0` AND complete valid JSON object `{"tasks": [...]}` (per Phase 0 `p0_01_cli_schemas.json`, `noca task list` is unpaginated over that sandbox's SQLite DB).
3. **Completeness & Pagination Fail-Closed Check:** Producer emits **ZERO** `CORROBORATED_ABSENCE` observation if non-zero exit, timeout, truncated/invalid JSON, `"tasks"` not a list, any pagination/truncation field (`truncated: true`, `has_more: true`, non-null `next_cursor`/`next_page_token`), any entry missing string `"task_id"`, or `execution.noca_task_id` present in `"tasks"`.
4. Only when complete and absent does producer compute `list_response_sha256`, set `list_complete = TRUE`, `list_corroborated = TRUE`, `list_task_count = len(tasks)`, and insert the observation.

#### D. Responsibility Matrix: PostgreSQL vs. Trusted Producer vs. Application TX Logic

| Guarantee | Enforced By PostgreSQL *(For Non-Owner `orbi_app_runtime`)* | Enforced By Trusted Producer (`NocaProtocolClient` / Transport) | Enforced By Application TX Logic (`Store` / `Bridge`) |
| :--- | :---: | :---: | :---: |
| NOCA CLI genuinely queried & raw stdout authentic (unsigned v0.0.2) | **NO** | **YES** (`SubprocessNocaTransport` + `validate_emergency_control_argv` + host binary integrity) | Calls producer only |
| `parsed.task_id == target_task_id` & `list_tasks` complete/unpaginated & target absent | **NO** *(stores hashes/flags only)* | **YES** (strict parser + completeness check + SHA-256) | Refuses to open evidence TX on failure |
| External `captured_at` accuracy | **Skew-bounded only** (`-30s..+5s` vs `ingested_at`) | **YES** (recorded immediately on CLI decode) | Supplies `captured_at` to insert |
| `ingested_at`, `expires_at` (`<= 120s`), kind-specific metadata NULL rules, & grace-period math | **YES** (`pg_catalog.clock_timestamp()` + `CHECK`s + SQL `WHERE`) | No | Passes configured `grace_seconds` |
| Identity match (`execution_id`, `tenant_id`, `sandbox_id`, `noca_task_id`), `stop_operation_id`, worker lease, `e.version`, `kill_switch_state` | **YES** (`FOR UPDATE` + `consume_noca_observation(...)`) | Supplies observed sandbox/task IDs | Runs single atomic `with conn.transaction():` insert+consume+update TX |
| Observation immutability, single-use consumption, & function-only runtime UPDATE path | **YES — against `orbi_app_runtime` ONLY** (F-02 role/ACL/column-ACL/grant-option contract + `consume_noca_observation` `SECURITY DEFINER` + `trg_noca_observations_guard`; **table owner `orbi_migrator` & superusers are trusted per F-05**) | No | Calls `consume_noca_observation(...)` inside atomic TX |
| Zero generic bypass for terminal states, `LAUNCH_CONFIRMED`, `noca_reported_state`, or legacy markers | **YES** (§12.5 forbids all three; §12.9a–g enforce exact 1-to-1 evidence mapping; F-05 `trg_noca_executions_legacy_marker_guard` guards legacy markers for runtime roles) | No | Routes all live observations & terminals strictly to §12.9a–g |

### 5.2 Unambiguous `NEVER_LAUNCHED` vs. Post-Grace Absence vs. `TASK_STATUS` Contract

| `observation_kind` | Sole Permitted `launch_provenance` | Required Evidence | Permitted Transactions | Explicitly Rejected |
| :--- | :--- | :--- | :--- | :--- |
| **`DEFENSIVE_ABSENCE`** *(ONLY)* | **`CLAIMED_NOT_LAUNCHED`** *(with `launch_attempted_at IS NULL`)* | Single `noca task status` returning `exit_code = 4`, `error.code = 'task_not_found'`, `status_response_sha256` (`reported_state IS NULL`, `noca_revision IS NULL`, `list_corroborated = FALSE`, `list_complete = FALSE`, `list_task_count IS NULL`, `list_response_sha256 IS NULL`). | • `TX-STOP-2-NEVER-LAUNCHED` (§12.9b)<br>• `TX-RECONCILE-ABSENT-FAILED` Branch (i) (§12.9f-i) | **REJECTS `CORROBORATED_ABSENCE` and `TASK_STATUS`.** **REJECTS `UNKNOWN`, `LAUNCH_ATTEMPTED`, `LAUNCH_CONFIRMED`, and `launch_attempted_at IS NOT NULL`.** |
| **`CORROBORATED_ABSENCE`** *(ONLY)* | **`UNKNOWN` or `LAUNCH_ATTEMPTED`** | `get_task_status` (`exit 4`, `task_not_found`, `status_response_sha256`) **AND** complete unpaginated `list_tasks` (`list_complete = TRUE`, `list_corroborated = TRUE`, `list_task_count IS NOT NULL`, `list_response_sha256 IS NOT NULL`, `reported_state IS NULL`, `noca_revision IS NULL`) with **`obs.captured_at >= anchor + grace` AND `pg_catalog.clock_timestamp() >= anchor + grace`**. | • `TX-STOP-2-ABSENT-AFTER-GRACE` (§12.9c)<br>• `TX-RECONCILE-ABSENT-FAILED` Branch (ii) (§12.9f-ii) | **REJECTS `DEFENSIVE_ABSENCE` and `TASK_STATUS`.** **REJECTS early obs captured before grace; REJECTS `CLAIMED_NOT_LAUNCHED` and `LAUNCH_CONFIRMED`.** |
| **`TASK_STATUS`** *(ONLY)* | Any valid provenance (transitions to `LAUNCH_CONFIRMED`) | `get_task_status` (`exit 0`, valid JSON, `status_response_sha256`, `reported_state IN (...)`, `list_corroborated = FALSE`, `list_complete = FALSE`, `list_task_count IS NULL`, `list_response_sha256 IS NULL`). | • Terminal: §12.9a, §12.9d, §12.9e<br>• Non-terminal active / launch confirm: §12.9g | **REJECTS `DEFENSIVE_ABSENCE` and `CORROBORATED_ABSENCE`.** Terminal TXs reject non-terminal states; §12.9g rejects terminal states. |

### 5.3 Clean Separation & Trusted-Owner Boundary (F-02, F-05)

> **F-05 Trusted-Owner Boundary (Mandatory Explicit Disclosure):**
> In PostgreSQL, the **table owner** (`orbi_migrator`) and **superusers** can execute `ALTER TABLE ... DISABLE TRIGGER`, `DROP TRIGGER`, `DROP FUNCTION`, `ALTER TABLE ... DROP CONSTRAINT`, or direct DML. Therefore, **triggers (`trg_noca_observations_guard`, `trg_noca_executions_legacy_marker_guard`) NEVER provide adversarial protection against the table owner or PostgreSQL superusers.** Both `orbi_migrator` and superusers lie strictly **INSIDE** the trusted administrative boundary. Enforcement against runtime application code rests strictly on connecting the application as the non-owner, `NOINHERIT`, non-superuser `orbi_app_runtime` role verified at startup and every 30 seconds (§11.5).

PostgreSQL enforces observation integrity against `orbi_app_runtime` through **three distinct, non-overlapping layers**:

| Layer | Exact Responsibility | What It Explicitly Does **NOT** Do |
| :--- | :--- | :--- |
| **1. Row-Level Trigger (`trg_noca_observations_guard` — `BEFORE INSERT OR UPDATE OR DELETE`, `SECURITY INVOKER`, `SET search_path = pg_catalog, orbi_app`)** | • **INSERT:** Enforces unconsumed initial state (`consumed_at IS NULL AND consumed_by_execution_version IS NULL`).<br>• **DELETE:** Unconditionally prohibited while trigger is enabled.<br>• **UPDATE:** Enforces strictly one atomic `NULL, NULL -> NOT NULL, NOT NULL` consumption transition; enforces consumption timestamp lifecycle (`OLD.ingested_at <= NEW.consumed_at <= OLD.expires_at`); enforces row-level monotonic version integrity (`NEW.consumed_by_execution_version = OLD.observed_execution_version + 1`); enforces strict immutability of all 23 non-consumption evidence/identity/timestamp/hash/payload columns. | • Does **NOT** protect against the table owner (`orbi_migrator`) or PostgreSQL superusers (F-05).<br>• Does **NOT** verify caller identity, execution row lock/status/lease/`kill_switch_state`, `stop_operation_id` correlation, transport-source allowlist, grace-window math, or whether the `UPDATE` originated from `consume_noca_observation(...)`. |
| **2. Runtime Role Least-Privilege & Non-Owner Audit Contract (F-02, F-05, §11.1, §11.5–§11.6)** | • Enforces `orbi_app_runtime` is **NOT** a superuser, **NOT** the owner of schema `orbi_app`, `noca_observations`, `noca_executions`, `noca_consumed_grants`, or `consume_noca_observation(...)`, and is created `NOINHERIT`.<br>• Revokes `PUBLIC` grants, `WITH GRANT OPTION`, column-level ACLs, unauthorized table-linked sequence ACLs, `CREATE` on `orbi_app`, and `UPDATE/DELETE/TRUNCATE/REFERENCES/TRIGGER` on `noca_observations`.<br>• Grants `orbi_app_runtime` ONLY `USAGE` on `orbi_app`, `SELECT, INSERT` on `noca_observations`, and `EXECUTE` on `consume_noca_observation(...)`.<br>• Startup + **30-second periodic drift audit** (§11.5) fails closed if any direct/inherited table, column, sequence, grant-option, ownership, trigger-state, or `proconfig` violation appears. | • Does **NOT** restrict `orbi_migrator` or superusers (trusted admin boundary, F-05).<br>• Disabled only under explicit local-dev override `noca_enforce_least_privilege_db_role = False` (emits startup `WARN`; §15 #2). |
| **3. Consumption Function (`orbi_app.consume_noca_observation(...)` — `SECURITY DEFINER`, `SET search_path = pg_catalog, orbi_app`)** | • Owned by `orbi_migrator` (never `orbi_app_runtime`); executes with hardened `search_path = pg_catalog, orbi_app` and schema-qualified references.<br>• Validates all contextual authorization predicates supplied from the caller's locked `noca_executions` row: `observation_id`, `execution_id`, `tenant_id`, `sandbox_id`, `noca_task_id`, `observation_kind`, exact `reported_state` allowlist (or `NULL`), `stop_operation_id IS NOT DISTINCT FROM`, `observed_by_worker_id`, `observed_lease_token`, `observed_execution_version`, `transport_source`, `p_max_age_seconds IN (0, 120]`, `expires_at > pg_catalog.clock_timestamp()`, `(clock_timestamp() - captured_at) <= p_max_age_seconds`, and `p_min_captured_at` grace bound.<br>• Performs the sole allowed atomic `UPDATE ... RETURNING` and feeds the consumed observation directly into the same transaction's `UPDATE orbi_app.noca_executions`. | • Does **NOT** validate external NOCA stdout authenticity (§5.1).<br>• Does **NOT** restrict `orbi_migrator` or superusers (F-05). |

---

## 6. Launch Provenance, Immutable Grace Anchor & Bounded Lease Fencing (F-01)

- **Non-Null `launch_provenance` (`UNKNOWN`, `CLAIMED_NOT_LAUNCHED`, `LAUNCH_ATTEMPTED`, `LAUNCH_CONFIRMED`) & Legacy Marker Contract (F-05):**
  - `is_legacy_0022_backfill` is the **single authoritative legacy marker** (no separate `is_legacy_unknown` column): `TRUE` iff the row existed prior to Migration `0023` (stamped on ALL pre-0023 rows in Step 1b before trigger attachment, with legacy `STOPPING` rows additionally receiving `active_stop_operation_id`, `STOP_REQUESTED` normalization, and `kill_switch_evidence.legacy_0022_stop_backfill = true`); `FALSE` for all post-0023 rows (column default for `launch_provenance` switches to `'CLAIMED_NOT_LAUNCHED'` after Step 1b).
  - `ck_noca_executions_unknown_only_legacy` enforces `launch_provenance <> 'UNKNOWN' OR is_legacy_0022_backfill = TRUE` so post-0023 runtime inserts can NEVER create `'UNKNOWN'` rows.
  - `ck_noca_executions_provenance_timestamp_consistency` enforces `(LAUNCH_ATTEMPTED => launch_attempted_at IS NOT NULL)` and `(CLAIMED_NOT_LAUNCHED | UNKNOWN => launch_attempted_at IS NULL)`.
  - **Strict Mode-Segregated Provenance Transitions:**
    - `CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED`: ONLY via `§12.4` (`mark_launch_attempted`).
    - `* -> LAUNCH_CONFIRMED`: **ONLY** via evidence-backed `TASK_STATUS` transactions (`§12.9a`, `§12.9d`, `§12.9e`, `§12.9g`) consuming an `orbi_app.noca_observations` row via `orbi_app.consume_noca_observation(...)`.
    - **Generic `§12.5` (`update_execution_state_fenced`) NEVER modifies `launch_provenance` or `noca_reported_state`.**
- **Immutable `visibility_grace_anchor_at`:** Stamped ONCE via `COALESCE(visibility_grace_anchor_at, pg_catalog.clock_timestamp())` on first `UNKNOWN` observation; never shifted by `updated_at`. Unified immutable anchor: `COALESCE(launch_attempted_at, visibility_grace_anchor_at)`.
- **Unified Pre-Launch Protocol & F-01 Uncertain-Outcome Rule:**
  1. **TX1 (`claim_next_queued_for_dispatch` / direct start):** Row created/claimed as `STARTING`, `launch_provenance = 'CLAIMED_NOT_LAUNCHED'`, `launch_attempted_at = NULL`, `queued_query` retained.
  2. **Pre-Launch Local Validation (BEFORE `mark_launch_attempted`):** Validate `noca_enabled`, host platform support, CLI arguments, and configuration. If local pre-launch validation rejects, commit `STARTING -> FAILED` via `§12.5 DISPATCHER_START` (requires `launch_provenance = 'CLAIMED_NOT_LAUNCHED' AND launch_attempted_at IS NULL` + allowlisted pre-launch `error_code`).
  3. **Start `_NocaLeaseHeartbeat` -> TX2 (`mark_launch_attempted`, §12.4):** Commits `CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED` and `launch_attempted_at = pg_catalog.clock_timestamp()`. **Point of no return for pre-launch failure:** once TX2 commits, `§12.5 DISPATCHER_START -> FAILED` affects 0 rows even with an allowlisted `error_code`.
  4. **Pre-`Popen` `launch_deadline_monotonic` Guard -> `start_new_task(...)` (Bounded Timeout):**
     - If `start_new_task(...)` returns `"Started harness task {tid} in sandbox {target}"`: immediately call `get_task_status(sandbox_name, noca_task_id)` (bounded timeout `15.0s`) to capture a genuine `TASK_STATUS` observation, and commit via **`TX-OBSERVE-ACTIVE-STATE` (§12.9g)** (non-terminal -> promotes `LAUNCH_CONFIRMED`, sets `noca_reported_state`, updates `status`, clears `queued_query`) or **`TX-RECONCILE-TERMINAL-OBSERVED` (§12.9e)** (if already terminal).
     - **Uncertain Outcome (F-01):** If `start_new_task(...)`, `get_task_status(...)`, or `_NocaLeaseHeartbeat` fails, times out, or loses its lease AFTER TX2:
       - Stop initiating any further CLI calls immediately (`cancel_event.set()`).
       - If lease is still held, transition `STARTING -> INTERRUPTED` via `§12.5 DISPATCHER_START` (retaining `launch_provenance = 'LAUNCH_ATTEMPTED'`, `queued_query`, and **active sandbox/desktop-target slots**); if lease was lost, abort cleanly without modifying DB.
       - **NO Replacement Assignment on Uncertainty:** Orbi MUST NOT dispatch a replacement execution on that `sandbox_id` or `desktop_target_id`, and MUST NOT release slots until evidence-backed reconciliation (`§12.9e`, `§12.9f-ii`, `§12.9g`) confirms outcome!
- **Honest Cross-Sandbox Boundary (Preserved):** DB fencing is deterministic (100%); single-sandbox locking via NOCA `UNIQUE(task_id)` + `flock(runner.lock)` is deterministic; cross-sandbox desktop mutual exclusion under arbitrary multi-minute OS freeze requires Phase 3+ `MOD-14` target-host fencing.

---

## 7. Durable Emergency-Stop & Ordinary Reconciliation Flows (F-01, F-03)

- **`TX-STOP-1` (§12.8):** Locks row `FOR UPDATE`, consumes single-use `noca.execution.stop` grant + emits `noca.authz.grant_consumed` via `AuditService.record_event(..., conn=conn)` in the SAME `with conn.transaction():` block:
  - `QUEUED` -> `STOPPED`, `kill_switch_state = 'NONE'` (`NOT_LAUNCHED_CANCELLED_IN_QUEUE`), `queued_query = NULL`, `completed_at = pg_catalog.clock_timestamp()` (0 CLI calls, 0 active slots).
  - `COMPLETED` / `FAILED` / `STOPPED` -> ZERO status mutation (grant consumed; explicit `ALREADY_*_NO_STOP_PERFORMED` / `ALREADY_STOPPED`; optional monotonic Tier 2/3 ONLY on `STOPPED` with `rank >= NOCA_TASK_STOP_CONFIRMED`).
  - Active non-terminal -> `STOPPING`, `kill_switch_state = monotonic('STOP_REQUESTED')` (enforced by F-03 `ck_noca_executions_stopping_has_kill_switch`), `active_stop_operation_id = COALESCE(active_stop_operation_id, gen_random_uuid())` (enforced by `ck_noca_executions_stopping_has_op_id`), installs `stop_worker_id` + `stop_tok` (immediately fencing prior workers).
- **Stop-Recovery Resolution (ALL observations & terminals via §12.9a–d, §12.9g; F-03 `STOP_REQUESTED` / non-`NONE` enforced in every locked `STOPPING` predicate):**
  - Positive `stopped` -> `TX-STOP-2-POSITIVE-STOP` (§12.9a, consumes `TASK_STATUS('stopped')`) -> `STOPPED` + `NOCA_TASK_STOP_CONFIRMED` + `LAUNCH_CONFIRMED`.
  - Positive `completed` / `failed` -> `TX-STOP-2-TERMINAL-OBSERVED` (§12.9d, consumes `TASK_STATUS('completed'|'failed')`, requires `kill_switch_state = 'STOP_REQUESTED'`) -> exact 1-to-1 `COMPLETED` or `FAILED` (`kill_switch_state` stays `STOP_REQUESTED`).
  - Positive non-terminal state observed while stopping -> **`TX-OBSERVE-ACTIVE-STATE` (§12.9g)** (requires `active_stop_operation_id IS NOT NULL AND kill_switch_state = 'STOP_REQUESTED'` when `status='STOPPING'`, consumes non-terminal `TASK_STATUS`, keeps `status = 'STOPPING'`, promotes `launch_provenance = 'LAUNCH_CONFIRMED'`, updates `noca_reported_state`, sets bounded backoff).
  - `CLAIMED_NOT_LAUNCHED` + `task_not_found` -> `TX-STOP-2-NEVER-LAUNCHED` (§12.9b, requires `kill_switch_state = 'STOP_REQUESTED'` + `launch_attempted_at IS NULL`, consumes `DEFENSIVE_ABSENCE` ONLY) -> `STOPPED` + `STOP_REQUESTED` (`NOT_LAUNCHED_CONFIRMED_ABSENT`).
  - `UNKNOWN` / `LAUNCH_ATTEMPTED` past immutable grace + complete `list_tasks` corroboration -> `TX-STOP-2-ABSENT-AFTER-GRACE` (§12.9c, requires `kill_switch_state = 'STOP_REQUESTED'`, consumes `CORROBORATED_ABSENCE` ONLY with `obs.captured_at >= anchor + grace`) -> `STOPPED` + `STOP_REQUESTED`.
  - `LAUNCH_CONFIRMED` vanished -> §12.5 (`STOP_WORKER`, requires `kill_switch_state <> 'NONE'`) `STOPPING -> RECOVERY_REQUIRED`.
  - Transient transport error / uncertain stop outcome / grace-wait backoff (F-01) -> §12.5 (`STOP_WORKER`, requires `kill_switch_state <> 'NONE'`) `STOPPING -> STOPPING` with bounded backoff; **slots stay HELD, zero replacement assignment!**
- **Ordinary Reconciliation (`NON_STOP_WORKER`) Resolution (ALL observations & terminals via §12.9e–g; ZERO generic bypass):**
  - Live non-terminal state -> **`TX-OBSERVE-ACTIVE-STATE` (§12.9g)** (`stop_operation_id IS NULL`) -> promotes `LAUNCH_CONFIRMED`, updates `noca_reported_state`, sets exact mapped non-terminal `status`, clears `queued_query`.
  - Transient poll error, grace-anchor first stamp (`UNKNOWN`), event cursor/heartbeat update, or escalation (`INTERRUPTED` / `RECOVERY_REQUIRED`) -> §12.5 (`NON_STOP_WORKER`, strictly non-terminal, zero `launch_provenance`/`noca_reported_state` writes).
  - Positive NOCA terminal state -> **`TX-RECONCILE-TERMINAL-OBSERVED` (§12.9e)** (`stop_operation_id IS NULL`, exact 1-to-1 mapping).
  - Category 1(i) (`STARTING` + `CLAIMED_NOT_LAUNCHED` + `launch_attempted_at IS NULL` + `DEFENSIVE_ABSENCE` ONLY) -> **`TX-RECONCILE-ABSENT-FAILED` Branch (i) (§12.9f-i)** -> `FAILED`.
  - Category 1(ii) (`STARTING | INTERRUPTED` + `UNKNOWN | LAUNCH_ATTEMPTED` + `CORROBORATED_ABSENCE` ONLY captured past immutable grace) -> **`TX-RECONCILE-ABSENT-FAILED` Branch (ii) (§12.9f-ii)** -> `FAILED`.
- **`RECOVERY_REQUIRED` Discovery & Phase 3 Break-Glass Gate (Preserved):** `list_executions(status=RECOVERY_REQUIRED)`, `noca_recovery_required_count`, periodic `noca.recovery_required.attention_needed`, 4-part operator evidence checklist, and mandatory Phase 3 pre-live `noca.execution.force_close_destroyed` gate (excluded from Phase 2).

---

## 8. Authorization, Existing `MOD-09` Mapping (B-4), Grant Lifecycle & `queued_query` Hygiene

### 8.1 OpenFGA Mapping Onto Unmodified `MOD-09` (`model.fga` — B-4)
Phase 2 makes **zero changes** to `MOD-09` or [src/orbi/modules/mod09_authz/model.fga](file:///f:/Projects/Orbi/src/orbi/modules/mod09_authz/model.fga). Every service call enforces BOTH live PostgreSQL checks (`orbi_app.users.status = 'ACTIVE'`, `orbi_app.tenant_memberships`, and `owner_user_id` ownership/tenant isolation) AND fail-closed OpenFGA checks mapped onto existing `model.fga` relations:

| NOCA Action | Required Live PostgreSQL Check | Required Existing `model.fga` OpenFGA Check (Fail-Closed) |
| :--- | :--- | :--- |
| `noca.target.register`, `noca.sandbox.register` | Active user + `tenant_memberships.role = 'OWNER'` in `tenant_id` | `(user:<uid>, admin, tenant:<tid>)` AND `(user:<uid>, operator, instance:<instance_id>)` |
| `noca.execution.request`, `noca.execution.pause`, `noca.execution.read_live`, `noca.hil.respond`, `noca.execution.scrub_query` | Active user + membership in `tenant_id` + resource `owner_user_id = user_id` (or tenant `OWNER`) | `(user:<uid>, member, tenant:<tid>)` AND `(user:<uid>, member_user, instance:<instance_id>)` |
| `noca.execution.stop`, `noca.execution.reconcile_observe`, `noca.execution.reconcile_resume` | Active user + membership in `tenant_id` + (`owner_user_id = user_id` OR `tenant_memberships.role = 'OWNER'`) | `(user:<uid>, member, tenant:<tid>)` AND (`owner_user_id == user_id` OR `(user:<uid>, admin, tenant:<tid>)` OR `(user:<uid>, operator, instance:<instance_id>)`) |
| Plane 1 read-only (`get_execution`, `get_execution_by_idempotency_key`, `list_executions`) | Active user + membership in `tenant_id` + row `tenant_id` match + (`owner_user_id = user_id` OR `OWNER`) | `(user:<uid>, member, tenant:<tid>)` |

### 8.2 Crash-Honest 5-Event Grant Lifecycle & `queued_query` Hygiene (Preserved)
- **Caller-Context Boundary:** `_issued_by_factory` is ergonomics only; every service call revalidates live PG + OpenFGA above.
- **Crash-Honest 5-Event Grant Lifecycle:** `noca.authz.grant_authorized` (committed synchronously before signing; failure aborts before sign) → `noca.authz.grant_signed` (committed synchronously after signing, before return; failure discards signed grant in memory + best-effort `noca.authz.grant_signing_failed`; explicitly does NOT claim caller receipt) → `noca.authz.grant_consumed` (atomic in domain TX via `AuditService.record_event(..., conn=conn)`) / `noca.authz.grant_rejected` (independent connection/TX surviving domain rollback). Zero `signature_hmac`, key material, or prompt plaintext in any audit payload.
- **Grant-Free Recovery & Uniform Scrub:** `get_execution_by_idempotency_key(ctx, idempotency_key)` (Plane 1 read-only, 0 grants consumed, redacted `NocaExecutionSummary`); `scrub_queued_query` rejects any unexpired active lease across ALL statuses (§12.10).

---

## 9. Complete SQL Worker-Mode & Evidence-Checked Transition Matrix

| SQL Contract / Mode | Permitted Source `status` | Permitted Destination `status` | `launch_provenance` & `noca_reported_state` Writes | Required Evidence / Guard | Explicitly Forbidden (0 Rows in PG) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **§12.3 `renew_reconciliation_lease`** *(F-01)* | Any active non-terminal (`STARTING`..`STOPPING`) | Unchanged | Both UNCHANGED; **`version` UNCHANGED** (prevents self-fencing during 65s stop) | `claimed_by_worker_id = worker_id` + `lease_token = lease_token` + `lease_expires_at > clock_timestamp()` | Expired or stolen lease; terminal rows; modifying `status`/`version`. |
| **§12.4 `mark_launch_attempted`** *(F-01)* | `STARTING` ONLY | `STARTING` (unchanged) | `CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED` + `launch_attempted_at = clock_timestamp()`; `noca_reported_state` UNCHANGED | Active lease + `version = expected_version` + `CLAIMED_NOT_LAUNCHED` + `launch_attempted_at IS NULL` | Any other status/provenance; calling twice; modifying `noca_reported_state`. |
| **§12.5 `DISPATCHER_START`** *(F-01)* | `STARTING` ONLY | **`INTERRUPTED`** OR **`FAILED`** *(pre-launch ONLY)* | **BOTH UNCHANGED** *(Columns omitted from `SET`)* | `FAILED` requires **`launch_provenance = 'CLAIMED_NOT_LAUNCHED' AND launch_attempted_at IS NULL`** AND pre-launch allowlisted `error_code` (`invalid_arguments`, `invalid_configuration`, `runner_platform_unsupported`, `noca_disabled`). | **`FAILED` when `LAUNCH_ATTEMPTED`, `LAUNCH_CONFIRMED`, `UNKNOWN`, or `launch_attempted_at IS NOT NULL` (even with allowlisted `error_code`)**; `-> RUNNING`, `-> STOPPED`, `-> COMPLETED`, `-> STOPPING`, `-> QUEUED`, `-> RECOVERY_REQUIRED`; any `LAUNCH_CONFIRMED` or `noca_reported_state` write. |
| **§12.5 `NON_STOP_WORKER`** *(Strictly Non-Terminal, Non-Observational)* | `STARTING`, `RUNNING`, `AWAITING_FEEDBACK`, `PAUSED`, `INTERRUPTED`, `RECOVERY_REQUIRED` | Same `status` *(backoff/anchor/cursor)* OR **`INTERRUPTED`** OR **`RECOVERY_REQUIRED`** | **BOTH UNCHANGED** *(Columns omitted from `SET`)* | Active lease + `status <> 'STOPPING'` + `version = expected_version`. | **`-> STOPPED`, `-> COMPLETED`, `-> FAILED`, `-> STOPPING`, `-> QUEUED`**; arbitrary status jumps; **ANY `LAUNCH_CONFIRMED` promotion; ANY `noca_reported_state` mutation.** |
| **§12.5 `STOP_WORKER`** *(F-03, Strictly Non-Terminal, Non-Observational)* | `STOPPING` ONLY (`kill_switch_state <> 'NONE'`) | **`STOPPING`** *(backoff/anchor)* OR **`RECOVERY_REQUIRED`** *(if `LAUNCH_CONFIRMED`)* | **BOTH UNCHANGED** *(Columns omitted from `SET`)* | Active lease + `status = 'STOPPING'` + `kill_switch_state <> 'NONE'` + `active_stop_operation_id IS NOT NULL` + `version = expected_version`. | **`-> STOPPED`, `-> COMPLETED`, `-> FAILED`**, all non-`STOPPING` active states; `kill_switch_state = 'NONE'`; **ANY `LAUNCH_CONFIRMED` promotion; ANY `noca_reported_state` mutation.** |
| **§12.9a `TX-STOP-2-POSITIVE-STOP`** *(F-03)* | `STOPPING` ONLY (`kill_switch_state <> 'NONE'`) | `STOPPED` (`NOCA_TASK_STOP_CONFIRMED`) | `launch_provenance = 'LAUNCH_CONFIRMED'`; `noca_reported_state = co.reported_state` (`'stopped'`) | Consumes **`TASK_STATUS`** (`reported_state = 'stopped'`, `stop_operation_id = active_stop_operation_id`, `kill_switch_state IN ('STOP_REQUESTED', ...)`). | Missing/stale/replayed/mismatched/untrusted obs; `kill_switch_state = 'NONE'`; any `reported_state <> 'stopped'`; non-`TASK_STATUS`. |
| **§12.9b `TX-STOP-2-NEVER-LAUNCHED`** *(F-03)* | `STOPPING` ONLY (**`kill_switch_state = 'STOP_REQUESTED'`**) | `STOPPED` (`STOP_REQUESTED`, `NOT_LAUNCHED_CONFIRMED_ABSENT`) | `launch_provenance` stays `CLAIMED_NOT_LAUNCHED`; `noca_reported_state` UNCHANGED | `kill_switch_state = 'STOP_REQUESTED'` + `launch_provenance = 'CLAIMED_NOT_LAUNCHED'` + `launch_attempted_at IS NULL` + consumes **`DEFENSIVE_ABSENCE` ONLY** (`stop_operation_id` bound). | **`CORROBORATED_ABSENCE`**, `TASK_STATUS`; `kill_switch_state <> 'STOP_REQUESTED'`; `UNKNOWN`/`LAUNCH_ATTEMPTED`/`LAUNCH_CONFIRMED`; `launch_attempted_at IS NOT NULL`. |
| **§12.9c `TX-STOP-2-ABSENT-AFTER-GRACE`** *(F-03)* | `STOPPING` ONLY (**`kill_switch_state = 'STOP_REQUESTED'`**) | `STOPPED` (`STOP_REQUESTED`, `NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE`) | `launch_provenance` UNCHANGED; `noca_reported_state` UNCHANGED | `kill_switch_state = 'STOP_REQUESTED'` + `launch_provenance IN ('UNKNOWN','LAUNCH_ATTEMPTED')` + consumes **`CORROBORATED_ABSENCE` ONLY** (`obs.captured_at >= anchor + grace` AND `clock_timestamp() >= anchor + grace`). | **`DEFENSIVE_ABSENCE`**, `TASK_STATUS`; `kill_switch_state <> 'STOP_REQUESTED'`; early obs; `CLAIMED_NOT_LAUNCHED` or `LAUNCH_CONFIRMED`. |
| **§12.9d `TX-STOP-2-TERMINAL-OBSERVED`** *(F-03)* | `STOPPING` ONLY (**`kill_switch_state = 'STOP_REQUESTED'`**) | `COMPLETED` or `FAILED` (`STOP_REQUESTED`) | `launch_provenance = 'LAUNCH_CONFIRMED'`; `noca_reported_state = co.reported_state` | `kill_switch_state = 'STOP_REQUESTED'` + consumes **`TASK_STATUS`** (`reported_state IN ('completed','failed')`, exact 1-to-1 match, `stop_operation_id` bound). | Missing/stale/replayed/mismatched obs; `kill_switch_state <> 'STOP_REQUESTED'`; substituting `COMPLETED` for `'failed'` or `FAILED` for `'completed'`. |
| **§12.9e `TX-RECONCILE-TERMINAL-OBSERVED`** | `STARTING`, `RUNNING`, `AWAITING_FEEDBACK`, `PAUSED`, `INTERRUPTED`, `RECOVERY_REQUIRED` | `STOPPED`, `COMPLETED`, or `FAILED` | `launch_provenance = 'LAUNCH_CONFIRMED'`; `noca_reported_state = co.reported_state` | Consumes **`TASK_STATUS`** (`reported_state IN ('stopped','completed','failed')`, exact 1-to-1 match, `stop_operation_id IS NULL`). | `STOPPING` source; missing/stale/replayed/mismatched/substituted obs; `stop_operation_id IS NOT NULL`. |
| **§12.9f-i `TX-RECONCILE-ABSENT-FAILED` (Branch i)** | `STARTING` ONLY (`kill_switch_state = 'NONE'`) | `FAILED` | `launch_provenance` stays `CLAIMED_NOT_LAUNCHED`; `noca_reported_state` UNCHANGED | `kill_switch_state = 'NONE'` + `CLAIMED_NOT_LAUNCHED` + `launch_attempted_at IS NULL` + consumes **`DEFENSIVE_ABSENCE` ONLY** (`stop_operation_id IS NULL`). | `CORROBORATED_ABSENCE`, `TASK_STATUS`, `STOPPING` source, `launch_attempted_at IS NOT NULL`, `kill_switch_state <> 'NONE'`. |
| **§12.9f-ii `TX-RECONCILE-ABSENT-FAILED` (Branch ii)** | `STARTING`, `INTERRUPTED` (`kill_switch_state = 'NONE'`) | `FAILED` | `launch_provenance` UNCHANGED; `noca_reported_state` UNCHANGED | `kill_switch_state = 'NONE'` + `UNKNOWN \| LAUNCH_ATTEMPTED` + consumes **`CORROBORATED_ABSENCE` ONLY** (`stop_operation_id IS NULL`, `obs.captured_at >= anchor + grace` AND `clock_timestamp() >= anchor + grace`). | `DEFENSIVE_ABSENCE`, `TASK_STATUS`, early obs, `CLAIMED_NOT_LAUNCHED`/`LAUNCH_CONFIRMED`, `STOPPING` source. |
| **§12.9g `TX-OBSERVE-ACTIVE-STATE`** *(F-03)* | `STARTING`, `RUNNING`, `AWAITING_FEEDBACK`, `PAUSED`, `INTERRUPTED`, `RECOVERY_REQUIRED`, or `STOPPING` (**`kill_switch_state = 'STOP_REQUESTED'`**) | Deterministic map of `co.reported_state` (or stays `STOPPING` if source=`STOPPING`) | **`launch_provenance = 'LAUNCH_CONFIRMED'`; `noca_reported_state = co.reported_state`** (SOLE non-terminal writer for both) | Consumes non-terminal **`TASK_STATUS`** (`reported_state IN ('starting','running','awaiting_feedback','paused','interrupted')`; `stop_operation_id = active_stop_operation_id` and **`kill_switch_state = 'STOP_REQUESTED'`** iff `STOPPING`, else `stop_operation_id IS NULL`). Clears `queued_query = NULL`. | **Terminal `reported_state` (`stopped`/`completed`/`failed`)**; absence observations; **`STOPPING` with `kill_switch_state <> 'STOP_REQUESTED'`** (including `'NONE'` and `'NOCA_TASK_STOP_CONFIRMED'`); leaving `STOPPING` on a non-terminal state. |

---

## 10. Crash-Recovery Matrix

| # | Crash / Failure Window | Committed DB State | External State | Deterministic Recovery |
| :-: | :--- | :--- | :--- | :--- |
| **1** | **Dispatcher/Direct-Start crash BEFORE `mark_launch_attempted`** (`CLAIMED_NOT_LAUNCHED`) | `STARTING`, `CLAIMED_NOT_LAUNCHED`, `launch_attempted_at=NULL`, `queued_query` retained | Zero `start_new_task` called | Reconciler captures `DEFENSIVE_ABSENCE` -> `TX-RECONCILE-ABSENT-FAILED` Branch (i) (§12.9f-i -> `FAILED`, `queued_query=NULL`). Under stop -> `TX-STOP-2-NEVER-LAUNCHED` (§12.9b -> `DEFENSIVE_ABSENCE` ONLY). |
| **2** | **Dispatcher/Direct-Start crash, timeout, or uncertain outcome AFTER `mark_launch_attempted` (F-01)** | `STARTING` or `INTERRUPTED`, `LAUNCH_ATTEMPTED`, `launch_attempted_at=T0`, `queued_query` retained, **slots HELD (no replacement assignment!)** | Detached `nohup` may be starting | Holds slot past `T0 + 45s`; adopts live task via `TX-OBSERVE-ACTIVE-STATE` (§12.9g -> `LAUNCH_CONFIRMED`), or commits terminal via §12.9e, or consumes `CORROBORATED_ABSENCE` (`obs.captured_at >= T0 + 45s`) via §12.9c / §12.9f-ii, or escalates `RECOVERY_REQUIRED`. |
| **3** | **Historical / Phase 1 `STARTING` or `STOPPING` row upgraded via `0023` (F-03, F-05)** | `STARTING` gets `UNKNOWN`; legacy `STOPPING` gets `active_stop_operation_id=gen_random_uuid()`, `kill_switch_state=STOP_REQUESTED` (if `NONE`), `is_legacy_0022_backfill=TRUE` (backfilled BEFORE trigger attachment!), `kill_switch_evidence.legacy_0022_stop_backfill=true` | Unknown | Legacy `STARTING` stamps immutable `visibility_grace_anchor_at` ONCE; legacy `STOPPING` is cleanly recoverable via Plane 2 `NocaEmergencyStopRecoveryWorker` (§12.9a/c/d/g) without being wedged on `kill_switch_state='NONE'` and with immutable backfill provenance for runtime roles. |
| **4** | **Crash during ordinary reconciliation on active or terminal NOCA task** | Previous state intact; `with conn.transaction():` rolled back (0 orphaned obs) | NOCA active or terminal | Next reconciler captures fresh `TASK_STATUS` obs and commits atomically via `TX-OBSERVE-ACTIVE-STATE` (§12.9g) or `TX-RECONCILE-TERMINAL-OBSERVED` (§12.9e). |
| **5** | **Crash during grant issuance (`grant_authorized` vs `grant_signed`)** | Honest staged audit (`grant_authorized` only if pre-sign crash; `grant_authorized`+`grant_signed` if post-sign) | Unreceived grant expires in `<= 300s` | Caller recovers via grant-free `get_execution_by_idempotency_key` or retries with fresh `grant_id`. |
| **6** | **Crash after `TX-STOP-1` (`STOPPING`), before/during `noca task stop` (F-01, F-03)** | `STOPPING`, `STOP_REQUESTED`, `active_stop_operation_id` non-NULL, slots HELD | Task running or stopping | Supervised Plane 2 `NocaEmergencyStopRecoveryWorker` reclaims expired `STOPPING`, sustains lease via `§12.3` (no `version` bump), runs bounded `stop_task` (65s) + `get_task_status`, and commits via §12.9a–d / §12.9g. |
| **7** | **Crash or unresponsive thread inside `NocaEmergencyStopRecoveryWorker` (F-01)** | `STOPPING` intact, slots HELD (no replacement assignment) | `generation_cancel_event` initiates `terminate(2s)->kill(2s)->drain(4s)` (up to `~8s`) | Supervisor awaits retained thread completion handle (up to `10.0s`), sets `DEGRADED`, restarts with new `worker_id` (max 5); if unresponsive past `10s` or exhausted -> `FAILED`, `ready=False`, orphaned generation permanently fenced by lease + `version`. |
| **8** | **Migration `0023` interrupted mid-DDL or encounters schema drift (F-04)** | PG transactional DDL rolls back entire migration TX | `alembic_version` stays `0022_noca_execution_bridge` | Zero partial schema; comprehensive Step 0 drift preflight aborts loudly before any DDL mutates state (§11.4). |

---

## 11. Migration `0023` Specification, Least-Privilege Audit, Legacy Marker & ACL Matrix

- **Revision ID:** `0023_noca_phase2_idempotency_and_reconcile` | **Down Revision:** `0022_noca_execution_bridge` *(0022 UNMODIFIED)*
- **Transactional DDL & Strict Step Ordering (F-04, F-05):** Single PostgreSQL transaction via [alembic/env.py](file:///f:/Projects/Orbi/alembic/env.py).
  1. **Step 0 (F-04):** Comprehensive Fail-Closed Baseline & Schema-Drift Preflight.
  2. **Step 1 (F-04):** Additive `noca_executions` Columns (no `IF NOT EXISTS`).
  3. **Step 1b (F-03, F-05 — Backfill BEFORE Trigger):** Legacy `0022` `STOPPING` Backfill (`active_stop_operation_id`, `kill_switch_state = 'STOP_REQUESTED'` if `'NONE'`, `is_legacy_0022_backfill = TRUE`, `kill_switch_evidence` legacy marker).
  4. **Step 1c (F-05 — Trigger AFTER Backfill):** Create `fn_noca_executions_legacy_marker_guard()` (`CREATE FUNCTION`, no `OR REPLACE`) and attach `trg_noca_executions_legacy_marker_guard`.
  5. **Step 2 (F-04, F-02):** Create `orbi_app.noca_observations`, `fn_noca_observations_guard()`, `trg_noca_observations_guard`, and `consume_noca_observation(...)` (`CREATE FUNCTION`, `SECURITY DEFINER`, `SET search_path = pg_catalog, orbi_app`).
  6. **Step 3 (F-03):** Add FK & 9 explicit named `CHECK` constraints on `orbi_app.noca_executions` (including `ck_noca_executions_stopping_has_op_id` and `ck_noca_executions_stopping_has_kill_switch`).
  7. **Step 4 (F-04):** Create partial indexes and `orbi_app.noca_consumed_grants`.
  8. **Step 5 (F-02, F-05):** Executable Privilege, `PUBLIC`, Grant-Option, Column-ACL, Sequence-ACL & Non-Owner Hardening + Migration-Time Verification.

### 11.1 Exact `upgrade()` SQL (F-02, F-03, F-04, F-05 Complete)

```sql
-- =========================================================================
-- STEP 0 (F-04): Comprehensive Fail-Closed Baseline & Schema-Drift Preflight
-- =========================================================================
DO $$
DECLARE
    v_missing_table TEXT;
    v_missing_col TEXT;
    v_existing_obj TEXT;
BEGIN
    -- 0a. Verify all 4 baseline 0022 tables exist
    FOREACH v_missing_table IN ARRAY ARRAY[
        'orbi_app.noca_desktop_targets',
        'orbi_app.noca_sandboxes',
        'orbi_app.noca_executions',
        'orbi_app.noca_hil_requests'
    ] LOOP
        IF pg_catalog.to_regclass(v_missing_table) IS NULL THEN
            RAISE EXCEPTION 'Migration 0023 baseline drift: required 0022 table % is missing', v_missing_table;
        END IF;
    END LOOP;

    -- 0b. Verify required baseline 0022 columns on orbi_app.noca_executions exist
    FOREACH v_missing_col IN ARRAY ARRAY[
        'execution_id', 'tenant_id', 'sandbox_id', 'desktop_target_id', 'noca_task_id',
        'status', 'noca_reported_state', 'noca_revision', 'kill_switch_state',
        'kill_switch_evidence', 'claimed_by_worker_id', 'lease_token', 'lease_expires_at',
        'version', 'completed_at'
    ] LOOP
        IF NOT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute AS a
            WHERE a.attrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
              AND a.attname = v_missing_col
              AND NOT a.attisdropped
        ) THEN
            RAISE EXCEPTION 'Migration 0023 baseline drift: required 0022 column orbi_app.noca_executions.% is missing', v_missing_col;
        END IF;
    END LOOP;

    -- 0c. Fail closed if ANY new 0023 table already exists
    FOREACH v_existing_obj IN ARRAY ARRAY[
        'orbi_app.noca_observations',
        'orbi_app.noca_consumed_grants'
    ] LOOP
        IF pg_catalog.to_regclass(v_existing_obj) IS NOT NULL THEN
            RAISE EXCEPTION 'Schema drift detected: table % already exists before 0023', v_existing_obj;
        END IF;
    END LOOP;

    -- 0d. Fail closed if ANY new 0023 column on orbi_app.noca_executions already exists
    FOREACH v_existing_obj IN ARRAY ARRAY[
        'idempotency_key', 'request_fingerprint', 'queued_query', 'launch_provenance',
        'launch_attempted_at', 'visibility_grace_anchor_at', 'active_stop_operation_id',
        'terminal_observation_id', 'lookup_failure_count', 'next_reconcile_after',
        'is_legacy_0022_backfill'
    ] LOOP
        IF EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute AS a
            WHERE a.attrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
              AND a.attname = v_existing_obj
              AND NOT a.attisdropped
        ) THEN
            RAISE EXCEPTION 'Schema drift detected: column orbi_app.noca_executions.% already exists before 0023', v_existing_obj;
        END IF;
    END LOOP;

    -- 0e. Fail closed if ANY new 0023 index already exists
    FOREACH v_existing_obj IN ARRAY ARRAY[
        'orbi_app.idx_noca_observations_exec_unconsumed',
        'orbi_app.uq_noca_executions_tenant_idempotency_key',
        'orbi_app.idx_noca_executions_stopping_recovery',
        'orbi_app.idx_noca_executions_reconcile_claimable',
        'orbi_app.idx_noca_executions_queued_query_retention',
        'orbi_app.idx_noca_consumed_grants_expires_at',
        'orbi_app.idx_noca_consumed_grants_tenant_consumed'
    ] LOOP
        IF pg_catalog.to_regclass(v_existing_obj) IS NOT NULL THEN
            RAISE EXCEPTION 'Schema drift detected: index % already exists before 0023', v_existing_obj;
        END IF;
    END LOOP;

    -- 0f. Fail closed if ANY new 0023 constraint on noca_executions already exists
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint AS c
        WHERE c.conrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
          AND c.conname IN (
              'fk_noca_executions_terminal_observation',
              'ck_noca_executions_idempotency_pair',
              'ck_noca_executions_lookup_failure_nonneg',
              'ck_noca_executions_queued_query_nonblank',
              'ck_noca_executions_launch_provenance',
              'ck_noca_executions_provenance_timestamp_consistency',
              'ck_noca_executions_terminal_no_queued_query',
              'ck_noca_executions_stopping_has_op_id',
              'ck_noca_executions_stopping_has_kill_switch',
              'ck_noca_executions_unknown_only_legacy'
          )
    ) THEN
        RAISE EXCEPTION 'Schema drift detected: one or more 0023 constraints already exist on orbi_app.noca_executions';
    END IF;

    -- 0g. Fail closed if ANY new 0023 function or trigger already exists
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_proc AS p
        JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
        WHERE n.nspname = 'orbi_app'
          AND p.proname IN (
              'fn_noca_observations_guard',
              'fn_noca_executions_legacy_marker_guard',
              'consume_noca_observation'
          )
    ) THEN
        RAISE EXCEPTION 'Schema drift detected: one or more 0023 functions already exist in schema orbi_app';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger AS t
        WHERE t.tgrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
          AND t.tgname = 'trg_noca_executions_legacy_marker_guard'
          AND NOT t.tgisinternal
    ) THEN
        RAISE EXCEPTION 'Schema drift detected: trigger trg_noca_executions_legacy_marker_guard already exists before 0023';
    END IF;
END;
$$;

-- =========================================================================
-- STEP 1 (F-04): Strictly Additive Columns on orbi_app.noca_executions (No IF NOT EXISTS)
-- =========================================================================
ALTER TABLE orbi_app.noca_executions
    ADD COLUMN idempotency_key TEXT,
    ADD COLUMN request_fingerprint TEXT,
    ADD COLUMN queued_query TEXT,
    ADD COLUMN launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN',
    ADD COLUMN launch_attempted_at TIMESTAMPTZ,
    ADD COLUMN visibility_grace_anchor_at TIMESTAMPTZ,
    ADD COLUMN active_stop_operation_id UUID,
    ADD COLUMN terminal_observation_id UUID,
    ADD COLUMN lookup_failure_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN next_reconcile_after TIMESTAMPTZ,
    ADD COLUMN is_legacy_0022_backfill BOOLEAN NOT NULL DEFAULT FALSE;

-- =========================================================================
-- STEP 1b (F-03, F-05): Legacy 0022 Backfill — STRICTLY BEFORE TRIGGER!
-- =========================================================================
-- Runs BEFORE attaching trg_noca_executions_legacy_marker_guard so ONLY this
-- migration backfill step sets is_legacy_0022_backfill = TRUE.
-- 1) Marks ALL pre-0023 rows is_legacy_0022_backfill = TRUE (making ONLY
--    pre-0023 rows eligible for launch_provenance = 'UNKNOWN' under
--    ck_noca_executions_unknown_only_legacy; single unified legacy contract,
--    no separate is_legacy_unknown column).
-- 2) For pre-0023 STOPPING rows lacking stop_op_id or with kill_switch_state='NONE',
--    also backfills active_stop_operation_id, normalizes kill_switch_state='STOP_REQUESTED',
--    and stamps immutable kill_switch_evidence.legacy_0022_stop_backfill = true.
-- 3) Switches default launch_provenance to 'CLAIMED_NOT_LAUNCHED' for all post-0023 rows.
UPDATE orbi_app.noca_executions
SET is_legacy_0022_backfill = TRUE,
    active_stop_operation_id = CASE
        WHEN status = 'STOPPING' THEN COALESCE(active_stop_operation_id, gen_random_uuid())
        ELSE active_stop_operation_id
    END,
    kill_switch_state = CASE
        WHEN status = 'STOPPING' AND kill_switch_state = 'NONE' THEN 'STOP_REQUESTED'
        ELSE kill_switch_state
    END,
    kill_switch_evidence = CASE
        WHEN status = 'STOPPING' AND (active_stop_operation_id IS NULL OR kill_switch_state = 'NONE')
        THEN kill_switch_evidence || jsonb_build_object(
            'legacy_0022_stop_backfill', true,
            'legacy_0022_backfilled_at', pg_catalog.clock_timestamp()
        )
        ELSE kill_switch_evidence
    END;

ALTER TABLE orbi_app.noca_executions
    ALTER COLUMN launch_provenance SET DEFAULT 'CLAIMED_NOT_LAUNCHED';

-- =========================================================================
-- STEP 1c (F-04, F-05): Immutable Legacy Marker Guard Trigger — AFTER BACKFILL!
-- =========================================================================
-- Guardrail for non-owner runtime roles (orbi_app_runtime). Does NOT protect
-- against the table owner (orbi_migrator) or PostgreSQL superusers (F-05).
CREATE FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog, orbi_app
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.is_legacy_0022_backfill IS TRUE THEN
            RAISE EXCEPTION 'is_legacy_0022_backfill cannot be set TRUE by runtime INSERT';
        END IF;
        IF NEW.kill_switch_evidence ? 'legacy_0022_stop_backfill'
            OR NEW.kill_switch_evidence ? 'legacy_0022_backfilled_at'
        THEN
            RAISE EXCEPTION 'kill_switch_evidence legacy_0022_stop_backfill markers cannot be forged on INSERT';
        END IF;
        RETURN NEW;
    END IF;

    -- TG_OP = 'UPDATE': is_legacy_0022_backfill is strictly immutable after Migration 0023
    IF NEW.is_legacy_0022_backfill IS DISTINCT FROM OLD.is_legacy_0022_backfill THEN
        RAISE EXCEPTION 'orbi_app.noca_executions.is_legacy_0022_backfill is immutable after Migration 0023';
    END IF;

    IF OLD.is_legacy_0022_backfill IS TRUE AND OLD.kill_switch_evidence ? 'legacy_0022_stop_backfill' THEN
        IF (NEW.kill_switch_evidence -> 'legacy_0022_stop_backfill') IS DISTINCT FROM (OLD.kill_switch_evidence -> 'legacy_0022_stop_backfill')
            OR (NEW.kill_switch_evidence -> 'legacy_0022_backfilled_at') IS DISTINCT FROM (OLD.kill_switch_evidence -> 'legacy_0022_backfilled_at')
        THEN
            RAISE EXCEPTION 'legacy_0022_stop_backfill evidence markers cannot be modified or removed on backfilled rows';
        END IF;
    ELSE
        IF NEW.kill_switch_evidence ? 'legacy_0022_stop_backfill'
            OR NEW.kill_switch_evidence ? 'legacy_0022_backfilled_at'
        THEN
            RAISE EXCEPTION 'kill_switch_evidence legacy_0022_stop_backfill markers cannot be forged';
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_noca_executions_legacy_marker_guard
    BEFORE INSERT OR UPDATE ON orbi_app.noca_executions
    FOR EACH ROW EXECUTE FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard();

-- =========================================================================
-- STEP 2 (F-02, F-04, F-05): Observation Ledger, Guard Trigger & Consumption Fn
-- =========================================================================
CREATE TABLE orbi_app.noca_observations (
    observation_id UUID PRIMARY KEY,
    execution_id UUID NOT NULL REFERENCES orbi_app.noca_executions(execution_id) ON DELETE RESTRICT,
    tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
    sandbox_id UUID NOT NULL REFERENCES orbi_app.noca_sandboxes(sandbox_id) ON DELETE RESTRICT,
    sandbox_name TEXT NOT NULL CHECK (btrim(sandbox_name) <> ''),
    noca_task_id TEXT NOT NULL CHECK (btrim(noca_task_id) <> ''),
    observation_kind TEXT NOT NULL,
    reported_state TEXT,
    noca_revision BIGINT CHECK (noca_revision IS NULL OR noca_revision >= 0),
    status_exit_code INTEGER NOT NULL,
    status_error_code TEXT,
    status_response_sha256 TEXT NOT NULL CHECK (status_response_sha256 ~ '^[0-9a-f]{64}$'),
    list_corroborated BOOLEAN NOT NULL DEFAULT FALSE,
    list_complete BOOLEAN NOT NULL DEFAULT FALSE,
    list_task_count INTEGER CHECK (list_task_count IS NULL OR list_task_count >= 0),
    list_response_sha256 TEXT CHECK (list_response_sha256 IS NULL OR list_response_sha256 ~ '^[0-9a-f]{64}$'),
    stop_operation_id UUID,
    observed_by_worker_id TEXT NOT NULL CHECK (btrim(observed_by_worker_id) <> ''),
    observed_lease_token UUID NOT NULL,
    observed_execution_version BIGINT NOT NULL CHECK (observed_execution_version >= 1),
    transport_source TEXT NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,                                     -- Producer external capture time (unsigned)
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),-- DB ingestion time (NEVER external query time)
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ,
    consumed_by_execution_version BIGINT CHECK (
        consumed_by_execution_version IS NULL OR consumed_by_execution_version >= 1
    ),
    evidence_payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(evidence_payload) = 'object'),
    CONSTRAINT ck_noca_observations_kind CHECK (
        observation_kind IN ('TASK_STATUS', 'DEFENSIVE_ABSENCE', 'CORROBORATED_ABSENCE')
    ),
    CONSTRAINT ck_noca_observations_transport_source CHECK (
        transport_source IN ('SUBPROCESS_NOCA_CLI', 'INJECTED_TEST_TRANSPORT')
    ),
    CONSTRAINT ck_noca_observations_state_by_kind CHECK (
        (
            observation_kind = 'TASK_STATUS'
            AND status_exit_code = 0
            AND status_error_code IS NULL
            AND list_corroborated = FALSE
            AND list_complete = FALSE
            AND list_task_count IS NULL
            AND list_response_sha256 IS NULL
            AND reported_state IN (
                'starting', 'running', 'awaiting_feedback', 'paused',
                'interrupted', 'completed', 'failed', 'stopped'
            )
        )
        OR (
            observation_kind = 'DEFENSIVE_ABSENCE'
            AND reported_state IS NULL
            AND noca_revision IS NULL
            AND status_exit_code = 4
            AND status_error_code = 'task_not_found'
            AND list_corroborated = FALSE
            AND list_complete = FALSE
            AND list_task_count IS NULL
            AND list_response_sha256 IS NULL
        )
        OR (
            observation_kind = 'CORROBORATED_ABSENCE'
            AND reported_state IS NULL
            AND noca_revision IS NULL
            AND status_exit_code = 4
            AND status_error_code = 'task_not_found'
            AND list_corroborated = TRUE
            AND list_complete = TRUE
            AND list_task_count IS NOT NULL
            AND list_response_sha256 IS NOT NULL
        )
    ),
    CONSTRAINT ck_noca_observations_timestamps_and_freshness CHECK (
        captured_at <= ingested_at + INTERVAL '5 seconds'
        AND (ingested_at - captured_at) <= INTERVAL '30 seconds'
        AND expires_at > ingested_at
        AND expires_at <= LEAST(captured_at, ingested_at) + INTERVAL '120 seconds'
    ),
    CONSTRAINT ck_noca_observations_consumed_pair CHECK (
        (consumed_at IS NULL AND consumed_by_execution_version IS NULL)
        OR (consumed_at IS NOT NULL AND consumed_by_execution_version IS NOT NULL)
    )
);

CREATE INDEX idx_noca_observations_exec_unconsumed
    ON orbi_app.noca_observations (execution_id, observation_kind, captured_at DESC)
    WHERE consumed_at IS NULL;

-- Row-level structural guard trigger (CREATE FUNCTION, SECURITY INVOKER, pinned search_path)
-- Does NOT protect against table owner (orbi_migrator) or PostgreSQL superusers (F-05).
CREATE FUNCTION orbi_app.fn_noca_observations_guard()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog, orbi_app
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.consumed_at IS NOT NULL OR NEW.consumed_by_execution_version IS NOT NULL THEN
            RAISE EXCEPTION 'orbi_app.noca_observations must be inserted unconsumed (consumed_at/version must be NULL)';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'orbi_app.noca_observations is append-only; DELETE is prohibited';
    END IF;
    IF OLD.consumed_at IS NOT NULL OR OLD.consumed_by_execution_version IS NOT NULL THEN
        RAISE EXCEPTION 'orbi_app.noca_observations row % is already consumed; reversal or reassignment prohibited', OLD.observation_id;
    END IF;
    IF NEW.consumed_at IS NULL OR NEW.consumed_by_execution_version IS NULL THEN
        RAISE EXCEPTION 'orbi_app.noca_observations UPDATE must atomically set both consumed_at and consumed_by_execution_version';
    END IF;
    IF NEW.consumed_at < OLD.ingested_at OR NEW.consumed_at > OLD.expires_at THEN
        RAISE EXCEPTION 'orbi_app.noca_observations consumed_at out of valid observation lifetime window';
    END IF;
    IF NEW.consumed_by_execution_version <> OLD.observed_execution_version + 1 THEN
        RAISE EXCEPTION 'orbi_app.noca_observations consumed_by_execution_version must equal observed_execution_version + 1';
    END IF;
    IF NEW.observation_id <> OLD.observation_id
        OR NEW.execution_id <> OLD.execution_id
        OR NEW.tenant_id <> OLD.tenant_id
        OR NEW.sandbox_id <> OLD.sandbox_id
        OR NEW.sandbox_name <> OLD.sandbox_name
        OR NEW.noca_task_id <> OLD.noca_task_id
        OR NEW.observation_kind <> OLD.observation_kind
        OR NEW.reported_state IS DISTINCT FROM OLD.reported_state
        OR NEW.noca_revision IS DISTINCT FROM OLD.noca_revision
        OR NEW.status_exit_code <> OLD.status_exit_code
        OR NEW.status_error_code IS DISTINCT FROM OLD.status_error_code
        OR NEW.status_response_sha256 <> OLD.status_response_sha256
        OR NEW.list_corroborated <> OLD.list_corroborated
        OR NEW.list_complete <> OLD.list_complete
        OR NEW.list_task_count IS DISTINCT FROM OLD.list_task_count
        OR NEW.list_response_sha256 IS DISTINCT FROM OLD.list_response_sha256
        OR NEW.stop_operation_id IS DISTINCT FROM OLD.stop_operation_id
        OR NEW.observed_by_worker_id <> OLD.observed_by_worker_id
        OR NEW.observed_lease_token <> OLD.observed_lease_token
        OR NEW.observed_execution_version <> OLD.observed_execution_version
        OR NEW.transport_source <> OLD.transport_source
        OR NEW.captured_at <> OLD.captured_at
        OR NEW.ingested_at <> OLD.ingested_at
        OR NEW.expires_at <> OLD.expires_at
        OR NEW.evidence_payload <> OLD.evidence_payload
    THEN
        RAISE EXCEPTION 'orbi_app.noca_observations evidence and identity columns are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_noca_observations_guard
    BEFORE INSERT OR UPDATE OR DELETE ON orbi_app.noca_observations
    FOR EACH ROW EXECUTE FUNCTION orbi_app.fn_noca_observations_guard();

-- Sole SECURITY DEFINER function in repository (CREATE FUNCTION, hardened search_path = pg_catalog, orbi_app)
-- Owned by orbi_migrator (never orbi_app_runtime); exclusive runtime consumption path!
CREATE FUNCTION orbi_app.consume_noca_observation(
    p_observation_id UUID,
    p_execution_id UUID,
    p_tenant_id UUID,
    p_sandbox_id UUID,
    p_noca_task_id TEXT,
    p_expected_kind TEXT,
    p_expected_reported_states TEXT[],       -- NULL for absence kinds; non-NULL for TASK_STATUS
    p_expected_stop_op_id UUID,              -- Non-NULL iff status='STOPPING'; NULL otherwise
    p_worker_id TEXT,
    p_lease_token UUID,
    p_execution_version BIGINT,
    p_required_transport_source TEXT,
    p_max_age_seconds DOUBLE PRECISION,
    p_min_captured_at TIMESTAMPTZ            -- Non-NULL for CORROBORATED_ABSENCE (= grace_anchor + grace_seconds)
)
RETURNS TABLE (
    observation_id UUID,
    reported_state TEXT,
    noca_revision BIGINT,
    captured_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ,
    list_task_count INTEGER,
    status_response_sha256 TEXT,
    list_response_sha256 TEXT
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, orbi_app
AS $$
DECLARE
    v_now TIMESTAMPTZ := pg_catalog.clock_timestamp();
BEGIN
    IF p_expected_kind NOT IN ('TASK_STATUS', 'DEFENSIVE_ABSENCE', 'CORROBORATED_ABSENCE')
        OR p_max_age_seconds IS NULL
        OR p_max_age_seconds <= 0
        OR p_max_age_seconds > 120
        OR p_execution_version IS NULL
        OR p_execution_version < 1
    THEN
        RETURN;
    END IF;

    RETURN QUERY
    UPDATE orbi_app.noca_observations AS obs
    SET consumed_at = v_now,
        consumed_by_execution_version = p_execution_version + 1
    WHERE obs.observation_id = p_observation_id
      AND obs.execution_id = p_execution_id
      AND obs.tenant_id = p_tenant_id
      AND obs.sandbox_id = p_sandbox_id
      AND obs.noca_task_id = p_noca_task_id
      AND obs.observation_kind = p_expected_kind
      AND (
          (p_expected_reported_states IS NULL AND obs.reported_state IS NULL)
          OR (p_expected_reported_states IS NOT NULL AND obs.reported_state = ANY(p_expected_reported_states))
      )
      AND obs.stop_operation_id IS NOT DISTINCT FROM p_expected_stop_op_id
      AND obs.observed_by_worker_id = p_worker_id
      AND obs.observed_lease_token = p_lease_token
      AND obs.observed_execution_version = p_execution_version
      AND obs.transport_source = p_required_transport_source
      AND obs.consumed_at IS NULL
      AND obs.expires_at > v_now
      AND (v_now - obs.captured_at) <= (p_max_age_seconds * pg_catalog.make_interval(secs => 1))
      AND (p_min_captured_at IS NULL OR obs.captured_at >= p_min_captured_at)
    RETURNING
        obs.observation_id,
        obs.reported_state,
        obs.noca_revision,
        obs.captured_at,
        obs.ingested_at,
        obs.list_task_count,
        obs.status_response_sha256,
        obs.list_response_sha256;
END;
$$;

-- =========================================================================
-- STEP 3 (F-03): FK & Explicit Named CHECK Constraints on orbi_app.noca_executions
-- =========================================================================
ALTER TABLE orbi_app.noca_executions
    ADD CONSTRAINT fk_noca_executions_terminal_observation
        FOREIGN KEY (terminal_observation_id)
        REFERENCES orbi_app.noca_observations(observation_id) ON DELETE RESTRICT,
    ADD CONSTRAINT ck_noca_executions_idempotency_pair CHECK (
        (idempotency_key IS NULL AND request_fingerprint IS NULL)
        OR (
            idempotency_key IS NOT NULL AND btrim(idempotency_key) <> ''
            AND request_fingerprint IS NOT NULL AND btrim(request_fingerprint) <> ''
        )
    ),
    ADD CONSTRAINT ck_noca_executions_lookup_failure_nonneg CHECK (lookup_failure_count >= 0),
    ADD CONSTRAINT ck_noca_executions_queued_query_nonblank CHECK (
        queued_query IS NULL OR btrim(queued_query) <> ''
    ),
    ADD CONSTRAINT ck_noca_executions_launch_provenance CHECK (
        launch_provenance IN ('UNKNOWN', 'CLAIMED_NOT_LAUNCHED', 'LAUNCH_ATTEMPTED', 'LAUNCH_CONFIRMED')
    ),
    ADD CONSTRAINT ck_noca_executions_provenance_timestamp_consistency CHECK (
        (launch_provenance = 'LAUNCH_ATTEMPTED' AND launch_attempted_at IS NOT NULL)
        OR (launch_provenance = 'CLAIMED_NOT_LAUNCHED' AND launch_attempted_at IS NULL)
        OR (launch_provenance = 'UNKNOWN' AND launch_attempted_at IS NULL)
        OR (launch_provenance = 'LAUNCH_CONFIRMED')
    ),
    ADD CONSTRAINT ck_noca_executions_terminal_no_queued_query CHECK (
        status NOT IN ('COMPLETED', 'FAILED', 'STOPPED') OR queued_query IS NULL
    ),
    ADD CONSTRAINT ck_noca_executions_stopping_has_op_id CHECK (
        status <> 'STOPPING' OR active_stop_operation_id IS NOT NULL
    ),
    -- F-03: Every STOPPING row must carry a non-NONE kill_switch_state (STOP_REQUESTED or higher)
    ADD CONSTRAINT ck_noca_executions_stopping_has_kill_switch CHECK (
        status <> 'STOPPING' OR kill_switch_state <> 'NONE'
    ),
    -- F-05: Only pre-0023 backfilled rows may ever carry launch_provenance = 'UNKNOWN'
    ADD CONSTRAINT ck_noca_executions_unknown_only_legacy CHECK (
        launch_provenance <> 'UNKNOWN' OR is_legacy_0022_backfill = TRUE
    );

-- =========================================================================
-- STEP 4 (F-04): Partial Indexes & Single-Use noca_consumed_grants Table
-- =========================================================================
CREATE UNIQUE INDEX uq_noca_executions_tenant_idempotency_key
    ON orbi_app.noca_executions (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_noca_executions_stopping_recovery
    ON orbi_app.noca_executions (lease_expires_at ASC NULLS FIRST, next_reconcile_after ASC NULLS FIRST, created_at ASC)
    WHERE status = 'STOPPING';

CREATE INDEX idx_noca_executions_reconcile_claimable
    ON orbi_app.noca_executions (
        lease_expires_at ASC NULLS FIRST,
        next_reconcile_after ASC NULLS FIRST,
        last_polled_at ASC NULLS FIRST,
        created_at ASC
    )
    WHERE status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED');

CREATE INDEX idx_noca_executions_queued_query_retention
    ON orbi_app.noca_executions (created_at ASC)
    WHERE queued_query IS NOT NULL;

CREATE TABLE orbi_app.noca_consumed_grants (
    grant_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
    user_id UUID NOT NULL REFERENCES orbi_app.users(user_id) ON DELETE RESTRICT,
    action TEXT NOT NULL,
    resource_id UUID NOT NULL,
    request_fingerprint TEXT NOT NULL,
    idempotency_key TEXT,
    key_id TEXT NOT NULL,
    issued_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),
    CONSTRAINT ck_noca_consumed_grants_action CHECK (
        action IN (
            'noca.target.register', 'noca.sandbox.register', 'noca.execution.request',
            'noca.execution.pause', 'noca.execution.stop', 'noca.execution.scrub_query',
            'noca.execution.reconcile_observe', 'noca.execution.reconcile_resume',
            'noca.execution.read_live', 'noca.hil.respond'
        )
    ),
    CONSTRAINT ck_noca_consumed_grants_fingerprint_nonblank CHECK (btrim(request_fingerprint) <> ''),
    CONSTRAINT ck_noca_consumed_grants_idemp_nonblank CHECK (
        idempotency_key IS NULL OR btrim(idempotency_key) <> ''
    ),
    CONSTRAINT ck_noca_consumed_grants_key_id_nonblank CHECK (btrim(key_id) <> ''),
    CONSTRAINT ck_noca_consumed_grants_window CHECK (
        expires_at > issued_at AND (expires_at - issued_at) <= INTERVAL '300 seconds'
    )
);

CREATE INDEX idx_noca_consumed_grants_expires_at
    ON orbi_app.noca_consumed_grants (expires_at ASC);

CREATE INDEX idx_noca_consumed_grants_tenant_consumed
    ON orbi_app.noca_consumed_grants (tenant_id, consumed_at DESC);

-- =========================================================================
-- STEP 5 (F-02, F-05): Executable Privilege, Column-ACL, Sequence-ACL & Grant-Option Hardening
-- =========================================================================
REVOKE ALL ON SCHEMA orbi_app FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_observations FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_consumed_grants FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_executions FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_desktop_targets FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_sandboxes FROM PUBLIC;
REVOKE ALL ON TABLE orbi_app.noca_hil_requests FROM PUBLIC;
REVOKE ALL ON FUNCTION orbi_app.fn_noca_observations_guard() FROM PUBLIC;
REVOKE ALL ON FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard() FROM PUBLIC;
REVOKE ALL ON FUNCTION orbi_app.consume_noca_observation(
    UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ
) FROM PUBLIC;

DO $$
DECLARE
    v_role RECORD;
    v_seq RECORD;
    v_schema_owner NAME;
    v_obs_owner NAME;
    v_exec_owner NAME;
    v_grants_owner NAME;
    v_targets_owner NAME;
    v_sandboxes_owner NAME;
    v_hil_owner NAME;
    v_fn_owner NAME;
BEGIN
    SELECT pg_catalog.pg_get_userbyid(nspowner) INTO v_schema_owner
    FROM pg_catalog.pg_namespace WHERE nspname = 'orbi_app';

    SELECT tableowner INTO v_obs_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_observations';

    SELECT tableowner INTO v_exec_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_executions';

    SELECT tableowner INTO v_grants_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_consumed_grants';

    SELECT tableowner INTO v_targets_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_desktop_targets';

    SELECT tableowner INTO v_sandboxes_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_sandboxes';

    SELECT tableowner INTO v_hil_owner
    FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_hil_requests';

    SELECT pg_catalog.pg_get_userbyid(proowner) INTO v_fn_owner
    FROM pg_catalog.pg_proc
    WHERE oid = 'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)'::regprocedure;

    FOR v_role IN
        SELECT rolname
        FROM pg_catalog.pg_roles
        WHERE NOT rolsuper
          AND rolname NOT IN (
              v_schema_owner, v_obs_owner, v_exec_owner, v_grants_owner,
              v_targets_owner, v_sandboxes_owner, v_hil_owner, current_user
          )
          AND rolname NOT LIKE 'pg_%'
    LOOP
        EXECUTE format('REVOKE CREATE ON SCHEMA orbi_app FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON SCHEMA orbi_app FROM %I', v_role.rolname);
        EXECUTE format('REVOKE ALL ON TABLE orbi_app.noca_observations FROM %I', v_role.rolname);
        EXECUTE format('REVOKE TRUNCATE ON TABLE orbi_app.noca_executions FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_executions FROM %I', v_role.rolname);
        EXECUTE format('REVOKE UPDATE, TRUNCATE ON TABLE orbi_app.noca_consumed_grants FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_consumed_grants FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_desktop_targets FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_sandboxes FROM %I', v_role.rolname);
        EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_hil_requests FROM %I', v_role.rolname);
    END LOOP;

    FOR v_seq IN
        SELECT n.nspname AS seq_schema, c.relname AS seq_name
        FROM pg_catalog.pg_depend AS d
        JOIN pg_catalog.pg_class AS c ON c.oid = d.objid AND c.relkind = 'S'
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE d.refobjid IN (
            'orbi_app.noca_observations'::regclass,
            'orbi_app.noca_executions'::regclass,
            'orbi_app.noca_consumed_grants'::regclass,
            'orbi_app.noca_desktop_targets'::regclass,
            'orbi_app.noca_sandboxes'::regclass,
            'orbi_app.noca_hil_requests'::regclass
        )
          AND d.deptype IN ('a', 'i')
    LOOP
        EXECUTE format('REVOKE ALL ON SEQUENCE %I.%I FROM PUBLIC', v_seq.seq_schema, v_seq.seq_name);
    END LOOP;

    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'orbi_app_runtime') THEN
        IF 'orbi_app_runtime' IN (
            v_schema_owner, v_obs_owner, v_exec_owner, v_grants_owner,
            v_targets_owner, v_sandboxes_owner, v_hil_owner, v_fn_owner
        ) THEN
            RAISE EXCEPTION 'Ownership violation (F-05): orbi_app_runtime must NOT own schema orbi_app, NOCA tables, or consume_noca_observation';
        END IF;

        EXECUTE 'GRANT USAGE ON SCHEMA orbi_app TO orbi_app_runtime';
        EXECUTE 'REVOKE CREATE ON SCHEMA orbi_app FROM orbi_app_runtime';
        EXECUTE 'REVOKE ALL ON TABLE orbi_app.noca_observations FROM orbi_app_runtime';
        EXECUTE 'GRANT SELECT, INSERT ON TABLE orbi_app.noca_observations TO orbi_app_runtime';
        EXECUTE 'REVOKE ALL ON TABLE orbi_app.noca_consumed_grants FROM orbi_app_runtime';
        EXECUTE 'GRANT SELECT, INSERT, DELETE ON TABLE orbi_app.noca_consumed_grants TO orbi_app_runtime';
        EXECUTE 'REVOKE TRUNCATE ON TABLE orbi_app.noca_executions FROM orbi_app_runtime';
        EXECUTE 'GRANT EXECUTE ON FUNCTION orbi_app.consume_noca_observation(UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ) TO orbi_app_runtime';

        IF pg_catalog.has_schema_privilege('orbi_app_runtime', 'orbi_app', 'CREATE') THEN
            RAISE EXCEPTION 'Privilege violation (F-02): orbi_app_runtime retains effective CREATE on schema orbi_app';
        END IF;
        IF pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'UPDATE')
            OR pg_catalog.has_any_column_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'UPDATE')
            OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'DELETE')
            OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'TRUNCATE')
            OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_consumed_grants', 'UPDATE')
            OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_consumed_grants', 'TRUNCATE')
            OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_executions', 'TRUNCATE')
        THEN
            RAISE EXCEPTION 'Privilege violation (F-02): orbi_app_runtime retains prohibited table or column privileges on NOCA tables';
        END IF;
    END IF;
END;
$$;
```

### 11.2 Exact `downgrade()` SQL, Evidence-Destruction Prohibition & Human Recovery Procedure

> **CRITICAL EVIDENCE-DESTRUCTION WARNING & PRODUCTION ROLLBACK PROHIBITION:**
> Executing `downgrade()` permanently drops `orbi_app.noca_observations`, `orbi_app.noca_consumed_grants`, `terminal_observation_id`, `active_stop_operation_id`, `launch_provenance`, `is_legacy_0022_backfill`, and `idempotency_key`—**irreversibly destroying tamper-evident observation evidence, legacy backfill provenance, and single-use grant replay history.**
> - **Automatic production rollback via `alembic downgrade` is STRICTLY PROHIBITED** wherever it would discard evidence.
> - **Mandatory Human-Controlled Recovery Procedure:**
>   1. Prefer **forward-fix migrations** over `downgrade()` in any non-disposable environment.
>   2. If an incident commander explicitly authorizes an emergency downgrade: halt Orbi writers, confirm zero active/`STOPPING` executions, export `orbi_app.noca_observations`, `orbi_app.noca_consumed_grants`, and `orbi_app.noca_executions` (plus full DB snapshot) to immutable archival storage with verified SHA-256 manifests, record incident sign-off, and only then execute `downgrade()`.
>   3. Automated `downgrade()` testing is permitted **exclusively** against ephemeral disposable test databases (`orbi_noca_p2_test_<uuid8>`, §14.1).

```sql
DROP INDEX IF EXISTS orbi_app.idx_noca_consumed_grants_tenant_consumed;
DROP INDEX IF EXISTS orbi_app.idx_noca_consumed_grants_expires_at;
DROP TABLE IF EXISTS orbi_app.noca_consumed_grants;

DROP INDEX IF EXISTS orbi_app.idx_noca_executions_queued_query_retention;
DROP INDEX IF EXISTS orbi_app.idx_noca_executions_reconcile_claimable;
DROP INDEX IF EXISTS orbi_app.idx_noca_executions_stopping_recovery;
DROP INDEX IF EXISTS orbi_app.uq_noca_executions_tenant_idempotency_key;

ALTER TABLE orbi_app.noca_executions
    DROP CONSTRAINT IF EXISTS ck_noca_executions_unknown_only_legacy,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_stopping_has_kill_switch,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_stopping_has_op_id,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_terminal_no_queued_query,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_provenance_timestamp_consistency,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_launch_provenance,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_queued_query_nonblank,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_lookup_failure_nonneg,
    DROP CONSTRAINT IF EXISTS ck_noca_executions_idempotency_pair,
    DROP CONSTRAINT IF EXISTS fk_noca_executions_terminal_observation;

DROP TRIGGER IF EXISTS trg_noca_executions_legacy_marker_guard ON orbi_app.noca_executions;
DROP FUNCTION IF EXISTS orbi_app.fn_noca_executions_legacy_marker_guard();

ALTER TABLE orbi_app.noca_executions
    DROP COLUMN IF EXISTS is_legacy_0022_backfill,
    DROP COLUMN IF EXISTS next_reconcile_after,
    DROP COLUMN IF EXISTS lookup_failure_count,
    DROP COLUMN IF EXISTS terminal_observation_id,
    DROP COLUMN IF EXISTS active_stop_operation_id,
    DROP COLUMN IF EXISTS visibility_grace_anchor_at,
    DROP COLUMN IF EXISTS launch_attempted_at,
    DROP COLUMN IF EXISTS launch_provenance,
    DROP COLUMN IF EXISTS queued_query,
    DROP COLUMN IF EXISTS request_fingerprint,
    DROP COLUMN IF EXISTS idempotency_key;

DROP FUNCTION IF EXISTS orbi_app.consume_noca_observation(
    UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ
);
DROP TRIGGER IF EXISTS trg_noca_observations_guard ON orbi_app.noca_observations;
DROP FUNCTION IF EXISTS orbi_app.fn_noca_observations_guard();
DROP INDEX IF EXISTS orbi_app.idx_noca_observations_exec_unconsumed;
DROP TABLE IF EXISTS orbi_app.noca_observations;
```

### 11.3 Complete Migration `0023` Object Inventory

| Object Name | Table / Scope | Security / Owner / `search_path` | Created in `upgrade()` | Dropped in `downgrade()` |
| :--- | :--- | :--- | :---: | :---: |
| `fk_noca_executions_terminal_observation` | `noca_executions` | `ON DELETE RESTRICT` | YES | YES |
| `ck_noca_executions_idempotency_pair` | `noca_executions` | Symmetric NULL / non-NULL | YES | YES |
| `ck_noca_executions_lookup_failure_nonneg` | `noca_executions` | `>= 0` | YES | YES |
| `ck_noca_executions_queued_query_nonblank` | `noca_executions` | `NULL` or non-blank | YES | YES |
| `ck_noca_executions_launch_provenance` | `noca_executions` | 4-value enum CHECK | YES | YES |
| `ck_noca_executions_provenance_timestamp_consistency` | `noca_executions` | Provenance/timestamp invariant | YES | YES |
| `ck_noca_executions_terminal_no_queued_query` | `noca_executions` | Terminal rows `queued_query IS NULL` | YES | YES |
| `ck_noca_executions_stopping_has_op_id` *(F-03)* | `noca_executions` | After Step 1b `gen_random_uuid()` backfill | YES | YES |
| `ck_noca_executions_stopping_has_kill_switch` *(F-03)* | `noca_executions` | `status <> 'STOPPING' OR kill_switch_state <> 'NONE'` | YES | YES |
| `ck_noca_executions_unknown_only_legacy` *(F-05)* | `noca_executions` | `launch_provenance <> 'UNKNOWN' OR is_legacy_0022_backfill = TRUE` | YES | YES |
| `trg_noca_executions_legacy_marker_guard` + `fn_noca_executions_legacy_marker_guard()` *(F-05)* | `noca_executions` | `CREATE FUNCTION`, `SECURITY INVOKER`, owned by `orbi_migrator`, `SET search_path = pg_catalog, orbi_app`, attached AFTER Step 1b | YES | YES |
| `ck_noca_observations_kind` / `_transport_source` / `_state_by_kind` / `_timestamps_and_freshness` / `_consumed_pair` | `noca_observations` | 5 table CHECKs (tightened `list_task_count`/`noca_revision`) | YES | YES (`DROP TABLE`) |
| `trg_noca_observations_guard` + `fn_noca_observations_guard()` | `noca_observations` | `CREATE FUNCTION`, `SECURITY INVOKER`, owned by `orbi_migrator`, `SET search_path = pg_catalog, orbi_app` | YES | YES |
| `orbi_app.consume_noca_observation(...)` *(sole `SECURITY DEFINER` function in repo)* | `orbi_app` schema | `CREATE FUNCTION`, `SECURITY DEFINER`, owned by `orbi_migrator`, `SET search_path = pg_catalog, orbi_app`, `GRANT EXECUTE TO orbi_app_runtime` | YES | YES |
| `ck_noca_consumed_grants_action` / `_fingerprint_nonblank` / `_idemp_nonblank` / `_key_id_nonblank` / `_window` | `noca_consumed_grants` | 5 table CHECKs | YES | YES (`DROP TABLE`) |

### 11.4 Fail-Closed DDL & Schema-Drift Policy (F-04)
- `CREATE TABLE IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`, and `CREATE OR REPLACE FUNCTION` **do NOT validate** existing types, constraints, ownership, `prosecdef`, or `proconfig`—they silently mask drift.
- Migration `0023` strictly uses `CREATE TABLE`, `ADD COLUMN`, `CREATE INDEX`, and `CREATE FUNCTION` (zero DDL `IF NOT EXISTS`, zero `CREATE OR REPLACE`), preceded by Step 0 asserting all 4 baseline `0022` tables and 15 baseline columns exist while zero `0023` tables, columns, constraints, indexes, functions, or triggers pre-exist. Any drift aborts and rolls back the entire single-transaction DDL migration immediately.

### 11.5 Mandatory Role Provisioning, Full F-02 Least-Privilege Audit SQL & 30-Second Drift Verification (F-02, F-05, B-2)

1. **Step A — Pre-Migration Cluster Role Bootstrap (DBA / Infrastructure Provisioner):**
   ```sql
   -- Trusted owner/migration role (inside trusted admin boundary per F-05; non-superuser)
   CREATE ROLE orbi_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '<secret>';
   -- Untrusted-at-DB-layer least-privilege runtime role (NOINHERIT prevents silent parent-role privilege leaks)
   CREATE ROLE orbi_app_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '<secret>';

   ALTER SCHEMA orbi_app OWNER TO orbi_migrator;
   REVOKE ALL ON SCHEMA orbi_app FROM PUBLIC;
   GRANT USAGE ON SCHEMA orbi_app TO orbi_app_runtime;

   ALTER TABLE orbi_app.noca_desktop_targets OWNER TO orbi_migrator;
   ALTER TABLE orbi_app.noca_sandboxes OWNER TO orbi_migrator;
   ALTER TABLE orbi_app.noca_executions OWNER TO orbi_migrator;
   ALTER TABLE orbi_app.noca_hil_requests OWNER TO orbi_migrator;

   -- Runtime grants WITHOUT GRANT OPTION (noca_observations and noca_consumed_grants bound in Migration 0023 Step 5)
   GRANT SELECT, INSERT, UPDATE, DELETE ON orbi_app.noca_desktop_targets, orbi_app.noca_sandboxes,
         orbi_app.noca_executions, orbi_app.noca_hil_requests TO orbi_app_runtime;

   ALTER DEFAULT PRIVILEGES FOR ROLE orbi_migrator IN SCHEMA orbi_app
       REVOKE ALL ON TABLES FROM PUBLIC;
   ALTER DEFAULT PRIVILEGES FOR ROLE orbi_migrator IN SCHEMA orbi_app
       REVOKE ALL ON SEQUENCES FROM PUBLIC;
   ALTER DEFAULT PRIVILEGES FOR ROLE orbi_migrator IN SCHEMA orbi_app
       REVOKE ALL ON FUNCTIONS FROM PUBLIC;
   ALTER DEFAULT PRIVILEGES FOR ROLE orbi_migrator IN SCHEMA orbi_app
       REVOKE UPDATE, DELETE, TRUNCATE ON TABLES FROM orbi_app_runtime;
   ```
2. **Step B — Run `alembic upgrade head` AS `orbi_migrator`:** Executes Migration `0023` Steps 0–5 inside one transaction.
3. **Step C — Fail-Closed Startup & 30-Second Periodic Privilege-Drift Verification (`verify_noca_db_privilege_contract` — F-02, F-05, B-2):**
   - **Execution Cadence:** Runs synchronously during `OrbiRuntimeContainer.start()` (any `FALSE`/`NULL` raises `NocaPrivilegeContractError`, aborting startup) **AND** repeats every **`30.0` seconds** (`noca_privilege_audit_interval_seconds = 30.0`) inside Plane 2's supervision loop.
   - **Drift Failure Semantics (30-Second Periodic Check — Latched Fail-Closed):** If any boolean check flips to `FALSE` or `NULL` (or catalog query fails or is incomplete) at startup or runtime:
     1. Immediately sets `noca_db_least_privilege_verified = False` and **permanently latches `drift_latched = True`** for the process lifetime. **The 30-second monitor MUST NEVER auto-restore readiness after a failed or incomplete audit** (requires operator investigation and clean process restart!).
     2. Transitions container readiness to `ready = False` (`degraded_components: ["noca_privilege_audit"]`).
     3. Halts Plane 3 dispatch and ordinary reconciliation mutations (`NocaPrivilegeContractError`).
     4. Emits `ERROR` log (`noca.security.privilege_drift_detected`, naming the failed check keys) and durable MOD-15 audit event (`noca.security.privilege_drift_detected`, outcome `FAILURE`).
   - **Complete Verification SQL (Covers `PUBLIC` Grants, `WITH GRANT OPTION`, Column ACLs, Table-Linked Sequence ACLs, Function Ownership/Security, Hardened `proconfig` Validator & Trigger State):**
   ```sql
   WITH target_fns AS (
       SELECT
           p.oid,
           p.prosecdef,
           pg_catalog.pg_get_userbyid(p.proowner) AS fn_owner,
           p.proacl,
           (
               SELECT
                   COUNT(*) FILTER (WHERE cfg.setting LIKE 'search_path=%') = 1
                   AND BOOL_AND(
                       cfg.setting !~ '\Asearch_path='
                       OR (
                           cfg.setting !~ E'[\r\n]'
                           AND cfg.setting ~ '\Asearch_path=[ \t]*(?:pg_catalog|"pg_catalog")[ \t]*,[ \t]*(?:orbi_app|"orbi_app")[ \t]*\Z'
                       )
                   )
               FROM pg_catalog.unnest(COALESCE(p.proconfig, ARRAY[]::text[])) AS cfg(setting)
           ) AS has_exact_hardened_search_path
       FROM pg_catalog.pg_proc AS p
       WHERE p.oid IN (
           'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)'::regprocedure,
           'orbi_app.fn_noca_observations_guard()'::regprocedure,
           'orbi_app.fn_noca_executions_legacy_marker_guard()'::regprocedure
       )
   ),
   noca_tables AS (
       SELECT c.oid AS tbl_oid, c.relname, c.relacl, pg_catalog.pg_get_userbyid(c.relowner) AS tbl_owner
       FROM pg_catalog.pg_class AS c
       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
       WHERE n.nspname = 'orbi_app'
         AND c.relkind = 'r'
         AND c.relname IN (
             'noca_observations', 'noca_executions', 'noca_consumed_grants',
             'noca_desktop_targets', 'noca_sandboxes', 'noca_hil_requests'
         )
   ),
   linked_sequences AS (
       SELECT c.oid AS seq_oid, c.relacl AS seq_acl, pg_catalog.pg_get_userbyid(c.relowner) AS seq_owner, d.refobjid AS parent_tbl_oid
       FROM pg_catalog.pg_depend AS d
       JOIN pg_catalog.pg_class AS c ON c.oid = d.objid AND c.relkind = 'S'
       WHERE d.refobjid IN (SELECT tbl_oid FROM noca_tables)
         AND d.deptype IN ('a', 'i')
   )
   SELECT
       -- 1. Role & Non-Ownership across schema & all 6 NOCA tables (F-05 Trusted-Owner Boundary)
       (SELECT NOT r.rolsuper AND NOT r.rolinherit FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user) AS is_non_super_noinherit,
       (SELECT pg_catalog.pg_get_userbyid(n.nspowner) <> current_user FROM pg_catalog.pg_namespace AS n WHERE n.nspname = 'orbi_app') AS does_not_own_schema,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_observations'), FALSE) AS does_not_own_observations,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_executions'), FALSE) AS does_not_own_executions,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_consumed_grants'), FALSE) AS does_not_own_consumed_grants,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_desktop_targets'), FALSE) AS does_not_own_desktop_targets,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_sandboxes'), FALSE) AS does_not_own_sandboxes,
       COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_hil_requests'), FALSE) AS does_not_own_hil_requests,

       -- 2. Effective Table & Schema Privileges for current_user (Direct + Inherited)
       NOT pg_catalog.has_schema_privilege(current_user, 'orbi_app', 'CREATE') AS no_schema_create,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'UPDATE') AS no_obs_table_update,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'DELETE') AS no_obs_table_delete,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'TRUNCATE') AS no_obs_table_truncate,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'REFERENCES') AS no_obs_table_references,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'TRIGGER') AS no_obs_table_trigger,
       pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'SELECT') AS has_obs_select,
       pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'INSERT') AS has_obs_insert,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_consumed_grants', 'UPDATE')
           AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_consumed_grants', 'TRUNCATE') AS no_grants_table_update_or_truncate,
       NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_executions', 'TRUNCATE') AS no_exec_table_truncate,

       -- 3. Column ACLs (F-02: prevents column-level UPDATE bypass on noca_observations)
       NOT pg_catalog.has_any_column_privilege(current_user, 'orbi_app.noca_observations', 'UPDATE') AS no_obs_column_update,
       NOT EXISTS (
           SELECT 1
           FROM pg_catalog.pg_attribute AS a
           WHERE a.attrelid = 'orbi_app.noca_observations'::regclass
             AND a.attnum > 0
             AND NOT a.attisdropped
             AND a.attacl IS NOT NULL
       ) AS no_obs_custom_column_acls,

       -- 4. Complete PUBLIC Grants Audit across schema, all 6 NOCA tables, and all 3 functions (F-02)
       NOT pg_catalog.has_schema_privilege('public', 'orbi_app', 'CREATE')
           AND NOT pg_catalog.has_schema_privilege('public', 'orbi_app', 'USAGE') AS public_lacks_schema_privs,
       NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'SELECT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'INSERT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'UPDATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'DELETE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'TRUNCATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'REFERENCES')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'TRIGGER') AS public_lacks_obs_privs,
       NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'SELECT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'INSERT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'UPDATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'DELETE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'TRUNCATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'REFERENCES')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'TRIGGER') AS public_lacks_grants_privs,
       NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'SELECT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'INSERT')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'UPDATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'DELETE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'TRUNCATE')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'REFERENCES')
           AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'TRIGGER') AS public_lacks_exec_privs,
       NOT EXISTS (
           SELECT 1
           FROM noca_tables AS nt
           WHERE nt.relname IN ('noca_desktop_targets', 'noca_sandboxes', 'noca_hil_requests')
             AND (
                 pg_catalog.has_table_privilege('public', nt.tbl_oid, 'SELECT')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'INSERT')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'UPDATE')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'DELETE')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'TRUNCATE')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'REFERENCES')
                 OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'TRIGGER')
             )
       ) AS public_lacks_other_noca_table_privs,
       NOT pg_catalog.has_function_privilege(
           'public',
           'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)',
           'EXECUTE'
       ) AS public_lacks_consume_execute,
       NOT pg_catalog.has_function_privilege('public', 'orbi_app.fn_noca_observations_guard()', 'EXECUTE')
           AND NOT pg_catalog.has_function_privilege('public', 'orbi_app.fn_noca_executions_legacy_marker_guard()', 'EXECUTE') AS public_lacks_guard_execute,

       -- 5. WITH GRANT OPTION Audit (current_user, PUBLIC, or any usable parent role)
       NOT EXISTS (
           SELECT 1
           FROM pg_catalog.pg_namespace AS n,
                LATERAL pg_catalog.aclexplode(COALESCE(n.nspacl, ARRAY[]::aclitem[])) AS acl
           WHERE n.nspname = 'orbi_app'
             AND (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
             AND acl.is_grantable
       ) AS no_schema_grant_options,
       NOT EXISTS (
           SELECT 1
           FROM noca_tables AS nt,
                LATERAL pg_catalog.aclexplode(COALESCE(nt.relacl, ARRAY[]::aclitem[])) AS acl
           WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
             AND acl.is_grantable
       ) AS no_table_grant_options,
       NOT EXISTS (
           SELECT 1
           FROM target_fns AS tf,
                LATERAL pg_catalog.aclexplode(COALESCE(tf.proacl, ARRAY[]::aclitem[])) AS acl
           WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
             AND acl.is_grantable
       ) AS no_function_grant_options,

       -- 6. Table-Linked Sequence ACL Audit across all 6 NOCA tables
       NOT EXISTS (
           SELECT 1
           FROM linked_sequences AS ls
           WHERE ls.seq_owner = current_user
              OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'USAGE')
              OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'UPDATE')
              OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'SELECT')
              OR (
                  ls.parent_tbl_oid = 'orbi_app.noca_observations'::regclass
                  AND (
                      pg_catalog.has_sequence_privilege(current_user, ls.seq_oid, 'UPDATE')
                      OR pg_catalog.has_sequence_privilege(current_user, ls.seq_oid, 'USAGE')
                  )
              )
              OR EXISTS (
                  SELECT 1
                  FROM pg_catalog.aclexplode(COALESCE(ls.seq_acl, ARRAY[]::aclitem[])) AS acl
                  WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
                    AND acl.is_grantable
              )
       ) AS linked_sequences_clean,

       -- 7. Exact Function Ownership/Security/proconfig & Trigger OID/tgfoid/tgtype Verification
       pg_catalog.has_function_privilege(
           current_user,
           'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)',
           'EXECUTE'
       ) AS has_consume_execute,
       COALESCE((
           SELECT tf.prosecdef
               AND tf.fn_owner <> current_user
               AND tf.has_exact_hardened_search_path
           FROM target_fns AS tf
           WHERE tf.oid = 'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)'::regprocedure
       ), FALSE) AS consume_fn_hardened,
       COALESCE((
           SELECT (NOT tf.prosecdef)
               AND tf.fn_owner <> current_user
               AND tf.has_exact_hardened_search_path
           FROM target_fns AS tf
           WHERE tf.oid = 'orbi_app.fn_noca_observations_guard()'::regprocedure
       ), FALSE) AS obs_guard_fn_hardened,
       COALESCE((
           SELECT (NOT tf.prosecdef)
               AND tf.fn_owner <> current_user
               AND tf.has_exact_hardened_search_path
           FROM target_fns AS tf
           WHERE tf.oid = 'orbi_app.fn_noca_executions_legacy_marker_guard()'::regprocedure
       ), FALSE) AS legacy_guard_fn_hardened,
       EXISTS (
           SELECT 1
           FROM pg_catalog.pg_trigger AS t
           WHERE t.tgrelid = 'orbi_app.noca_observations'::regclass
             AND t.tgname = 'trg_noca_observations_guard'
             AND t.tgfoid = 'orbi_app.fn_noca_observations_guard()'::regprocedure
             AND t.tgenabled = 'O'
             AND NOT t.tgisinternal
             AND (t.tgtype & 31) = 31
       ) AS obs_guard_trigger_exact,
       EXISTS (
           SELECT 1
           FROM pg_catalog.pg_trigger AS t
           WHERE t.tgrelid = 'orbi_app.noca_executions'::regclass
             AND t.tgname = 'trg_noca_executions_legacy_marker_guard'
             AND t.tgfoid = 'orbi_app.fn_noca_executions_legacy_marker_guard()'::regprocedure
             AND t.tgenabled = 'O'
             AND NOT t.tgisinternal
             AND (t.tgtype & 23) = 23
       ) AS legacy_guard_trigger_exact;
   ```

### 11.6 Complete Role ACL Matrix (F-02, F-05)

| Database Object / ACL Dimension | `orbi_migrator` *(Trusted Owner — F-05)* | `orbi_app_runtime` *(Untrusted Runtime, `NOINHERIT`)* | `PUBLIC` | Any Other Non-Superuser Role |
| :--- | :--- | :--- | :--- | :--- |
| **Schema `orbi_app`** | **OWNER** (`USAGE`, `CREATE`) | `USAGE` ONLY (**NO `CREATE`**, **NO `GRANT OPTION`**) | **NONE** (`ALL` revoked) | **NO `CREATE`**, **NO `GRANT OPTION`** |
| **`orbi_app.noca_observations` (Table ACL)** | **OWNER** *(trusted admin boundary)* | `SELECT`, `INSERT` ONLY (**NO `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`, `TRIGGER`, `GRANT OPTION`**) | **NONE** | **NONE** |
| **`orbi_app.noca_observations` (Column ACLs `attacl`)** | Default (`NULL`) | **NONE** (`attacl IS NULL`; `has_any_column_privilege(..., 'UPDATE') = FALSE`) | **NONE** | **NONE** |
| **`orbi_app.noca_consumed_grants`** | **OWNER** | `SELECT`, `INSERT`, `DELETE` (**NO `UPDATE`, `TRUNCATE`, `GRANT OPTION`**) | **NONE** | **NO `GRANT OPTION`** |
| **`orbi_app.noca_executions`** | **OWNER** | `SELECT`, `INSERT`, `UPDATE`, `DELETE` (**NO `TRUNCATE`, `GRANT OPTION`**; guarded by `trg_noca_executions_legacy_marker_guard` + fenced SQL) | **NONE** | **NO `GRANT OPTION`** |
| **`noca_desktop_targets`, `noca_sandboxes`, `noca_hil_requests`** | **OWNER** | `SELECT`, `INSERT`, `UPDATE`, `DELETE` (**NO `GRANT OPTION`**) | **NONE** | **NO `GRANT OPTION`** |
| **Table-Linked Sequences (`pg_depend` `relkind='S'`)** | **OWNER** *(currently 0; UUID PKs)* | **NONE** unless explicitly required (**NO `GRANT OPTION`**, never owner) | **NONE** | **NONE** |
| **`orbi_app.consume_noca_observation(...)`** (`SECURITY DEFINER`, `search_path = pg_catalog, orbi_app`) | **OWNER** | `EXECUTE` ONLY (**NO `GRANT OPTION`**) | **NONE** | **NONE** |
| **`orbi_app.fn_noca_observations_guard()`** (`SECURITY INVOKER`, `search_path = pg_catalog, orbi_app`) | **OWNER** | **NONE** *(invoked by PG trigger engine)* | **NONE** | **NONE** |
| **`orbi_app.fn_noca_executions_legacy_marker_guard()`** (`SECURITY INVOKER`, `search_path = pg_catalog, orbi_app`) | **OWNER** | **NONE** *(invoked by PG trigger engine)* | **NONE** | **NONE** |

---

## 12. Exact PostgreSQL SQL Contracts, Psycopg v3 Transaction Ownership & Bounded Fencing

### 12.0 Psycopg v3 Transaction Ownership & Failure Semantics Contract (F-01)

Verified against [src/orbi/db/pool.py](file:///f:/Projects/Orbi/src/orbi/db/pool.py) (`DatabasePools._app_pool`: `psycopg 3.2+`, `autocommit=False`, `row_factory=dict_row`, `options="-c search_path=orbi_app,public"`):

1. **Explicit Transaction Ownership (Mandatory for ALL Write Paths):** Every write operation in `PostgresNocaStore` owns its transaction explicitly via:
   ```python
   with self._pools.app_connection() as conn:
       with conn.transaction():
           ...
   ```
   - Never rely on implicit psycopg transactions or manual `conn.commit()`/`conn.rollback()` outside `with conn.transaction():`.
   - Any exception raised inside `with conn.transaction():` (including application-raised `NocaStaleLeaseError` / `NocaEvidenceValidationError` when `fetchone() is None`, `UniqueViolation`, `CheckViolation`, `RaiseException`, `InsufficientPrivilege`, or `OperationalError`) automatically issues `ROLLBACK` before returning the connection `IDLE` to `app_pool`.
2. **Clean Read-Only Pool Hygiene:** Every read-only query on `app_connection()` executes inside `with conn.transaction():` (or calls `conn.rollback()` in `finally:`) so connections are never returned `INTRANS` to `app_pool`.
3. **Nested Savepoint Isolation (FIFO Dispatch `UniqueViolation` Continuation — §12.7):** Each candidate dispatch attempt runs inside its own `with conn.transaction():` (psycopg v3 `SAVEPOINT` when nested, or per-candidate TX) so `UniqueViolation` on a busy sandbox/target rolls back ONLY that candidate attempt.
4. **Atomic Same-Connection Audit vs. Independent-Connection Denial Audit:**
   - **Domain-Coupled Audits** (e.g., `noca.authz.grant_consumed` inside `TX-STOP-1` §12.8): Pass the active `conn` into `AuditService.record_event(..., conn=conn)` inside the SAME `with conn.transaction():` block so audit + domain mutation commit or roll back atomically.
   - **Denial / Drift / Rollback-Surviving Audits** (e.g., `noca.authz.grant_rejected`, `noca.security.privilege_drift_detected`, `noca.stop_recovery.unresponsive_shutdown`): Always call `AuditService.record_event(..., conn=None)` **outside** the rolled-back domain transaction so denial records persist durably on an independent connection.
5. **Wall-Clock Discipline:** All SQL timing comparisons use `pg_catalog.clock_timestamp()`, NEVER `now()` and NEVER Python `datetime.now()`.

---

### 12.1–12.4 Claim, Drain-Gate, Non-Versioning Lease Heartbeat & Pre-Launch Stamp (F-01)

#### 12.1a `claim_next_stopping_for_recovery` (`NocaEmergencyStopRecoveryWorker` — `STOPPING` ONLY)
```sql
WITH candidate AS (
    SELECT e.execution_id
    FROM orbi_app.noca_executions AS e
    WHERE e.status = 'STOPPING'
      AND (e.lease_expires_at IS NULL OR e.lease_expires_at <= pg_catalog.clock_timestamp())
      AND (e.next_reconcile_after IS NULL OR e.next_reconcile_after <= pg_catalog.clock_timestamp())
    ORDER BY e.lease_expires_at ASC NULLS FIRST, e.next_reconcile_after ASC NULLS FIRST, e.created_at ASC
    LIMIT 1
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE orbi_app.noca_executions AS target_exec
SET claimed_by_worker_id = %(worker_id)s,
    lease_token = %(lease_token)s,
    lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM candidate
WHERE target_exec.execution_id = candidate.execution_id
RETURNING target_exec.*;
```

#### 12.1b `claim_next_for_reconciliation` (`NocaReconciler` — Non-`STOPPING` Active ONLY)
Identical structure over `e.status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED')`, ordered by `(lease_expires_at ASC NULLS FIRST, next_reconcile_after ASC NULLS FIRST, last_polled_at ASC NULLS FIRST, created_at ASC)`, `LIMIT 1 FOR UPDATE OF e SKIP LOCKED`, bumping `version = target_exec.version + 1`.

#### 12.2 `startup_drain_gate`
```sql
SELECT COUNT(*)::bigint AS active_or_stopping_count
FROM orbi_app.noca_executions
WHERE status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING');
```
*(Startup raises `NocaDrainGateError` if `active_or_stopping_count > 0` while `noca_emergency_stop_transport_live = False`.)*

#### 12.3 `renew_reconciliation_lease` (F-01: Bounded Lease Heartbeat — **Does NOT Bump `version`**)
```sql
UPDATE orbi_app.noca_executions
SET lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
  AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')
RETURNING execution_id, lease_expires_at, version;
```
*(Keeping `version` unchanged guarantees the owning worker's `e.version = %(expected_version)s` check in §12.5 / §12.9a–g never self-conflicts against its own 20s heartbeat during a 65s stop, while any competing claim or `TX-STOP-1` replaces `lease_token` AND increments `version`. 0 rows returned -> heartbeat immediately sets `cancel_event`, aborts further external CLI work, and enters F-01 uncertain-outcome handling with ZERO replacement assignment.)*

#### 12.4 `mark_launch_attempted` (F-01: Sole `CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED` Path)
```sql
UPDATE orbi_app.noca_executions
SET launch_provenance = 'LAUNCH_ATTEMPTED',
    launch_attempted_at = pg_catalog.clock_timestamp(),
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND version = %(expected_version)s
  AND status = 'STARTING'
  AND launch_provenance = 'CLAIMED_NOT_LAUNCHED'
  AND launch_attempted_at IS NULL
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
RETURNING *;
```

---

### 12.5 Generic Non-Observational State Update (`update_execution_state_fenced` — F-01, F-03)

*(**ZERO** `launch_provenance` writes; **ZERO** `noca_reported_state` writes; **ZERO** NOCA-derived terminal transitions; `DISPATCHER_START -> FAILED` requires `CLAIMED_NOT_LAUNCHED AND launch_attempted_at IS NULL` + allowlisted pre-launch `error_code`; `STOP_WORKER` enforces F-03 `kill_switch_state <> 'NONE'`!)*

```sql
UPDATE orbi_app.noca_executions
SET status = %(new_status)s,
    -- launch_provenance and noca_reported_state are INTENTIONALLY ABSENT from SET!
    visibility_grace_anchor_at = CASE
        WHEN %(stamp_grace_anchor)s AND launch_provenance = 'UNKNOWN'
        THEN COALESCE(visibility_grace_anchor_at, pg_catalog.clock_timestamp())
        ELSE visibility_grace_anchor_at
    END,
    last_event_seq = GREATEST(last_event_seq, COALESCE(%(last_event_seq)s, last_event_seq)),
    last_event_at = CASE WHEN %(has_new_events)s THEN pg_catalog.clock_timestamp() ELSE last_event_at END,
    last_polled_at = CASE WHEN %(mark_polled)s THEN pg_catalog.clock_timestamp() ELSE last_polled_at END,
    stale_runner_suspected = COALESCE(%(stale_runner_suspected)s, stale_runner_suspected),
    error_code = COALESCE(%(error_code)s, error_code),
    error_message = COALESCE(%(error_message)s, error_message),
    completed_at = CASE
        WHEN %(new_status)s = 'FAILED' THEN COALESCE(completed_at, pg_catalog.clock_timestamp())
        ELSE completed_at
    END,
    queued_query = CASE
        WHEN %(new_status)s = 'FAILED' THEN NULL
        ELSE queued_query
    END,
    claimed_by_worker_id = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE claimed_by_worker_id END,
    lease_token = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE lease_token END,
    lease_expires_at = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE lease_expires_at END,
    lookup_failure_count = COALESCE(%(lookup_failure_count)s, lookup_failure_count),
    next_reconcile_after = CASE
        WHEN %(new_status)s = 'FAILED' THEN NULL
        WHEN %(update_next_reconcile)s THEN (
            CASE WHEN %(backoff_seconds)s IS NULL THEN NULL
                 ELSE pg_catalog.clock_timestamp() + (%(backoff_seconds)s::double precision * interval '1 second')
            END
        )
        ELSE next_reconcile_after
    END,
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND version = %(expected_version)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
  AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')
  AND (
      (
          %(worker_mode)s = 'DISPATCHER_START'
          AND status = 'STARTING'
          AND (
              (%(new_status)s = 'INTERRUPTED')
              OR (
                  %(new_status)s = 'FAILED'
                  AND launch_provenance = 'CLAIMED_NOT_LAUNCHED'
                  AND launch_attempted_at IS NULL
                  AND %(error_code)s IN (
                      'invalid_arguments', 'invalid_configuration',
                      'runner_platform_unsupported', 'noca_disabled'
                  )
              )
          )
      )
      OR (
          %(worker_mode)s = 'NON_STOP_WORKER'
          AND status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED')
          AND (
              %(new_status)s = status
              OR %(new_status)s IN ('INTERRUPTED', 'RECOVERY_REQUIRED')
          )
      )
      OR (
          -- F-03: STOP_WORKER enforces active_stop_operation_id IS NOT NULL AND kill_switch_state <> 'NONE'
          %(worker_mode)s = 'STOP_WORKER'
          AND status = 'STOPPING'
          AND active_stop_operation_id IS NOT NULL
          AND kill_switch_state <> 'NONE'
          AND (
              %(new_status)s = 'STOPPING'
              OR (%(new_status)s = 'RECOVERY_REQUIRED' AND launch_provenance = 'LAUNCH_CONFIRMED')
          )
      )
  )
RETURNING *;
```

---

### 12.6–12.8 Lease Release, FIFO Dispatch & `TX-STOP-1`

#### 12.6 `release_reconciliation_lease` (F-01: Fenced by `worker_id` + `lease_token`)
```sql
UPDATE orbi_app.noca_executions
SET claimed_by_worker_id = NULL,
    lease_token = NULL,
    lease_expires_at = NULL,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
RETURNING execution_id;
```

#### 12.7 `claim_next_queued_for_dispatch` (FIFO Dispatch with Per-Candidate Savepoint / `UniqueViolation` Continuation)
```sql
WITH candidate AS (
    SELECT e.execution_id
    FROM orbi_app.noca_executions AS e
    WHERE e.status = 'QUEUED'
      AND e.queued_query IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM orbi_app.noca_executions AS active_e
          WHERE active_e.status IN (
              'STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED',
              'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
          )
            AND (active_e.sandbox_id = e.sandbox_id OR active_e.desktop_target_id = e.desktop_target_id)
      )
    ORDER BY e.created_at ASC, e.execution_id ASC
    LIMIT 1
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STARTING',
    launch_provenance = 'CLAIMED_NOT_LAUNCHED',
    launch_attempted_at = NULL,
    claimed_by_worker_id = %(worker_id)s,
    lease_token = %(lease_token)s,
    lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM candidate
WHERE target_exec.execution_id = candidate.execution_id
RETURNING target_exec.*;
```

#### 12.8 `TX-STOP-1` (`request_stop_atomic` — Single Psycopg v3 TX with Grant Consumption & Same-Conn Audit)
Executed inside ONE `with conn.transaction():` block:
1. Lock target row `SELECT * FROM orbi_app.noca_executions WHERE execution_id = %(execution_id)s AND tenant_id = %(tenant_id)s FOR UPDATE`.
2. Insert single-use grant into `orbi_app.noca_consumed_grants` (`UniqueViolation` -> rollback + independent-conn `noca.authz.grant_rejected` audit).
3. Update `orbi_app.noca_executions` by current status:
   - `QUEUED`: `status = 'STOPPED'`, `kill_switch_state = 'NONE'`, `kill_switch_evidence = kill_switch_evidence || '{"stop_disposition":"NOT_LAUNCHED_CANCELLED_IN_QUEUE","noca_stop_confirmed":false}'::jsonb`, `queued_query = NULL`, `completed_at = pg_catalog.clock_timestamp()`, clear lease, `version = version + 1`.
   - `COMPLETED | FAILED | STOPPED`: ZERO status mutation (idempotent terminal stop; explicit disposition `ALREADY_*_NO_STOP_PERFORMED` / `ALREADY_STOPPED`).
   - Active non-terminal (`STARTING`..`STOPPING`): `status = 'STOPPING'`, `kill_switch_state = CASE WHEN kill_switch_state = 'NONE' THEN 'STOP_REQUESTED' ELSE kill_switch_state END` (F-03), `active_stop_operation_id = COALESCE(active_stop_operation_id, gen_random_uuid())`, install `claimed_by_worker_id = %(stop_worker_id)s`, `lease_token = %(stop_lease_token)s`, `lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second')`, `next_reconcile_after = NULL`, `version = version + 1`.
4. Call `AuditService.record_event(..., event_type="noca.authz.grant_consumed", conn=conn)` inside the same transaction.

---

### 12.9 Complete Atomic Evidence-Backed Transaction Specifications (`§12.9a` – `§12.9g`)

#### Shared Single-Transaction Envelope & Canonical Lock Order (Applies to ALL `§12.9a–g`)
1. **Psycopg v3 Transaction Ownership:** Executed inside **ONE** `with self._pools.app_connection() as conn: with conn.transaction():` block running Statement 1 (`INSERT`) followed immediately by Statement 2 (`WITH locked_exec ... consumed_obs ... UPDATE`).
2. **Canonical Lock Order (Deadlock-Free):** Lock 1: Newly inserted `noca_observations` row (`UUIDv4`, invisible to all other TXs) → Lock 2: Target `orbi_app.noca_executions` row locked `FOR UPDATE` in `locked_exec` → Lock 3: Same transaction consumes its own newly inserted `noca_observations` row inside `orbi_app.consume_noca_observation(...)`.
3. **Exact Affected-Row Expectations & Rollback Semantics:** Statement 1 MUST insert 1 row; Statement 2 MUST return 1 row. If Statement 2 returns `None` (`0` rows) OR any PostgreSQL error occurs, Python raises `NocaStaleLeaseError` / `NocaEvidenceValidationError` inside `with conn.transaction():`, forcing an automatic `ROLLBACK` of BOTH Statement 1 and Statement 2 (**zero orphaned observations, zero partial execution state**).
4. **F-03 Mandatory `STOP_REQUESTED` Predicate Enforcement:** Kept explicitly separate from the general table CHECK `ck_noca_executions_stopping_has_kill_switch` (`status <> 'STOPPING' OR kill_switch_state <> 'NONE'`), the stricter locked-transition predicate **`e.kill_switch_state = 'STOP_REQUESTED'`** is strictly enforced inside `locked_exec` for `§12.9b`, `§12.9c`, `§12.9d`, **and `§12.9g` (for `STOPPING` rows)**; `e.kill_switch_state IN ('STOP_REQUESTED', ...)` is enforced in `§12.9a`; and `e.kill_switch_state = 'NONE'` is enforced for `§12.9f-i` / `§12.9f-ii`.

#### Shared Statement 1 (Observation Insert — Executed First Inside Same `with conn.transaction():`)
```sql
INSERT INTO orbi_app.noca_observations (
    observation_id, execution_id, tenant_id, sandbox_id, sandbox_name, noca_task_id,
    observation_kind, reported_state, noca_revision,
    status_exit_code, status_error_code, status_response_sha256,
    list_corroborated, list_complete, list_task_count, list_response_sha256,
    stop_operation_id, observed_by_worker_id, observed_lease_token, observed_execution_version,
    transport_source, captured_at, expires_at, evidence_payload
)
VALUES (
    %(observation_id)s, %(execution_id)s, %(tenant_id)s, %(sandbox_id)s, %(sandbox_name)s, %(noca_task_id)s,
    %(observation_kind)s, %(reported_state)s, %(noca_revision)s,
    %(status_exit_code)s, %(status_error_code)s, %(status_response_sha256)s,
    %(list_corroborated)s, %(list_complete)s, %(list_task_count)s, %(list_response_sha256)s,
    %(stop_operation_id)s, %(worker_id)s, %(lease_token)s, %(expected_version)s,
    %(transport_source)s, %(captured_at)s, %(expires_at)s, %(evidence_payload)s
);
```

---

#### 12.9a `TX-STOP-2-POSITIVE-STOP` (`STOPPING -> STOPPED` + `NOCA_TASK_STOP_CONFIRMED` — F-03)
- **Contract:** Expected status=`STOPPING`; `kill_switch_state IN ('STOP_REQUESTED', 'NOCA_TASK_STOP_CONFIRMED', 'CONTROLLER_ACTIVITY_DRAINED', 'DESKTOP_INPUT_HALT_VERIFIED')`; `version = %(expected_version)s`; active lease; `active_stop_operation_id IS NOT NULL`; consumes `TASK_STATUS('stopped')`; sets `status='STOPPED'`, `launch_provenance='LAUNCH_CONFIRMED'`, `noca_reported_state='stopped'`, monotonic `kill_switch_state='NOCA_TASK_STOP_CONFIRMED'`, `terminal_observation_id`, clears `active_stop_operation_id`/`queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state IN (
          'STOP_REQUESTED', 'NOCA_TASK_STOP_CONFIRMED',
          'CONTROLLER_ACTIVITY_DRAINED', 'DESKTOP_INPUT_HALT_VERIFIED'
      )
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS', ARRAY['stopped']::text[], le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    launch_provenance = 'LAUNCH_CONFIRMED',
    kill_switch_state = CASE
        WHEN target_exec.kill_switch_state = 'STOP_REQUESTED' THEN 'NOCA_TASK_STOP_CONFIRMED'
        ELSE target_exec.kill_switch_state
    END,
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOCA_TASK_STOP_CONFIRMED',
        'noca_stop_confirmed', true,
        'observation_id', co.observation_id,
        'noca_reported_state', co.reported_state,
        'noca_stopped_revision', co.noca_revision,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9b `TX-STOP-2-NEVER-LAUNCHED` (`STOPPING -> STOPPED`, Mandatory `STOP_REQUESTED` + **`DEFENSIVE_ABSENCE` ONLY** — F-03)
- **Contract:** Expected status=`STOPPING`; **mandatory `kill_switch_state = 'STOP_REQUESTED'`**; `launch_provenance = 'CLAIMED_NOT_LAUNCHED'` + `launch_attempted_at IS NULL`; `version = %(expected_version)s`; active lease; `active_stop_operation_id IS NOT NULL`; consumes **`DEFENSIVE_ABSENCE` ONLY**; sets `status='STOPPED'`, keeps `kill_switch_state='STOP_REQUESTED'`, preserves `launch_provenance` & `noca_reported_state`, sets `terminal_observation_id`, clears `active_stop_operation_id`/`queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND e.launch_provenance = 'CLAIMED_NOT_LAUNCHED'
      AND e.launch_attempted_at IS NULL
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'DEFENSIVE_ABSENCE', NULL, le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOT_LAUNCHED_CONFIRMED_ABSENT',
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    error_code = COALESCE(target_exec.error_code, 'stopped_before_launch'),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9c `TX-STOP-2-ABSENT-AFTER-GRACE` (`STOPPING -> STOPPED`, Mandatory `STOP_REQUESTED` + **`CORROBORATED_ABSENCE` ONLY** — F-03)
- **Contract:** Expected status=`STOPPING`; **mandatory `kill_switch_state = 'STOP_REQUESTED'`**; `launch_provenance IN ('UNKNOWN', 'LAUNCH_ATTEMPTED')`; non-null immutable grace anchor and `clock_timestamp() >= grace_deadline`; `version = %(expected_version)s`; active lease; `active_stop_operation_id IS NOT NULL`; consumes **`CORROBORATED_ABSENCE` ONLY** (`captured_at >= grace_deadline`); sets `status='STOPPED'`, keeps `kill_switch_state='STOP_REQUESTED'`, preserves `launch_provenance` & `noca_reported_state`, sets `terminal_observation_id`, clears `active_stop_operation_id`/`queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token,
           COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
               + (%(grace_seconds)s::double precision * interval '1 second') AS grace_deadline
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND (
          e.launch_provenance = 'LAUNCH_ATTEMPTED'
          OR (e.launch_provenance = 'UNKNOWN' AND e.is_legacy_0022_backfill = TRUE)
      )
      AND COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at) IS NOT NULL
      AND pg_catalog.clock_timestamp() >= COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
          + (%(grace_seconds)s::double precision * interval '1 second')
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'CORROBORATED_ABSENCE', NULL, le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, le.grace_deadline
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE',
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'list_task_count', co.list_task_count,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256,
        'list_response_sha256', co.list_response_sha256
    ),
    error_code = COALESCE(target_exec.error_code, 'stopped_absent_after_grace'),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9d `TX-STOP-2-TERMINAL-OBSERVED` (`STOPPING -> COMPLETED | FAILED`, Mandatory `STOP_REQUESTED`, Exact 1-to-1 Match — F-03)
- **Contract:** Expected status=`STOPPING`; **mandatory `kill_switch_state = 'STOP_REQUESTED'`**; `version = %(expected_version)s`; active lease; `active_stop_operation_id IS NOT NULL`; `%(expected_terminal_status)s IN ('COMPLETED', 'FAILED')`; consumes `TASK_STATUS` (`'completed'` iff `'COMPLETED'`, `'failed'` iff `'FAILED'`); updates exact mapped `status`, `launch_provenance='LAUNCH_CONFIRMED'`, `noca_reported_state=co.reported_state`, keeps `kill_switch_state='STOP_REQUESTED'`, sets `terminal_observation_id`, clears `active_stop_operation_id`/`queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND %(expected_terminal_status)s IN ('COMPLETED', 'FAILED')
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY[
            CASE %(expected_terminal_status)s
                WHEN 'COMPLETED' THEN 'completed'
                WHEN 'FAILED' THEN 'failed'
            END
        ]::text[],
        le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE co.reported_state
        WHEN 'completed' THEN 'COMPLETED'
        WHEN 'failed' THEN 'FAILED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', CASE co.reported_state
            WHEN 'completed' THEN 'TERMINAL_COMPLETED_BEFORE_STOP'
            WHEN 'failed' THEN 'TERMINAL_FAILED_BEFORE_STOP'
        END,
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'noca_reported_state', co.reported_state,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    final_payload = COALESCE(%(final_payload)s, target_exec.final_payload),
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9e `TX-RECONCILE-TERMINAL-OBSERVED` (Ordinary Worker `-> STOPPED | COMPLETED | FAILED`)
- **Contract:** Expected status IN `('STARTING','RUNNING','AWAITING_FEEDBACK','PAUSED','INTERRUPTED','RECOVERY_REQUIRED')` (NEVER `STOPPING`); `kill_switch_state` preserved unchanged; `version = %(expected_version)s`; active lease; `%(expected_terminal_status)s IN ('STOPPED', 'COMPLETED', 'FAILED')`; consumes `TASK_STATUS` (`stop_operation_id IS NULL`, exact 1-to-1 `reported_state`); sets `status`, `launch_provenance='LAUNCH_CONFIRMED'`, `noca_reported_state=co.reported_state`, `terminal_observation_id`, clears `queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND %(expected_terminal_status)s IN ('STOPPED', 'COMPLETED', 'FAILED')
      AND e.status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED')
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY[
            CASE %(expected_terminal_status)s
                WHEN 'STOPPED' THEN 'stopped'
                WHEN 'COMPLETED' THEN 'completed'
                WHEN 'FAILED' THEN 'failed'
            END
        ]::text[],
        NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE co.reported_state
        WHEN 'stopped' THEN 'STOPPED'
        WHEN 'completed' THEN 'COMPLETED'
        WHEN 'failed' THEN 'FAILED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    final_payload = COALESCE(%(final_payload)s, target_exec.final_payload),
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9f-i `TX-RECONCILE-ABSENT-FAILED` — Branch (i) (`CLAIMED_NOT_LAUNCHED` + **`DEFENSIVE_ABSENCE` ONLY**)
- **Contract:** Expected status=`STARTING`; `kill_switch_state = 'NONE'`; `launch_provenance = 'CLAIMED_NOT_LAUNCHED'` + `launch_attempted_at IS NULL`; `version = %(expected_version)s`; active lease; consumes **`DEFENSIVE_ABSENCE` ONLY** (`stop_operation_id IS NULL`); sets `status='FAILED'`, `error_code='crashed_before_launch'`, `terminal_observation_id`, preserves `launch_provenance` & `noca_reported_state`, clears `queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STARTING'
      AND e.kill_switch_state = 'NONE'
      AND e.launch_provenance = 'CLAIMED_NOT_LAUNCHED'
      AND e.launch_attempted_at IS NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'DEFENSIVE_ABSENCE', NULL, NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'FAILED',
    error_code = COALESCE(target_exec.error_code, 'crashed_before_launch'),
    terminal_observation_id = co.observation_id,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9f-ii `TX-RECONCILE-ABSENT-FAILED` — Branch (ii) (`UNKNOWN | LAUNCH_ATTEMPTED` Post-Grace + **`CORROBORATED_ABSENCE` ONLY**)
- **Contract:** Expected status IN `('STARTING', 'INTERRUPTED')`; `kill_switch_state = 'NONE'`; `launch_provenance IN ('UNKNOWN', 'LAUNCH_ATTEMPTED')`; non-null grace anchor and `clock_timestamp() >= grace_deadline`; `version = %(expected_version)s`; active lease; consumes **`CORROBORATED_ABSENCE` ONLY** (`stop_operation_id IS NULL`, `captured_at >= grace_deadline`); sets `status='FAILED'`, `error_code='launch_confirmed_absent_after_grace'`, `terminal_observation_id`, preserves `launch_provenance` & `noca_reported_state`, clears `queued_query`/lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token,
           COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
               + (%(grace_seconds)s::double precision * interval '1 second') AS grace_deadline
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status IN ('STARTING', 'INTERRUPTED')
      AND e.kill_switch_state = 'NONE'
      AND (
          e.launch_provenance = 'LAUNCH_ATTEMPTED'
          OR (e.launch_provenance = 'UNKNOWN' AND e.is_legacy_0022_backfill = TRUE)
      )
      AND COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at) IS NOT NULL
      AND pg_catalog.clock_timestamp() >= COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
          + (%(grace_seconds)s::double precision * interval '1 second')
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'CORROBORATED_ABSENCE', NULL, NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, le.grace_deadline
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'FAILED',
    error_code = COALESCE(target_exec.error_code, 'launch_confirmed_absent_after_grace'),
    terminal_observation_id = co.observation_id,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

---

#### 12.9g `TX-OBSERVE-ACTIVE-STATE` (Sole Non-Terminal `LAUNCH_CONFIRMED` & `noca_reported_state` Writer — F-03)
- **Contract:** Expected status IN `('STARTING','RUNNING','AWAITING_FEEDBACK','PAUSED','INTERRUPTED','RECOVERY_REQUIRED','STOPPING')`; when `status='STOPPING'`, enforces the stricter F-03 transition predicate **`e.active_stop_operation_id IS NOT NULL AND e.kill_switch_state = 'STOP_REQUESTED'`** (kept strictly separate from the general table CHECK `ck_noca_executions_stopping_has_kill_switch` checking `kill_switch_state <> 'NONE'`); `version = %(expected_version)s`; active lease; consumes non-terminal **`TASK_STATUS`** (`reported_state IN ('starting','running','awaiting_feedback','paused','interrupted')`, `stop_operation_id = active_stop_operation_id` iff `status='STOPPING'` else `NULL`); promotes `launch_provenance = 'LAUNCH_CONFIRMED'`, sets `noca_reported_state = co.reported_state`, updates `noca_revision`, clears `queued_query = NULL`, preserves `STOPPING` when `status='STOPPING'` or maps `co.reported_state` deterministically when non-`STOPPING`, preserves active worker lease. Expects 1 row; 0 rows -> full `ROLLBACK`.
```sql
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.status, e.version, e.active_stop_operation_id,
           e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status IN (
          'STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED',
          'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
      )
      AND (
          e.status <> 'STOPPING'
          OR (
              e.active_stop_operation_id IS NOT NULL
              AND e.kill_switch_state = 'STOP_REQUESTED'
          )
      )
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY['starting', 'running', 'awaiting_feedback', 'paused', 'interrupted']::text[],
        CASE WHEN le.status = 'STOPPING' THEN le.active_stop_operation_id ELSE NULL END,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE
        WHEN target_exec.status = 'STOPPING' THEN 'STOPPING'
        WHEN co.reported_state = 'starting' THEN 'STARTING'
        WHEN co.reported_state = 'running' THEN 'RUNNING'
        WHEN co.reported_state = 'awaiting_feedback' THEN 'AWAITING_FEEDBACK'
        WHEN co.reported_state = 'paused' THEN 'PAUSED'
        WHEN co.reported_state = 'interrupted' THEN 'INTERRUPTED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    queued_query = NULL,
    lookup_failure_count = 0,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = COALESCE(%(stale_runner_suspected)s, FALSE),
    next_reconcile_after = CASE
        WHEN %(update_next_reconcile)s THEN (
            CASE WHEN %(backoff_seconds)s IS NULL THEN NULL
                 ELSE pg_catalog.clock_timestamp() + (%(backoff_seconds)s::double precision * interval '1 second')
            END
        )
        ELSE target_exec.next_reconcile_after
    END,
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
```

### 12.10 Uniform Fail-Closed `scrub_queued_query` TX (Preserved)
```sql
UPDATE orbi_app.noca_executions
SET queued_query = NULL,
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND tenant_id = %(tenant_id)s
  AND queued_query IS NOT NULL
  AND (lease_expires_at IS NULL OR lease_expires_at <= pg_catalog.clock_timestamp())
RETURNING execution_id, version;
```

---

## 13. Configuration, Readiness & Operational Telemetry Contract

- **Additive Settings (`src/orbi/config.py`):** `noca_enabled=False`, `noca_allow_live_execution=False` (hard-rejected if `True`), `noca_emergency_control_enabled=False`, `noca_enforce_least_privilege_db_role=True` *(explicit local-dev override `False` emits startup `WARN`)*, `noca_privilege_audit_interval_seconds=30.0` (`10.0..60.0s`, F-02), `noca_stop_command_timeout_seconds=65.0`, `noca_reconcile_command_timeout_seconds=15.0`, `noca_stop_recovery_interval_seconds=5.0`, `noca_stop_recovery_max_restarts=5`, `noca_stop_recovery_shutdown_join_timeout_seconds=10.0`, `noca_observation_ttl_seconds=60.0` (`15..120s`), `noca_reconcile_enabled=True`, `noca_reconcile_batch_size=10`, `noca_reconcile_lease_ttl_seconds=60`, `noca_dispatch_batch_size=5`, `noca_launch_visibility_grace_seconds=45.0`, `noca_max_lookup_failures=5`, `noca_queued_query_max_retention_hours=24`, plus grant signing/rotation keys registered with `register_log_secrets`.
- **Dynamic Readiness Fields (Distinguishing §4.3 States Explicitly):** `noca_enabled`, `noca_live_execution_allowed=False`, `noca_emergency_stop_api_enabled=True` *(API availability only—NEVER implies transport live or stop confirmed)*, `noca_emergency_stop_transport_live`, `noca_db_least_privilege_verified`, `noca_privilege_audit_last_checked_at`, `noca_stop_recovery_worker_state` (`STARTING|HEALTHY|DEGRADED|FAILED|STOPPING|STOPPED|STOPPED_UNCLEAN`), `noca_stop_recovery_worker_running`, `noca_stop_recovery_restart_count`, `noca_stop_recovery_orphaned_thread_count`, `noca_stopping_count`, `noca_recovery_required_count`, `noca_service_ready`, `noca_reconciler_ready`, `noca_queue_dispatcher_ready`.

---

## 14. Stage B Implementation & Disposable PostgreSQL 14–17 Verification Plan

*(Status: **NOT EXECUTED** in M0. All Stage B tests below execute only after explicit Stage B authorization.)*

### 14.1 Disposable PostgreSQL Round-Trip Contract
All destructive migration round-trip (`0022 -> 0023 -> tests -> downgrade 0022 -> upgrade 0023`) and live PostgreSQL concurrency/privilege tests run **exclusively** on ephemeral DBs (`orbi_noca_p2_test_<uuid8>`), dropped in `finally:`; strictly prohibited on shared dev/integration/production DBs.

### 14.2 Mandatory Live PostgreSQL Test Contracts
1. **PG-F01 (Bounded Lease Fencing, Uncertain Outcomes & Psycopg v3 Atomicity):**
   - `§12.3` (`renew_reconciliation_lease`) extends `lease_expires_at` WITHOUT incrementing `version`, so a worker holding `expected_version` through 3 heartbeat renewals commits `§12.9a` cleanly, whereas a competing `TX-STOP-1` or reclaimed lease bumps `version` + swaps `lease_token` and fences the stale worker (0 rows).
   - Uncertain-outcome & no-replacement-assignment test: when a worker hits CLI timeout or heartbeat loss after `mark_launch_attempted`, the execution stays active (`STARTING`/`INTERRUPTED`), partial unique indexes reject any replacement execution on the same `sandbox_id` or `desktop_target_id`, and late writes from the old `(worker_id, lease_token)` affect 0 rows.
   - `§12.5 DISPATCHER_START -> FAILED` with valid allowlisted `error_code = 'invalid_arguments'` affects **0 rows** on `LAUNCH_ATTEMPTED`, `LAUNCH_CONFIRMED`, `UNKNOWN`, or `launch_attempted_at IS NOT NULL`; succeeds on `CLAIMED_NOT_LAUNCHED AND launch_attempted_at IS NULL` with allowlisted `error_code`.
   - Generic `§12.5` never mutates `launch_provenance` or `noca_reported_state`; `§12.9g` promotes `LAUNCH_CONFIRMED`, updates non-terminal `noca_reported_state`, and rejects terminal `TASK_STATUS` observations (0 rows + rollback).
   - Every `§12.9a–g` branch rolls back Statement 1 `INSERT` cleanly when Statement 2 returns 0 rows (`0` rows left in `noca_observations`, pooled connection returned `IDLE`).
   - `§12.6` (`release_reconciliation_lease`) does NOT clear a newer worker's lease; multi-thread `threading.Barrier` races pass cleanly.
2. **PG-F02 (PostgreSQL Least-Privilege Audit, 30s Drift & Hardened `proconfig` Matrix across PG 14–17):**
   - Provision `orbi_migrator` (owner), `orbi_app_runtime` (`NOINHERIT`), and a leaky `INHERIT` parent role:
     - `orbi_app_runtime` direct `UPDATE`/`DELETE`/`TRUNCATE` on `noca_observations` and `CREATE` in `orbi_app` fail with `InsufficientPrivilege`; `consume_noca_observation(...)` succeeds once and rejects replay.
     - **PUBLIC grant leak test:** granting `USAGE` on `orbi_app`, `SELECT` on `noca_observations`, or `EXECUTE` on `consume_noca_observation` to `PUBLIC` fails §11.5 Step C (`public_lacks_* = FALSE`).
     - **`WITH GRANT OPTION` test:** granting `SELECT ON noca_observations TO orbi_app_runtime WITH GRANT OPTION` (or schema/function grant option) fails §11.5 Step C (`no_*_grant_options = FALSE`).
     - **Column ACL test:** granting `UPDATE (consumed_at) ON orbi_app.noca_observations TO orbi_app_runtime` fails §11.5 Step C (`no_obs_column_update = FALSE`, `no_obs_custom_column_acls = FALSE`).
     - **Table-linked sequence ACL test:** attaching a sequence owned by `noca_observations` with `PUBLIC` `USAGE` or `orbi_app_runtime` `WITH GRANT OPTION` fails §11.5 Step C (`linked_sequences_clean = FALSE`).
     - **30-second runtime drift test:** mutating an ACL mid-run causes the next 30-second audit tick to flip `noca_db_least_privilege_verified = False`, set `ready = False`, emit `noca.security.privilege_drift_detected`, and block Plane 3 dispatch/reconcile mutations!
     - **`proconfig` Validator Adversarial Cases (Executed across PG 14, 15, 16, 17):**
       - **Accepts:** `SET search_path = pg_catalog, orbi_app` and `SET search_path = "pg_catalog", "orbi_app"`.
       - **Rejects:** missing `search_path`, reversed `orbi_app, pg_catalog`, extra schema `pg_catalog, orbi_app, public`, `$user, pg_catalog, orbi_app`, quoted-comma injection `"pg_catalog, evil", orbi_app`, escaped-quote injection `"pg_catalog""x", orbi_app`, uppercase `"PG_CATALOG", orbi_app`, empty `search_path = ""`, trailing newline, and disabled trigger (`tgenabled <> 'O'`).
3. **PG-F03 (`STOPPING` / `STOP_REQUESTED` Guard):**
   - General table CHECK `ck_noca_executions_stopping_has_kill_switch` rejects `INSERT`/`UPDATE` of `status = 'STOPPING'` with `kill_switch_state = 'NONE'` (kept separate from the stricter transition predicates).
   - Stricter locked-transition predicate: `§12.9b`, `§12.9c`, `§12.9d`, **and `§12.9g` (on `STOPPING` rows)** reject ANY `kill_switch_state <> 'STOP_REQUESTED'`—specifically rejecting BOTH `'NONE'` AND already-advanced states such as `'NOCA_TASK_STOP_CONFIRMED'` (0 rows + full rollback).
   - `§12.9a` and `§12.5 STOP_WORKER` reject `kill_switch_state = 'NONE'` or `active_stop_operation_id IS NULL`.
   - `§12.9b` & `§12.9f-i` strictly accept `DEFENSIVE_ABSENCE` ONLY; `§12.9c` & `§12.9f-ii` strictly accept `CORROBORATED_ABSENCE` ONLY with `captured_at >= grace_deadline`.
4. **PG-F04 (Fail-Closed DDL & Migration Drift):**
   - Pre-creating ANY of a `0023` table, column, index, constraint, function, or trigger—or dropping a required `0022` baseline column—aborts Migration `0023` cleanly and rolls back leaving `alembic_version = 0022_noca_execution_bridge`.
   - Clean `0022 -> 0023 -> downgrade 0022 -> upgrade 0023` round-trip passes.
5. **PG-F05 (Legacy Marker Backfill-Before-Trigger & Trusted-Owner Boundary):**
   - Seed a `0022` row with `status = 'STOPPING'` and `kill_switch_state = 'NONE'` before upgrading to `0023`; verify `upgrade 0023` executes Step 1b BEFORE Step 1c, setting `active_stop_operation_id IS NOT NULL`, `kill_switch_state = 'STOP_REQUESTED'`, `is_legacy_0022_backfill = TRUE`, and `kill_switch_evidence.legacy_0022_stop_backfill = true`.
   - Verify `orbi_app_runtime` CANNOT `INSERT` a row with `is_legacy_0022_backfill = TRUE` or `kill_switch_evidence ? 'legacy_0022_stop_backfill'`, CANNOT flip `is_legacy_0022_backfill` on `UPDATE`, CANNOT strip/alter legacy keys on backfilled rows, and CANNOT forge them on non-legacy rows.
   - Verify non-owner startup enforcement: if `orbi_app_runtime` owns schema `orbi_app`, `noca_observations`, `noca_executions`, `noca_consumed_grants`, or `consume_noca_observation`, §11.5 Step C returns `FALSE` and raises `NocaPrivilegeContractError`.
6. **Preserved Trigger, Metadata & Phase 1 Regression Tests:** `trg_noca_observations_guard` structural rejections, `consume_noca_observation` contextual rejections (all 14 args + `p_max_age_seconds <= 0` or `> 120`), tightened `list_task_count`/`noca_revision` NULL checks, and all Phase 1 PG concurrency tests.

### 14.3 Mandatory Deterministic & Subprocess Tests (Stage B — Unexecuted)
- **Cancellation, Reaping & Unresponsive Thread (F-01):** Graceful terminate -> reaped (`STOPPED`); forced `kill()` escalation (`> 2.0s`) -> reaped; unresponsive blocking stub (`> 10.0s`) -> `_orphaned_thread_futures` + `STOPPED_UNCLEAN`/`FAILED` + no replacement assignment + late write rejected by lease/`version` fencing.
- **Producer Completeness:** Refuses `CORROBORATED_ABSENCE` on truncated/paginated (`truncated`, `has_more`, `next_cursor`), malformed, non-zero, or contradictory (`task_id` present in `list_tasks`) responses.
- **Authz & Governance:** Closed-grammar `validate_emergency_control_argv` adversarial suite (`Popen == 0`), crash-honest 5-event grant audit failure injection, existing `model.fga` OpenFGA mapping checks (B-4), Plane 2 unconditional startup, startup drain gate, 30s privilege-audit degradation behavior, and §4.3 readiness distinction.

### 14.4 PostgreSQL 14–17 Verification Matrix (B-3 — `docker-compose.yml` Unchanged)

| PG Version | Required Stage B Coverage | Test Runner Mechanism |
| :---: | :--- | :--- |
| **PG 14** | Full `0022 -> 0023 -> downgrade -> upgrade`, `gen_random_uuid()`, `make_interval`, `proconfig` validator matrix (all accept/reject cases), `PUBLIC`/`GRANT OPTION`/column/sequence ACL checks, legacy marker guard, §12.9 atomicity. | Ephemeral `postgres:14-alpine` test container / CI matrix |
| **PG 15** | PG 15 tightened `public` schema defaults + `orbi_app` `REVOKE ALL FROM PUBLIC`, `regprocedure` OID + `proconfig` validator matrix, `FOR UPDATE SKIP LOCKED` claims, full F-01–F-05 suites. | Ephemeral `postgres:15-alpine` test container / CI matrix |
| **PG 16** | Full migration round-trip, PG 16 `GRANT ... WITH INHERIT TRUE/FALSE` role-membership leak tests, `proconfig` matrix, `threading.Barrier` concurrency, full `pytest tests/ -q` regression. | Local `orbi-postgres` (PG 16) disposable DB + CI matrix |
| **PG 17** | PG 17 `clock_timestamp()` / `proconfig` formatting, `pg_auth_members` effective-privilege & `aclexplode` checks, psycopg 3.2+ `with conn.transaction():` pool hygiene, full F-01–F-05 suites. | Ephemeral `postgres:17-alpine` test container / CI matrix |

---

## 15. Explicit Unresolved Limitations & Trusted Boundaries

1. **Unsigned NOCA v0.0.2 Output & Trusted In-Process Producer Boundary:** NOCA v0.0.2 CLI stdout is unsigned; PostgreSQL cannot contact NOCA or cryptographically authenticate stdout or external `captured_at` timestamps. Capture integrity rests on `NocaProtocolClient`, `SubprocessNocaTransport`, and host `noca` binary integrity.
2. **Trusted-Owner & Superuser Boundary (F-05):** `orbi_migrator` (table/schema/function owner) and PostgreSQL superusers are **inside** the trusted administrative boundary; triggers do **NOT** protect against them because owners/superusers can disable or drop triggers. Hardened runtime security relies strictly on connecting as non-owner, `NOINHERIT`, non-superuser `orbi_app_runtime` verified at startup and every 30 seconds (§11.5). Explicit local-dev override (`noca_enforce_least_privilege_db_role=False`) logs `WARN` and is prohibited in production.
3. **Unresponsive OS Kernel Threads (F-01):** Python cannot forcefully terminate a thread blocked in an uninterruptible OS call; `asyncio.wait_for(asyncio.shield(handle), timeout=10.0)` bounds shutdown wait without killing the OS thread, while permanent `generation_cancel_event`, stopped heartbeat, held active slots (no replacement assignment), and SQL lease + `version` fencing block late writes.
4. **Irreducible Grant Return-Delivery Boundary:** `noca.authz.grant_signed` cannot prove caller receipt after function return (`<= 300s` TTL + single-use consumption).
5. **Phase 3+ Scope:** Cross-sandbox post-check/pre-`Popen` desktop fencing (`MOD-14`) and pre-live `noca.execution.force_close_destroyed` remain deferred to Phase 3+.
6. **Stage B Execution Pending:** No runtime code, migrations, PostgreSQL operations, or NOCA subprocesses were executed during M0.

---

## 16. Consolidated v7.2 Resolution Matrix (Canonical F-01–F-05 & B-1–B-4)

| ID | Topic | Updated v7.2 Section(s) | Exact Resolution Incorporated | Stage B Verification *(Unexecuted)* |
| :--- | :--- | :--- | :--- | :--- |
| **F-01** | **Bounded lease fencing** | §1, §3.2, §6, §9, §10 (#2, #6, #7), §12.0–§12.6, §14.2–§14.3 | Formalized bounded timeouts (`65s` stop / `60s` lease / `20s` heartbeat / `15s` reconcile CLI / `10s` thread join), worker/token/`version` fencing (non-version-bumping `§12.3` heartbeat preventing self-fencing), uncertain-outcome handling, strict prohibition on replacement assignment on uncertainty, and Psycopg v3 `with conn.transaction():` ownership. | `PG-F01` & §14.3 deterministic/stub-process fencing & uncertain-outcome tests. |
| **F-02** | **PostgreSQL least-privilege audit** *(+ B-2)* | §1, §3, §5.3, §11.1 (Step 5), §11.5–§11.6, §13, §14.2, §14.4 | Complete Role ACL Matrix (§11.6), `PUBLIC` grant revocation, `WITH GRANT OPTION` (`is_grantable`) prohibition, column ACL (`has_any_column_privilege` + `attacl`) checks, table-linked sequence ACL (`pg_depend` + `has_sequence_privilege`) checks, function ownership/security & hardened `proconfig` validator (exact `regprocedure` OID, explicitly aliased `unnest(...) AS cfg(setting)`, closed exact-identifier regex), and **30-second periodic privilege-drift verification**. | `PG-F02` (ACL, `PUBLIC`, grant-option, column-ACL, sequence-ACL, 30s drift, and PG 14–17 `proconfig` matrix). |
| **F-03** | **`STOPPING` / `STOP_REQUESTED` guard** | §7, §9, §10 (#3, #6), §11.1 (Steps 1b & 3), §12.5, §12.8, §12.9a–d, §12.9g, §14.2 | Added general table CHECK `ck_noca_executions_stopping_has_kill_switch` (`status <> 'STOPPING' OR kill_switch_state <> 'NONE'`) separately from the stricter locked-transition predicate **`e.kill_switch_state = 'STOP_REQUESTED'`** enforced on `STOPPING` rows in `§12.9b`, `§12.9c`, `§12.9d`, and **`§12.9g`** (plus legacy `0022` `STOPPING` normalization and non-`NONE` in `§12.5 STOP_WORKER`/`§12.9a`). | `PG-F03` (`CHECK` rejection + 0-row rollback on `kill_switch_state <> 'STOP_REQUESTED'`, including `'NOCA_TASK_STOP_CONFIRMED'`, in locked `§12.9b–d` and `§12.9g` `STOPPING` TXs). |
| **F-04** | **Fail-closed DDL and migration drift** | §10 (#8), §11.1 (Steps 0–4), §11.4, §14.2 | Strictly uses `CREATE FUNCTION` (never `CREATE OR REPLACE`) and omits DDL `IF NOT EXISTS`; expanded Step 0 preflight to assert all 4 baseline `0022` tables and 15 baseline columns exist while zero `0023` tables, columns, indexes, constraints, functions, or triggers pre-exist. | `PG-F04` (pre-existing table/column/index/constraint/function/trigger & missing `0022` column abort & rollback + clean round-trip). |
| **F-05** | **Legacy marker and trusted-owner boundary** | §5.1, §5.3, §10 (#3), §11.1 (Steps 1b, 1c, 5), §11.3, §11.5–§11.6, §14.2, §15 (#2) | Enforced strict backfill-before-trigger ordering (Step 1 → Step 1b legacy `STOPPING` backfill → Step 1c `trg_noca_executions_legacy_marker_guard` protecting immutable `is_legacy_0022_backfill` & `kill_switch_evidence` markers); explicitly placed `orbi_migrator` (owner) and superusers inside the trusted admin boundary without claiming trigger protection against the table owner. | `PG-F05` (legacy `0022` `STOPPING` upgrade + runtime forgery/removal rejections + non-owner startup check). |
| **B-1–B-4** | **Consolidated handoff, `proconfig`, PG 14–17 & `MOD-09`** | Entire doc, §2, §8.1, §11.5, §14.4 | Standalone consolidated v7.2 doc (B-1), hardened `proconfig` validator (B-2), ephemeral PG 14–17 test matrix leaving `docker-compose.yml` unchanged (B-3), and existing `model.fga` OpenFGA mapping leaving `MOD-09` unchanged (B-4). | §14.2–§14.4 Stage B verification gates. |
