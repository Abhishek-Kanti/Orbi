# Orbi × NVIDIA NOCA — Phase 3 P3-0B Completion Report

- **Branch / P3-0A Checkpoint:** `feature/noca` built on `befb8fa93d3c4d8ff085da93e25be5f6f514e0ed` (pushed exclusively to `origin/feature/noca`; `main` untouched at `4a7b34d0ff8bb7116dbe500a2028ad4b71d3dd0d`)
- **P3-0B Design Contract:** [phase-3-p30b-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-3-p30b-design.md)
- **Live Execution Guard:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION` remains hard-disabled `False` throughout P3-0B; backend selection (`ORBI_DESKTOP_AUTOMATION_BACKEND="noca"`) is strictly distinct from permitting live execution.

---

## 1. Simplified Architecture & Implementation Decisions

1. **NOCA as Default Desktop Automation Backend (`ORBI_DESKTOP_AUTOMATION_BACKEND="noca"`):**
   - **Orbi-Managed MOD-19 NVIDIA NOCA (`MOD19_NOCA`)** is the default desktop automation backend in `OrbiSettings` while keeping `noca_enabled=False` and `noca_allow_live_execution=False` hard-locked until controlled live execution is authorized.
   - **MOD-14 Windows Desktop Companion (`MOD14_COMPANION`)** is preserved intact as an explicitly opt-in legacy alternative (`windows_companion_enabled=False` by default), prevented from simultaneously controlling the same desktop with NOCA while retaining emergency stop (`desktop.kill_switch`) and screenshot/verification utilities.
   - **Standalone Native NOCA CLI** requires zero upstream NOCA modifications and remains usable without Orbi running.
2. **Zero New OpenFGA Relations Required:** Existing unmodified `MOD-09` [model.fga](file:///f:/Projects/Orbi/src/orbi/modules/mod09_authz/model.fga) relations (`tenant#admin`, `instance#operator`) combined with live PostgreSQL `OWNER` membership, single-use HKDF-SHA256 `NocaAuthorizationGrant`, and ADR-004 cryptographic HMAC-SHA256 binding (`orbi.security.canonical.compute_approval_hmac` / `verify_approval_hmac`) satisfy every break-glass authorization requirement without altering `model.fga`.
3. **Zero `MOD-01` Modifications:** Shared desktop ownership binds directly onto `WindowsCompanionClient` (`configure_desktop_ownership(...)`) and `_wrap_companion_call` in `MOD-14`, leaving `MOD-01` Telegram completely untouched.

---

## 2. Shared Desktop Ownership Lifecycle (`orbi_app.desktop_control_leases`)

- **Canonical Desktop Target Identity ([desktop_ownership.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/desktop_ownership.py)):** `canonicalize_desktop_target_identity(...)` deterministically collapses loopback/local host aliases (`127.0.0.1`, `localhost`, `::1`, `[::1]:8765`, `0.0.0.0`, `host.docker.internal`, `host.openshell.internal`, local hostname/FQDN, URLs) to `desktop:local:localhost` (matching Migration `0024` SQL backfill deterministically across hostname/VPN changes unless `local_machine_key` is explicitly overridden), while keeping genuinely distinct remote/VM targets (`desktop:remote:<normalized_host_or_ip>`) independent.
- **Durable Global Exclusivity ([0024_noca_p30b_desktop_locks.py](file:///f:/Projects/Orbi/alembic/versions/0024_noca_p30b_desktop_locks.py)):** `orbi_app.desktop_control_leases` uses `PRIMARY KEY (canonical_desktop_id)` across all tenants, workers, sandboxes, and backends (`MOD14_COMPANION` vs `MOD19_NOCA`) with monotonic `generation_id` fencing and states `FREE | ACTIVE | UNCERTAIN_HELD`.
- **No Time/Expiry Release:** Expired `lease_expires_at`, elapsed time, or worker disappearance **never** release `ACTIVE` or `UNCERTAIN_HELD` ownership. Competing callers fail closed (`DesktopOwnershipConflictError` / `DesktopOwnershipUncertainError`).
- **Evidence-Backed Release Only:** Releasing ownership requires validated `DesktopReleaseEvidence` (`execution_terminal=True`, `desktop_activity_ceased=True`, non-blank `evidence_source`, 64-hex SHA-256 digest, fresh UTC `verified_at`) plus exact `(owner_backend, owner_worker_id, owner_token, generation_id)` fencing (or atomic authorized break-glass).
- **MOD-14 Integration ([client.py](file:///f:/Projects/Orbi/src/orbi/modules/mod14_windows/client.py), [tools.py](file:///f:/Projects/Orbi/src/orbi/modules/mod14_windows/tools.py)):** All 14 desktop-mutating MOD-14 tools acquire fenced `MOD14_COMPANION` ownership, re-verify fencing before companion HTTP dispatch, release with evidence on clean completion, and transition to `UNCERTAIN_HELD` (never releasing) on `CompanionUncertainOutcomeError`. `desktop.kill_switch` always bypasses normal ownership so emergency stop remains available even when NOCA or an uncertain lease holds the desktop.

---

## 3. Native NOCA CLI Compatibility & Enforcement Limitations

- **Upstream Phase 0 Reality:** Pinned `NVIDIA/NOCA v0.0.2` (`0807956d`) and `noca-controllers-windows-v0.0.2.zip` expose no external desktop-lock endpoint or controller fencing header. Unmodified standalone native `noca` CLI invocations therefore cannot participate in Orbi's PostgreSQL lock.
- **Supported Modes (`ORBI_NOCA_EXTERNAL_CLI_MODE`):**
  1. `separate_target_isolated` *(default/recommended)*: Standalone native NOCA CLI uses its own dedicated VM/desktop target and sandbox; Orbi targets a separate `canonical_desktop_id`.
  2. `same_desktop_cooperative_detect` *(opt-in)*: `NocaQueueDispatcher` runs fail-closed `list_tasks_complete(...)` + `detect_external_cli_tasks(...)` before launch (refusing launch and holding `UNCERTAIN_HELD` without touching any external task) and post-launch check-to-launch race corroboration (`external_cli_race_detected`), while strictly never adopting, resuming, stopping, or modifying externally launched tasks.
- **Honest Limitation Disclosure:** Cooperative task-list detection narrows but **cannot mathematically eliminate** a sub-millisecond check-to-launch race against arbitrary unmanaged external CLI invocations on the same desktop. Guaranteed exclusion requires `separate_target_isolated` or operating exclusively through Orbi.

---

## 4. Break-Glass Authorization & Evidence Contracts (`noca.execution.force_close_destroyed`)

- **Authorization & Cryptographic Binding ([service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/service.py), [authz.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/authz.py), [desktop_ownership.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/desktop_ownership.py)):**
  - Requires live PostgreSQL active `OWNER` + OpenFGA `tenant#admin` + OpenFGA `instance#operator` + single-use HKDF-SHA256 `NocaAuthorizationGrant(action=noca.execution.force_close_destroyed)` + explicit human ADR-004 `BreakGlassApprovalProof` signed via `compute_approval_hmac` / `verify_approval_hmac` over `(approval_id, approver_user_id, tenant_id, execution_id, sandbox_id, desktop_target_id, canonical_desktop_id, sandbox_destroy_evidence_sha256, desktop_halt_evidence_sha256, reason, expires_at)`.
  - Never automatic; available even when `noca_enabled=False`.
- **Independent Evidence, Recovery-State Restriction & Atomic Transaction ([store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/store.py)):**
  - `ForceCloseDestroyedEvidence` rejects missing, stale (`>300s`), future-skewed (`>5s`), malformed-digest, non-independent/reused-digest (`sandbox_probe_sha256 == desktop_probe_sha256`, `non_independent_evidence`), or contradictory (`contradictory_live_task_observed=True`) evidence before DB mutation, emitting rollback-surviving MOD-15 `noca.break_glass.force_close_rejected` denial audits.
  - Inside one atomic PostgreSQL transaction (`force_close_destroyed_atomic`), verifies `(execution_id, tenant_id, sandbox_id, desktop_target_id, canonical_desktop_id)`, restricts force-close strictly to recovery states (`RECOVERY_REQUIRED`, `INTERRUPTED`, `STOPPING`; active non-recovery states such as `RUNNING`/`QUEUED`/`STARTING`/`AWAITING_FEEDBACK`/`PAUSED` fail closed with `execution_not_in_recovery_state`), enforces idempotency (`orbi_app.noca_force_close_ops`, append-only `SELECT, INSERT`) and replay rejection (`grant_replayed`, `approval_replayed`, `NocaIdempotencyConflictError`), transitions execution to `FAILED` (`force_closed_sandbox_destroyed`) with `noca_stop_confirmed=False` (never fabricating NOCA terminal confirmation), releases `desktop_control_leases` **only** when held by `MOD19_NOCA` for that exact `execution_id`, and writes MOD-15 `noca.break_glass.force_close_completed` in the same transaction.
  - **Live Least-Privilege Coverage ([privileges.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/privileges.py)):** `verify_noca_db_privilege_contract` enforces `P30B_PRIVILEGE_AUDIT_SQL` (6 additional F-02 checks, 43/43 total on Migration `0024+`) covering non-ownership, zero `PUBLIC` grants, zero `WITH GRANT OPTION`, zero `DELETE`/`TRUNCATE` on `desktop_control_leases`, and zero `UPDATE`/`DELETE`/`TRUNCATE` on `noca_force_close_ops`, while preserving 37/37 checks on pre-0024 databases.
  - **Live PG Defect Caught & Fixed:** Removed redundant `FOR UPDATE` on append-only `orbi_app.noca_force_close_ops` (which rightly failed `InsufficientPrivilege` under least-privilege `orbi_app_runtime` because `UPDATE` is revoked); serialization is already guaranteed by `pg_advisory_xact_lock`.

---

## 5. Orphaned-Thread Safety Verification

- Added thread-safe `RuntimeShutdownFence` shared across `OrbiRuntimeContainer`, `NocaService`, `NocaPrivilegeDriftMonitor`, `NocaStopRecoverySupervisor`, `NocaEmergencyStopRecoveryWorker`, `NocaReconciler`, and `NocaQueueDispatcher`.
- `OrbiRuntimeContainer.stop()` calls `noca_shutdown_fence.invalidate(...)` **before** `DatabasePools.close()`, while preserving bounded shutdown and honest `STOPPED_UNCLEAN` reporting. Python cannot forcibly terminate OS threads blocked in uninterruptible calls; instead, late-waking startup, privilege-monitor, and stop-recovery threads check `is_invalidated` before touching pools, audits, transport, or ownership—and SQL F-01 + generation fencing reject any stale write or ownership release without disturbing replacement workers.

---

## 6. Files Changed (P3-0B Scope Only, Uncommitted)

- **Added (6):**
  - [0024_noca_p30b_desktop_locks.py](file:///f:/Projects/Orbi/alembic/versions/0024_noca_p30b_desktop_locks.py)
  - [desktop_ownership.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/desktop_ownership.py)
  - [phase-3-p30b-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-3-p30b-design.md)
  - [phase-3-p30b-completion-report.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-3-p30b-completion-report.md)
  - [test_phase3_p30b_unit.py](file:///f:/Projects/Orbi/tests/noca/test_phase3_p30b_unit.py)
  - [test_phase3_p30b_live_postgres.py](file:///f:/Projects/Orbi/tests/noca/test_phase3_p30b_live_postgres.py)
- **Modified (14):**
  - [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py), [config.py](file:///f:/Projects/Orbi/src/orbi/config.py)
  - [client.py](file:///f:/Projects/Orbi/src/orbi/modules/mod14_windows/client.py), [tools.py](file:///f:/Projects/Orbi/src/orbi/modules/mod14_windows/tools.py)
  - [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/__init__.py), [authz.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/authz.py), [errors.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/errors.py), [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/models.py), [privileges.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/privileges.py), [protocol.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py), [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/service.py), [store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/store.py), [workers.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/workers.py)
  - [test_telegram_and_app.py](file:///f:/Projects/Orbi/tests/m5/test_telegram_and_app.py) (`test_m5_exact_schema_tables` updated for `desktop_control_leases` & `noca_force_close_ops`)

---

## 7. Exact Verification Commands, Exit Codes & Results (Separated by Category)

### A. Pure In-Memory / Mocked Unit Verification (Zero DB / Zero Docker — Post-Closure Fixes)
- Command: `pytest tests/noca/ --ignore=tests/noca/test_phase1_postgres_concurrency.py --ignore=tests/noca/test_phase2_stage_b_live_infra.py --ignore=tests/noca/test_phase3_p30a_verification_closure.py --ignore=tests/noca/test_phase3_p30b_live_postgres.py -q`
- Exit code: **`0`** | Result: **218 passed, 0 failed, 8 skipped** (skipped = P3-0A live DB tests without live env vars; 8.66s)

### B. Live PostgreSQL 16 (Least-Privilege `orbi_app_runtime`) & Live OpenFGA Verification (Post-Closure Fixes)
- Command 1: `pytest tests/noca/test_phase3_p30b_live_postgres.py -v --tb=short` (disposable `pgvector/pgvector:pg16` + `openfga/openfga:v1.8.0`)
  - Exit code: **`0`** | Result: **5 passed, 0 failed, 0 skipped** (40.90s — verifies 43/43 F-02 checks + live 0024 ACL tamper detection, `RUNNING`-state break-glass rejection, Barrier(2) MOD-14 vs MOD-19 concurrency, external CLI conflicts/races, and orphaned-thread late wakeup)
- Command 2: `pytest tests/noca/test_phase2_stage_b_live_infra.py -v --tb=short` (executed in combined run on disposable PG 16 + OpenFGA)
  - Result: **4 passed, 0 failed, 0 skipped** (confirms 37/37 pre-0024 F-02 parity, SQL contracts, and live OpenFGA)
- Prior pre-fix full regression runs on identical P3-0B baseline: M0+M5 (`14/14`), P3-0A + Phase 1 live (`11/11`), and MOD-14 real Windows Companion (`13/13` across I4, I5, DC-1, DC-2).

### C. Static Compile & Diff Hygiene
- `python -m py_compile` on all modified/new P3-0B Python modules: exit code **`0`**.
- `git diff --check`: exit code **`0`**.

---

## 8. Remaining Blockers, Deferred Real NOCA Verification & Infrastructure Cleanup

- **Remaining P3-0B Blockers:** None.
- **Next Stage (P3-0C):** Real WSL2 Ubuntu 24.04 + pinned `OpenShell v0.1.4` + pinned `NVIDIA/NOCA v0.0.2` installation, pinned Windows controller staging, and native CLI readiness verification (while keeping `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False`).
- **Disposable Infrastructure Cleanup Confirmed:** Removed disposable containers `orbi-p30b-fix-pg16` and `orbi-p30b-fix-fga` in `finally` blocks; existing `orbi-postgres`/`orbi-openfga` remain untouched.
