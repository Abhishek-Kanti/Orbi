# Orbi × NVIDIA NOCA — Phase 3 P3-0A Verification Closure Report

- **Branch / Base Checkpoint:** `feature/noca` (built on Phase 2 checkpoint commit `3e7c9c6f918dc8627200998825b4d8bad3347431`; `main` untouched at `4a7b34d0ff8bb7116dbe500a2028ad4b71d3dd0d`)
- **Authoritative Design Baseline:** [phase-2-integration-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-integration-design.md) (v7.2), [phase-2-completion-report.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-completion-report.md)
- **Scope Statement:** This report documents completion of **Phase 3 Prerequisite P3-0A (Verification Closure)**. Live NOCA execution remains hard-disabled (`ORBI_NOCA_ALLOW_LIVE_EXECUTION=false`), NVIDIA NOCA is not installed or launched, and `MOD-14`, `MOD-01`, `MOD-09/model.fga`, and `docker-compose.yml` remain untouched.

---

## 1. Phase 2 Verification Gaps Closed in P3-0A

| Verification Gap | Resolution | Result |
| :--- | :--- | :---: |
| **Environment-dependent DB failure (`test_db_and_audit.py`)** | Provisioned isolated disposable Docker infrastructure (`orbi-p30a-net`, ephemeral `--rm` PostgreSQL 16 initialized via [init-databases.sql](file:///f:/Projects/Orbi/infra/postgres/init-databases.sql) with separate `orbi` and `openfga` databases, and PG-backed OpenFGA `v1.22.1`). Ran [test_db_and_audit.py](file:///f:/Projects/Orbi/tests/m0/test_db_and_audit.py) completely unmodified with its exact `['openfga', 'orbi']` DB-separation assertion intact. | **PASS (6/6)** |
| **Complete per-transaction §12.9 SQL coverage** | Added live PostgreSQL 16 (`orbi_app_runtime`, `enforce=True`) coverage in [test_phase3_p30a_live_verification_closure.py](file:///f:/Projects/Orbi/tests/noca/test_phase3_p30a_live_verification_closure.py) exercising every variant (`§12.9a`, `§12.9b`, `§12.9c` including legacy `0022` `UNKNOWN` grace anchor, `§12.9d` `COMPLETED`/`FAILED`, `§12.9e` `STOPPED`/`COMPLETED`/`FAILED`, `§12.9f-i`, `§12.9f-ii`, `§12.9g` across all 5 non-terminal states + F-03 `STOPPING`/`STOP_REQUESTED` guard, and `§12.7` busy-target skip) with Statement 1 rollback proofs (`0` orphaned observations). | **PASS** |
| **Deterministic F-01 concurrency barrier matrix** | Verified all 5 required F-01 races live on PostgreSQL 16 using `threading.Barrier(2)` and PostgreSQL `FOR UPDATE` row locks: (1) old worker commits before fencing; (2) fencing commits before old worker mutation (Statement 1 rolled back); (3) different `worker_id` / `lease_token` ownership fencing across all lease-fenced store methods; (4) expired-lease replacement races on both reconcile and stop-recovery claims; (5) uncertain launch outcome holding both `sandbox_id` and `desktop_target_id` unique slots and preventing replacement across sandboxes until evidence-backed convergence. | **PASS** |
| **Startup cancellation & OS-thread completion before DB pool close** | Fixed concrete cancellation and OS-thread drain defects in [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py), [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/service.py), and [privileges.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/privileges.py). Verified live on PG 16 + OpenFGA by cancelling `OrbiRuntimeContainer.start()` mid-`SELECT pg_sleep(0.4)` in `startup_drain_gate` and asserting `os_thread_exited <= pools_close_entered` with zero DB errors. | **PASS** |
| **Bounded shutdown & honest unclean-shutdown reporting** | Added `last_noca_shutdown_state`, `last_shutdown_unclean`, and `WARNING` (`app.stopped_unclean`) reporting to [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py). Verified live on PG 16 + OpenFGA for both clean cooperative shutdown (`STOPPED`, thread exits before `pools.close()`) and unresponsive OS thread exceeding join bound (`0.4s` bounded return `< 2.5s`, `STOPPED_UNCLEAN`, `orphaned_thread_count == 1`, `last_shutdown_unclean is True`, `app.stopped_unclean` warning, and live MOD-15 `noca.stop_recovery.unresponsive_shutdown` audit persisted before pool close). | **PASS** |
| **Full repository regression suite (`pytest tests/ -q`)** | Ran all 628 tests (including all 12 live NOCA Stage B + P3-0A tests) against isolated disposable PG 16 + OpenFGA infrastructure. Fixed concrete lifecycle and fresh-DB test-isolation defects exposed by the run. | **623 passed, 1 failed, 4 skipped** *(see §3)* |

---

## 2. Implementation & Test-Isolation Fixes

### Runtime & Lifecycle Fixes
1. **[container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py):**
   - Changed `OrbiRuntimeContainer.start()` rollback handler from `except Exception:` to `except BaseException:` so `asyncio.CancelledError` cleanly invokes `await self.stop()` (draining Plane 2 OS threads before closing OpenFGA and `DatabasePools`).
   - Added honest `last_noca_shutdown_state` and `last_shutdown_unclean` tracking in `stop()` before clearing supervisor references, logging `WARNING` (`app.stopped_unclean`) when Plane 2 finishes in `STOPPED_UNCLEAN`.
2. **[service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/service.py) & [workers.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/workers.py):**
   - Added `_run_startup_thread_bounded` (`loop.run_in_executor` + `asyncio.shield` + bounded join wait using `NocaStopRecoverySupervisor.shutdown_join_timeout_seconds`) for `run_startup_check` and `run_startup_drain_gate` in `start_plane2()` so startup cancellation drains active DB OS threads before `DatabasePools.close()`.
   - Fixed `NocaService.get_readiness_snapshot()` so explicit local-dev `noca_enforce_least_privilege_db_role=False` honestly keeps `noca_db_least_privilege_verified=False` without blocking `/readyz` on non-NOCA dev runs, while preserving 100% identical fail-closed behavior under production default `enforce=True`.
3. **[privileges.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/privileges.py):**
   - Replaced `asyncio.to_thread(self.run_once)` in `NocaPrivilegeDriftMonitor._loop()` with a tracked shielded executor future drained boundedly in `stop(join_timeout_seconds=...)` with `unclean_shutdown` and `orphaned_thread_count` reporting.

### Fresh-DB & Test-Isolation Fixes
- [test_phase1_postgres_concurrency.py](file:///f:/Projects/Orbi/tests/noca/test_phase1_postgres_concurrency.py): Marked test active `STARTING` executions `COMPLETED` in `finally:` so Phase 1 concurrency tests do not leave active rows tripping Phase 2's fail-closed startup drain gate in subsequent tests.
- [test_telegram_and_app.py](file:///f:/Projects/Orbi/tests/m5/test_telegram_and_app.py): Updated `test_m5_exact_schema_tables` with the 6 authoritative MOD-19 NOCA tables (`noca_consumed_grants`, `noca_desktop_targets`, `noca_executions`, `noca_hil_requests`, `noca_observations`, `noca_sandboxes`).
- [test_phase2_m2_transport_and_protocol_unit.py](file:///f:/Projects/Orbi/tests/noca/test_phase2_m2_transport_and_protocol_unit.py): Cleared `ORBI_NOCA_*` env vars via `monkeypatch` in `test_config_phase2_noca_defaults_and_bounds`.
- [test_phase2_m5_container_and_readiness_unit.py](file:///f:/Projects/Orbi/tests/noca/test_phase2_m5_container_and_readiness_unit.py): Added `test_enforce_least_privilege_false_keeps_verified_flag_honest_without_blocking_dev_readiness`.
- [test_m6_4_stage3_container_telegram_and_reconciliation.py](file:///f:/Projects/Orbi/tests/m6/test_m6_4_stage3_container_telegram_and_reconciliation.py) & [test_m6_7_stage2_outbox_reliability_and_versioning.py](file:///f:/Projects/Orbi/tests/m6/test_m6_7_stage2_outbox_reliability_and_versioning.py): Kept `start()`, `check_readiness()`, and `stop()` inside one `asyncio.run(...)` so the event loop stays alive instead of cancelling Plane 2 tasks prior to `check_readiness()`.
- [test_v01_desktop_verification_and_context_budget.py](file:///f:/Projects/Orbi/tests/v01/test_v01_desktop_verification_and_context_budget.py): Registered `build_desktop_inspect_controls_definition()` via `ToolRegistry` and bound its `tool_version` on fresh DBs.
- [test_v11_verification_foundation.py](file:///f:/Projects/Orbi/tests/verification/test_v11_verification_foundation.py): Passed `action_res.tool_version` (`"1.1.0"`) rather than stale hardcoded `"1.0.0"` on fresh DBs.

---

## 3. Exact Test Evidence

| Suite / Command | Exit Code | Counts |
| :--- | :---: | :--- |
| `alembic upgrade head; pytest tests/m0/test_db_and_audit.py -q` *(disposable PG 16 + OpenFGA)* | `0` | **6 passed, 0 failed, 0 skipped** (1.32s) |
| `pytest tests/noca/test_phase3_p30a_live_verification_closure.py tests/noca/test_phase2_stage_b_live_infra.py -v --tb=short` *(PG 16 `orbi_app_runtime` + live OpenFGA)* | `0` | **12 passed, 0 failed, 0 skipped** (118.69s) |
| `pytest tests/ -q --tb=short` *(full repo suite on disposable PG 16 + OpenFGA including all 12 live NOCA tests)* | `1` | **623 passed, 1 failed, 4 skipped** (16m25s) |
| `pytest tests/v01/test_v01_i5_windows_vision.py -v --tb=short` *(standalone rerun of the 1 full-suite failure)* | `0` | **3 passed, 0 failed, 0 skipped** (37.90s) |
| `git diff --check; pytest tests/noca/test_phase2_m1..m6_unit.py -q` *(clean-env MOD-19 Phase 2 unit suite)* | `0` | **192 passed, 0 failed, 0 skipped** (11.06s) |

- **Skipped (4):** Live external credential smoke tests (`tests/m4/test_gemini_live_smoke.py`, 2 tests in `tests/m5/test_live_smoke.py`, `tests/m6/test_m6_3_stage2_embeddings_and_outbox.py`) requiring live Gemini, Telegram, or Cohere API keys.
- **Full-suite Windows GUI failure (`1 failed`):** `tests/v01/test_v01_i5_windows_vision.py::test_real_windows_owner_drawn_canvas_vision_perception_click_and_guards` (`assert disk_state["blue_clicks"] == 1`, observed `0`) during the 16m25s full desktop run. Although it passed in the preceding full run and passed standalone (`3/3` in `37.90s`), it remains an acknowledged live Windows desktop GUI focus/test-isolation risk rather than dismissed as proven deterministic.

---

## 4. Remaining Limitations & Outstanding Concerns Carried to P3-0B / P3-0C

1. **Orphaned-Thread Late-Wakeup Safety Concern (Addressed in P3-0B):**
   - Python cannot forcibly terminate an OS thread blocked in an uninterruptible call; P3-0A bounded shutdown (`STOPPED_UNCLEAN`) closes `DatabasePools` after `shutdown_join_timeout_seconds` expires.
   - P3-0B must explicitly harden and prove via deterministic late-completion regression tests that an unresponsive startup, privilege-monitor, or stop-recovery thread waking up **after** shutdown or ownership revocation cannot: (a) unsafely access invalidated runtime resources, (b) perform stale DB mutations, (c) issue new desktop commands, (d) release desktop ownership after being superseded, or (e) interfere with a replacement worker.
2. **Windows GUI Full-Suite Test Isolation:** `test_real_windows_owner_drawn_canvas_vision_perception_click_and_guards` passed standalone (`3/3`) but failed once during the 16m25s full desktop run due to live desktop window focus sensitivity.
3. **Actual NVIDIA NOCA Execution Deferred:** Real `noca v0.0.2` / `OpenShell v0.1.4` / Windows controller execution remains deferred to P3-0C/P3-1; `ORBI_NOCA_ALLOW_LIVE_EXECUTION` stays hard-disabled `False`.
4. **Disposable Infrastructure Cleanup Confirmed:** `orbi-p30a-pg16`, `orbi-p30a-openfga`, and `orbi-p30a-net` were stopped and removed cleanly; existing `orbi-postgres` and `orbi-openfga` remained untouched (`Exited (0)`).
