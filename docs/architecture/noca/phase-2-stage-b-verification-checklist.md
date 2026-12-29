# Orbi × NVIDIA NOCA — Phase 2 Stage B Verification Checklist

- **Status:** Ready for Stage B Authorization *(NOT EXECUTED during M1–M6; Docker Engine stopped)*
- **Branch / Base:** `feature/noca` (base commit `2bc2e3c9f9e692c3bb0666a0b5b58213e204cb66`, Phase 1)
- **Authoritative Spec:** [phase-2-integration-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-integration-design.md) (Stage A — Revised **v7.2**)
- **Strict Scope Boundary:** Live new-task NOCA execution (`ORBI_NOCA_ALLOW_LIVE_EXECUTION=false`, `SubprocessNocaTransport.allow_live_execution=False`) remains hard-disabled throughout Phase 2 Stage B. Zero live NOCA/OpenShell invocations; zero modifications to `docker-compose.yml`, `MOD-01`, `MOD-14`, `MOD-09`/`model.fga`, Phase 0 fixtures, or Migration `0022`.

---

## 1. Infrastructure Requirements (Prerequisites Before Starting Stage B)

1. **Docker Engine Running** (local `orbi-postgres` PG 16 + `orbi-openfga` containers started via existing `docker-compose.yml`, plus ephemeral PG 14/15/17 verification containers via `docker run --rm`).
2. **Disposable Database Discipline (v7.2 §14.1):**
   - All destructive migration round-trips (`0022 -> 0023 -> tests -> downgrade 0022 -> upgrade 0023`), privilege-mutation tests, and concurrency races MUST execute **exclusively** against ephemeral databases named `orbi_noca_p2_test_<uuid8>`, dropped in `finally:`.
   - Never run `alembic downgrade` or privilege-tampering tests against a shared dev, staging, or production database.
3. **Database Roles Provisioned Inside Each Ephemeral Test DB:**
   - `orbi_migrator` — Non-superuser migration/table/schema/function owner (runs `alembic upgrade` and `alembic downgrade`; trusted admin boundary per F-05).
   - `orbi_app_runtime` — `LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE` untrusted runtime role (connects via `DatabasePools._app_pool`).
   - `orbi_leaky_parent` — Auxiliary role used exclusively by `PG-F02` negative inheritance tests.
4. **OpenFGA Service Running:** Unmodified `MOD-09` `model.fga` bootstrapped via `AuthorizationService.bootstrap(...)` against the running local OpenFGA instance (for live `NocaAuthorizer` integration tests).
5. **Python Virtual Environment:** `.venv\Scripts\pytest.exe` and `.venv\Scripts\alembic.exe` with `psycopg 3.2+`, `pydantic`, `fastapi`, and `pytest`.

---

## 2. Executable Stage B Verification Gates

### Gate SB-1 — Migration `0023` Round-Trip & Drift Preflight (`PG-F04`, `PG-F05`)
- **Objective:** Prove Migration [0023_noca_phase2_idempotency_and_reconcile.py](file:///f:/Projects/Orbi/alembic/versions/0023_noca_phase2_idempotency_and_reconcile.py) executes cleanly on live PostgreSQL 14, 15, 16, and 17.
- **Checks:**
  - [ ] Clean upgrade `0001 -> 0022`, seed pre-0023 `STARTING` and legacy `STOPPING` (`kill_switch_state='NONE'`, `active_stop_operation_id=NULL`) rows, run `alembic upgrade 0023_noca_p2_idemp_reconcile` as `orbi_migrator`.
  - [ ] Confirm Step 1b executes BEFORE Step 1c: all pre-0023 rows receive `is_legacy_0022_backfill = TRUE`; legacy `STOPPING` row receives non-NULL `active_stop_operation_id`, `kill_switch_state = 'STOP_REQUESTED'`, and `kill_switch_evidence.legacy_0022_stop_backfill = true`.
  - [ ] Confirm post-0023 runtime `INSERT` as `orbi_app_runtime` defaults `launch_provenance = 'CLAIMED_NOT_LAUNCHED'`, rejects `launch_provenance = 'UNKNOWN'` (`ck_noca_executions_unknown_only_legacy`), rejects `is_legacy_0022_backfill = TRUE`, rejects forging `legacy_0022_stop_backfill`, and rejects flipping `is_legacy_0022_backfill` on `UPDATE`.
  - [ ] Drift preflight (`PG-F04`): pre-creating any single `0023` table, column, index, constraint, function, or trigger—or dropping a required `0022` baseline column—aborts `upgrade 0023` and leaves `alembic_version = 0022_noca_execution_bridge`.
  - [ ] Clean round-trip on disposable DB: `0022 -> 0023 -> downgrade 0022 -> upgrade 0023` succeeds with zero leftover objects.

### Gate SB-2 — Least-Privilege, ACL Matrix, 30s Drift Latch & `proconfig` Matrix (`PG-F02`)
- **Objective:** Verify all 37 catalog checks in [privileges.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/privileges.py) against live PG 14–17 catalogs.
- **Checks:**
  - [ ] `verify_noca_db_privilege_contract(pools, enforce=True)` passes 37/37 when connected as `orbi_app_runtime` (after `0023` Step 5).
  - [ ] Direct `UPDATE`/`DELETE`/`TRUNCATE` on `orbi_app.noca_observations` and `CREATE` in `orbi_app` as `orbi_app_runtime` fail with `InsufficientPrivilege`; `orbi_app.consume_noca_observation(...)` succeeds once and returns 0 rows on replay.
  - [ ] Negative ACL tamper tests (each MUST fail `PRIVILEGE_AUDIT_SQL` and raise `NocaPrivilegeContractError`):
    - [ ] `GRANT USAGE ON SCHEMA orbi_app TO PUBLIC` / `GRANT SELECT ON noca_observations TO PUBLIC` / `GRANT EXECUTE ON consume_noca_observation TO PUBLIC`
    - [ ] `GRANT SELECT ON orbi_app.noca_observations TO orbi_app_runtime WITH GRANT OPTION`
    - [ ] `GRANT UPDATE (consumed_at) ON orbi_app.noca_observations TO orbi_app_runtime` (column-level ACL bypass)
    - [ ] Attaching a table-linked sequence owned by `noca_observations` with `PUBLIC` or `orbi_app_runtime` `USAGE`/`UPDATE`/`GRANT OPTION`
    - [ ] Changing owner of `orbi_app`, any of the 6 NOCA tables, or `consume_noca_observation` to `orbi_app_runtime`
    - [ ] Disabling `trg_noca_observations_guard` or `trg_noca_executions_legacy_marker_guard` (`tgenabled <> 'O'`)
  - [ ] **30-second runtime drift latch:** Mutating an ACL mid-run causes `NocaPrivilegeDriftMonitor.run_once()` to permanently latch `drift_latched = True`, set `is_verified = False`, emit `noca.security.privilege_drift_detected`, flip `/readyz` to HTTP `503`, and block Plane 3 `NocaService` / `NocaReconciler` / `NocaQueueDispatcher` mutations—even after restoring the ACL.
  - [ ] **`proconfig` SQL regex parity across PG 14, 15, 16, 17:** Accepts `pg_catalog, orbi_app` and `"pg_catalog", "orbi_app"`; rejects reversed order, extra schemas (`public`, `$user`), quoted-comma injection, escaped-quote injection, uppercase, empty string, and trailing newline.

### Gate SB-3 — Live §12 SQL Contracts, F-01 Lease Fencing, F-03 Guards & Concurrency (`PG-F01`, `PG-F03`)
- **Objective:** Prove every SQL statement in [store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/store.py) against live PostgreSQL transactions and concurrent worker races.
- **Checks:**
  - [ ] **F-01 Non-version-bumping heartbeat (`§12.3`):** 3 consecutive `renew_reconciliation_lease` calls extend `lease_expires_at` while keeping `version` unchanged, allowing `§12.9a` to commit cleanly with original `expected_version`.
  - [ ] **F-01 Competing fence & uncertain outcome:** Competing `TX-STOP-1` (`§12.8`) bumps `version` + swaps `lease_token`, causing stale worker's `§12.5` / `§12.9a–g` to return 0 rows (`NocaStaleLeaseError`) and roll back Statement 1 (`0` rows left in `noca_observations`, pooled connection returned `IDLE`). Partial unique indexes reject any replacement execution on a sandbox or desktop target held by `STARTING`/`INTERRUPTED`/`STOPPING`.
  - [ ] **F-01 Pre-launch vs. post-attempt guard:** `§12.5 DISPATCHER_START -> FAILED` with allowlisted `error_code = 'invalid_arguments'` succeeds ONLY on `CLAIMED_NOT_LAUNCHED AND launch_attempted_at IS NULL`, and affects **0 rows** after `§12.4 mark_launch_attempted`.
  - [ ] **F-03 `STOPPING` / `STOP_REQUESTED` guards:**
    - [ ] Table CHECK `ck_noca_executions_stopping_has_kill_switch` rejects `status='STOPPING'` with `kill_switch_state='NONE'`.
    - [ ] `§12.9b`, `§12.9c`, `§12.9d`, and `§12.9g` (on `STOPPING` rows) reject BOTH `kill_switch_state = 'NONE'` AND already-advanced `kill_switch_state = 'NOCA_TASK_STOP_CONFIRMED'` (0 rows + full rollback of Statement 1 `noca_observations`).
  - [ ] **Observation kind & grace enforcement:** `§12.9b` / `§12.9f-i` accept `DEFENSIVE_ABSENCE` ONLY; `§12.9c` / `§12.9f-ii` accept `CORROBORATED_ABSENCE` ONLY with `captured_at >= grace_deadline` AND `clock_timestamp() >= grace_deadline`; `§12.9g` rejects terminal `TASK_STATUS` states and clears `queued_query`.
  - [ ] **Concurrency (`threading.Barrier`):** Multi-worker `claim_next_stopping_for_recovery`, `claim_next_for_reconciliation`, `claim_next_queued_for_dispatch` (with `UniqueViolation` continuation), `create_execution_with_grant` idempotency race, and single-use `noca_consumed_grants` replay race (exactly 1 wins; loser rolls back and persists independent-connection `noca.authz.grant_rejected`).

### Gate SB-4 — Live OpenFGA / PostgreSQL Authz, Container Lifespan & Regression
- **Objective:** Prove end-to-end integration against live OpenFGA, `OrbiRuntimeContainer`, and full repository tests.
- **Checks:**
  - [ ] Live `NocaAuthorizer` + `PostgresNocaIdentityLookup` + unmodified `MOD-09` `AuthorizationService` passes all §8.1 allow/deny matrix cases (`tenant#admin`, `tenant#member`, `instance#operator`, `instance#member_user`, inactive user, cross-tenant, and crash-honest 5-event audit persistence in `orbi_app.audit_events`).
  - [ ] `OrbiRuntimeContainer` lifespan start/stop against live PG + OpenFGA: Plane 2 starts unconditionally even when `enable_background_workers=False` and `noca_enabled=False`; `/readyz` returns `200` when healthy and `503` on F-02 drift; shutdown stops Plane 2 before closing pools.
  - [ ] Existing Phase 1 PostgreSQL concurrency suite passes unchanged:
    ```powershell
    .\.venv\Scripts\pytest.exe tests/noca/test_phase1_postgres_concurrency.py -q
    ```
  - [ ] Full repository regression suite passes with zero regressions:
    ```powershell
    .\.venv\Scripts\pytest.exe tests/ -q
    ```

---

## 3. PostgreSQL 14–17 Ephemeral Container Matrix Commands (B-3)

`docker-compose.yml` remains unmodified. Run the ephemeral PG 14, 15, 16, and 17 checks using standalone disposable containers:

```powershell
# Example per PG version (repeat for 14, 15, 16, 17 with distinct host ports 55414..55417)
docker run -d --rm --name orbi-noca-pg14 -e POSTGRES_PASSWORD=postgres -p 55414:5432 postgres:14-alpine
docker run -d --rm --name orbi-noca-pg15 -e POSTGRES_PASSWORD=postgres -p 55415:5432 postgres:15-alpine
docker run -d --rm --name orbi-noca-pg16 -e POSTGRES_PASSWORD=postgres -p 55416:5432 postgres:16-alpine
docker run -d --rm --name orbi-noca-pg17 -e POSTGRES_PASSWORD=postgres -p 55417:5432 postgres:17-alpine
```

For each version, execute the Stage B PostgreSQL verification suite (to be added under `tests/noca/test_phase2_stage_b_postgres.py` upon Stage B authorization), then stop/remove all temporary containers (`docker stop orbi-noca-pg14 orbi-noca-pg15 orbi-noca-pg16 orbi-noca-pg17`).

---

## 4. Stage B Sign-Off Criteria

Stage B is **PASS** if and only if:
1. All 4 gates (`SB-1`, `SB-2`, `SB-3`, `SB-4`) pass across PG 14, 15, 16, and 17 with zero skipped mandatory checks.
2. Zero temporary `orbi_noca_p2_test_*` databases or ephemeral Docker containers remain.
3. `git status` confirms `MOD-01`, `MOD-14`, `MOD-09`/`model.fga`, `docker-compose.yml`, Phase 0 fixtures, and Migration `0022` remain untouched.
4. `ORBI_NOCA_ALLOW_LIVE_EXECUTION` remains hard-rejected `False`.
