# M7: MOD-11 Dreaming Engine — Frozen Integration Contract

- **Module**: `MOD-11` (`src/orbi/modules/mod11_dreaming/`)
- **Branch**: `feature/dreaming`
- **Status**: Contract Frozen (M7.2) — Code-complete & unit/relational-fake verified; live PostgreSQL + OpenFGA infrastructure verification pending Docker/PostgreSQL startup.

---

## 1. `CycleStorePort` Production Persistence Contract

- **Production implementation**: `PostgresCycleStore` (`src/orbi/modules/mod11_dreaming/postgres_cycle_store.py`), `is_durable = True`, backed by `DatabasePools.memory_connection()` (`autocommit=False` transactional pool on `orbi_memory,public`).
- **Development/Test implementation**: `InMemoryCycleStore` (`src/orbi/modules/mod11_dreaming/cycle_store.py`), `is_durable = False`. Must **never** be used as a fallback in production.
- **Schema (`alembic/versions/0022_dreaming_cycles_and_provenance.py`, revises `0021_cm3_memory_category`)**:
  - `orbi_memory.dreaming_cycles`: primary cycle state, counts, `version`, lease columns (`locked_by`, `lease_token`, `lease_expires_at`), `UNIQUE (tenant_id, idempotency_key)`, `UNIQUE (tenant_id, cycle_id)`.
  - `orbi_memory.dreaming_stage_checkpoints`: `PRIMARY KEY (cycle_id, stage)`, `FOREIGN KEY (tenant_id, cycle_id) REFERENCES orbi_memory.dreaming_cycles(tenant_id, cycle_id) ON DELETE CASCADE`.
  - `orbi_memory.dreaming_candidates_and_provenance`: `PRIMARY KEY (candidate_id)`, `UNIQUE (tenant_id, reference_key)`, `FOREIGN KEY (tenant_id, cycle_id) REFERENCES orbi_memory.dreaming_cycles(tenant_id, cycle_id) ON DELETE CASCADE`.

## 2. Cycle & Checkpoint Lifecycle

- **States (`CycleState`)**: `PENDING`, `INITIALIZING`, `RUNNING`, `PAUSED`, `RECOVERABLE`, stage states (`INGESTING`, `EPISODE_FORMATION`, `PATTERN_DISCOVERY`, `EVALUATION`, `CANDIDATE_GENERATION`, `PROPOSING`), and terminal states `COMPLETED`, `FAILED`, `CANCELLED`.
- **Transitions**: Validated via `ALLOWED_CYCLE_TRANSITIONS` and `DreamingCycle.transition_to()`. Terminal states (`COMPLETED`, `CANCELLED`) have empty transition sets and cannot silently restart.
- **Checkpoints (`DreamingStage`)**: `EXPERIENCE_INGESTION` → `EPISODE_FORMATION` → `PATTERN_DISCOVERY` → `EVALUATION` → `CANDIDATE_GENERATION` → `CONSOLIDATION_RESULT`. Each stage persists a serialized `CycleStageCheckpoint` (`ON CONFLICT (cycle_id, stage) DO NOTHING`) before advancing.

## 3. Lease & Concurrency Guarantees

- **Exclusive worker lease**: `acquire_lease()` atomically sets `locked_by`, `lease_token`, and `lease_expires_at` only when `state NOT IN ('COMPLETED', 'CANCELLED')` and `(lease_token IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= now_utc OR locked_by = worker_id)`.
- **Optimistic concurrency**: `update_cycle(..., expected_version=...)` enforces `WHERE version = expected_version`, raising `StaleCycleVersionError` on mismatch.
- **Stale/expired lease rejection**: `save_stage_checkpoint()` and `save_candidates_and_provenance()` verify `lease_token` and `lease_expires_at > now_utc` (`FOR SHARE`), raising `CycleLeaseConflictError` if lost or expired.
- **Reclamation**: `reclaim_expired_leases()` uses `FOR UPDATE SKIP LOCKED` to transition expired active cycles to `RECOVERABLE` and clear lease fields.

## 4. Candidate/Provenance Persistence & Compact Reference Format

- **Atomic persistence**: `PostgresCycleStore.save_candidates_and_provenance()` writes candidates, `ProvenanceRecord`s, and `ConsolidationResult`s inside a single `memory_connection()` transaction (`ON CONFLICT (candidate_id) DO NOTHING`).
- **Compact MOD-10 reference**: `dreaming:cycle:<cycle_id>:cand:<candidate_id>` (generated deterministically via `uuid5`).
- **Resolution**: `CycleStorePort.resolve_provenance(tenant_id=..., reference_key=...)` resolves any compact reference back to its full `ProvenanceRecord` (cycle, candidate, pattern, episode IDs, experience IDs, evidence references, evaluation status, historical/supersession links, and reason).

## 5. Tenant Isolation

- All `CycleStorePort` queries and mutations scope by `tenant_id`.
- Migration `0022` enforces composite `FOREIGN KEY (tenant_id, cycle_id)` on checkpoints and candidate/provenance tables.
- Cross-tenant `get_cycle()`, `resolve_provenance()`, and `ExperienceSourcePort.fetch_experiences()` return `None` / empty.

## 6. MOD-10 Authorization Boundary & Proposal-Submission Default

| Operation | Default Behavior |
| :--- | :--- |
| Generate candidates | Automatic |
| Evaluate candidates | Automatic |
| Persist candidate provenance | Automatic |
| Search authorized existing memories | Allowed (`search_authorized_memories` via OpenFGA) |
| Submit proposals to MOD-10 | **Disabled by default** (`allow_proposal_submission=False`) |
| Approve memory changes | Explicit authorization (MOD-10 `MemoryResolutionEngine`) |
| Retire memories | **Forbidden autonomously** (`AUTONOMOUS_RETIREMENT_FORBIDDEN`) |
| Supersede existing memories | Explicit lifecycle authorization (MOD-10) |

- If MOD-10 `search_authorized_memories()` returns `failed_closed=True`, M4/M5/M6 halt candidate generation (`MOD10_AUTHZ_FAILED_CLOSED`) and emit zero proposals.
- Missing authorized memories are never treated as evidence of absence.
- `Pattern.is_sensitive` and `Experience.is_sensitive` safeguards are preserved; `include_sensitive=True` never bypasses tenant/user authorization.

## 7. MOD-03 Experience-Source Contract (`Mod03ExperienceSourceAdapter`)

- **Qualifying conversations**: `orbi_app.conversation_messages` (`role IN ('user', 'assistant')`) joined to `orbi_app.conversations` (`status = 'ACTIVE'`), scoped by `m.tenant_id = auth_ctx.tenant_id` and `m.owner_user_id = auth_ctx.actor_user_id`.
- **Qualifying tasks**: `orbi_app.tasks` (`status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')`), scoped by `tenant_id` and `owner_user_id`.
- **Deterministic IDs**: `uuid5(NAMESPACE_URL, f"orbi:exp:{source_type.value}:{source_record_id}")`.
- **Sensitivity & scrubbing**: Runs `assess_memory_sensitivity()` + `scrub_tier_a_secrets()`. Sensitive records are excluded unless `include_sensitive=True`, and raw sensitive text is replaced with `[REDACTED_SENSITIVE_EXPERIENCE]` / `[REDACTED_SENSITIVE_TASK]`.
- **Pagination**: Bounded by `limit` (clamped `[1, 2000]`), ordered deterministically by `(occurred_at, experience_id)`.

## 8. Runtime Startup, Reconciliation & Shutdown (`OrbiRuntimeContainer`)

- **Startup**: Opt-in via `OrbiSettings.dreaming_enabled` (`ORBI_DREAMING_ENABLED=true`). Fails fast (`RuntimeError`) if `pools`, `memory_store`, or `memory_resolution_engine` is missing—never falls back to `InMemoryCycleStore`. Runs `reconcile_dreaming_once()` at startup.
- **Reconciliation**: Periodic non-overlapping pass in `_reconcile_loop()` guarded by `_dreaming_lock` (`acquire(blocking=False)`), reclaiming expired leases and resuming `PENDING`/`RECOVERABLE`/`PAUSED` cycles via `PostgresCycleStore` leases. Exceptions are logged (`dreaming.reconcile.loop_failed`) without terminating future iterations.
- **Shutdown**: `stop()` sets `_stop_event`, cancels/awaits `_reconcile_loop`, and clears `self.dreaming_orchestrator = None` before closing `DatabasePools`.

## 9. Future Cycle-Triggering Integration Point (Deferred to M8)

- **User-triggered / API / CLI**: Enqueue a `PENDING` cycle by calling `container.dreaming_orchestrator.initialize_cycle(auth_ctx=..., window_start=..., window_end=..., trigger="manual", idempotency_key=...)` from an authenticated endpoint (e.g., `POST /local/dreaming/cycles` in `src/orbi/app/main.py` mirroring `local_chat_submit`).
- **Scheduled / System-triggered**: A future periodic trigger inside `OrbiRuntimeContainer._reconcile_loop()` can call `initialize_cycle(...)` with deterministic time-window keys (e.g. `dream:<tenant>:<principal>:<date>`) so `reconcile_dreaming_once()` executes them.

## 10. Outstanding Infrastructure Dependencies

- Live PostgreSQL (`docker-compose.yml` `orbi-postgres` on `127.0.0.1:54329`) + OpenFGA (`orbi-openfga`) were offline during M7.1/M7.2 (Docker Desktop daemon not running). Live `alembic upgrade head`, live `PostgresCycleStore` multi-process concurrency/rollback/restart tests, and live MOD-10/MOD-03 integration tests must be executed once Docker/PostgreSQL is started.
