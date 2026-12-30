# Orbi × NVIDIA NOCA — Phase 3 P3-0B Design: Shared Desktop Safety, Native CLI Compatibility & Break-Glass Recovery

- **Branch / Baseline:** `feature/noca` (built on P3-0A checkpoint `befb8fa`; `main` untouched)
- **Governing Contracts:** [ADR-015](file:///f:/Projects/Orbi/docs/04-adr/ADR-015-noca-execution-bridge-and-hil-intelligence.md), [ADR-004](file:///f:/Projects/Orbi/docs/04-adr/ADR-004-cryptographic-action-bound-approvals.md), [ADR-006](file:///f:/Projects/Orbi/docs/04-adr/ADR-006-layered-windows-companion-execution.md), [phase-2-integration-design.md](file:///f:/Projects/Orbi/docs/architecture/noca/phase-2-integration-design.md) (v7.2), [noca-phase0-pin.json](file:///f:/Projects/Orbi/docs/05-milestones/noca-phase0-pin.json)
- **Live Execution Guard:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION` remains hard-disabled `False` throughout P3-0B; no NVIDIA NOCA binary or sandbox is installed or launched.

---

## 1. Revised Desktop Architecture & Three Coexisting Execution Paths

Orbi adopts **NVIDIA NOCA (`MOD-19`)** as its default desktop automation backend (`ORBI_DESKTOP_AUTOMATION_BACKEND="noca"`), while keeping backend selection strictly distinct from live execution permission (`ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` remains hard-enforced):

1. **Orbi-Managed MOD-19 NVIDIA NOCA (`MOD19_NOCA` — Default Backend):** Primary autonomous desktop backend coordinated through PostgreSQL, OpenFGA, and shared desktop ownership.
2. **MOD-14 Windows Desktop Companion (`MOD14_COMPANION` — Opt-In Legacy Alternative):** Preserved without deletion or active feature expansion, disabled by default (`ORBI_WINDOWS_COMPANION_ENABLED=false`), independently usable when explicitly opted in and whenever no conflicting owner holds the target desktop; emergency stop (`desktop.kill_switch`) and screenshot/verification utilities remain available.
3. **Standalone Native NOCA CLI (External):** Users can run `noca` directly outside Orbi without Orbi running and without modifying upstream NVIDIA NOCA source code.

---

## 2. Canonical Desktop Target Identity & Shared Ownership (`orbi_app.desktop_control_leases`)

### 2.1 Canonical Desktop Identity (`canonicalize_desktop_target_identity`)
Aliases for the same physical desktop MUST map to one deterministic `canonical_desktop_id` across both MOD-14 and MOD-19:

- **Local host / loopback aliases:** `localhost`, `127.0.0.1`, `::1`, `[::1]`, `0.0.0.0`, `host.docker.internal`, `host.openshell.internal`, and the normalized local machine hostname / FQDN / short hostname (including URL forms such as `http://127.0.0.1:8765`, `http://localhost:8765/`, `https://127.0.0.1:8000`) normalize deterministically to:
  - `desktop:local:localhost` (matching Migration `0024` SQL backfill across hostname/VPN changes, unless `local_machine_key` is explicitly overridden)
- **Distinct remote / VM targets:** Remote hostnames, FQDNs, and non-loopback IPs normalize by lowercasing, stripping scheme/port/trailing dots, and canonicalizing IP addresses (`ipaddress.ip_address`) to:
  - `desktop:remote:<normalized_host_or_ip>`
- Genuinely distinct desktops (e.g., `desktop:local:<host>` vs `desktop:remote:win-vm-01.lab` vs `desktop:remote:win-vm-02.lab`) produce distinct keys and run concurrently without interference.

### 2.2 Durable PostgreSQL Ownership Table (Migration `0024_noca_p30b_desktop_locks`)
- `orbi_app.noca_desktop_targets` gains additive `canonical_desktop_id TEXT NOT NULL` (backfilled from existing `host_identity` / `companion_endpoint`).
- `orbi_app.desktop_control_leases` (global primary key `canonical_desktop_id TEXT PRIMARY KEY` enforcing cross-tenant, cross-worker, cross-sandbox, cross-backend exclusivity):
  - `generation_id BIGINT NOT NULL DEFAULT 1 CHECK (generation_id >= 1)` — monotonically incremented on every acquisition; never resets.
  - `status TEXT NOT NULL CHECK (status IN ('FREE', 'ACTIVE', 'UNCERTAIN_HELD'))`
  - `owner_backend TEXT CHECK (owner_backend IS NULL OR owner_backend IN ('MOD14_COMPANION', 'MOD19_NOCA'))`
  - `owner_worker_id TEXT`, `owner_token UUID`, `owner_tenant_id UUID`, `owner_user_id UUID`, `owner_execution_id UUID`, `owner_sandbox_id UUID`, `owner_task_id UUID`
  - `lease_expires_at TIMESTAMPTZ` (heartbeat liveness metadata ONLY — **NEVER** authorizes takeover or release)
  - `uncertain_reason TEXT`, `last_evidence JSONB NOT NULL DEFAULT '{}'::jsonb`, `acquired_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ`
- **Hard Safety Invariants:**
  1. **Atomic acquisition:** `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE`; succeeds **ONLY** when `status = 'FREE'`, incrementing `generation_id` and recording `(owner_backend, owner_worker_id, owner_token)`.
  2. **No time-based or expiry-based release:** Expired `lease_expires_at`, elapsed time, or worker disappearance **NEVER** release `ACTIVE` or `UNCERTAIN_HELD` ownership. Competing callers fail closed with `DesktopOwnershipConflictError` / `DesktopOwnershipUncertainError`.
  3. **Generation + token fencing:** Every renewal, uncertain-transition, pre-command check, and owner-initiated release requires exact `(owner_backend, owner_worker_id, owner_token, generation_id)`.
  4. **Evidence-backed release only:** Transitioning `ACTIVE | UNCERTAIN_HELD -> FREE` requires validated `DesktopReleaseEvidence` (`execution_terminal=True`, `desktop_activity_ceased=True`, non-blank `evidence_source`, 64-hex `evidence_sha256`, fresh UTC `verified_at`).
  5. **Emergency-stop preservation:** `desktop.kill_switch` (MOD-14) and Plane 2 emergency stop / stop-recovery (MOD-19) are never blocked by normal execution ownership or `noca_enabled=False`.

### 2.3 MOD-14 Windows Companion Integration
- `register_windows_companion_tools(...)` accepts optional `desktop_ownership: DesktopOwnershipPort | None = None` and `canonical_desktop_id: str | None = None` (preserving 100% existing public contract compatibility).
- Desktop-mutating / interactive MOD-14 tools (`launch_app`, `activate/minimize/maximize/restore/move/resize/close_window`, `click/focus/set_control_value/select_item`, `click_visual_target`, `process.terminate`):
  1. Acquire fenced `MOD14_COMPANION` ownership on the canonical desktop target before contacting `orbi-companion`.
  2. Re-verify fencing immediately before HTTP dispatch.
  3. Release ownership with structured completion evidence on clean return.
  4. Mark ownership `UNCERTAIN_HELD` (never releasing!) on `CompanionUncertainOutcomeError` (timeout / mid-flight disconnect / uncertain verification).
- `desktop.kill_switch` ALWAYS executes unconditionally (emergency stop path) and never blocks on normal ownership.

---

## 3. Native NOCA CLI Compatibility & Enforcement Limitations

### 3.1 Phase 0 Protocol Reality (Pinned `NVIDIA/NOCA v0.0.2` / `OpenShell v0.1.4`)
Phase 0 audit (`ADR-015`, `noca-phase0-pin.json`) established:
- Upstream `noca v0.0.2` enforces one active task per sandbox strictly inside each sandbox (`tasks.sqlite3` + `flock` on `runner.lock`).
- Windows target controllers (`computer_controller:8000`, `browser_controller:8001`, `terminal_controller:8002`) expose **no** external desktop-lock endpoint or fencing header.
- Therefore, **unmodified standalone native `noca` CLI invocations cannot participate in Orbi's PostgreSQL shared desktop lock**.

### 3.2 Supported Operating Modes (`NocaExternalCliMode`)
1. **`SEPARATE_TARGET_ISOLATED` (Default / Recommended):** Standalone native NOCA CLI uses its own dedicated VM/desktop target and sandbox; Orbi uses a distinct `canonical_desktop_id`. Provides deterministic isolation with zero conflict.
2. **`SAME_DESKTOP_COOPERATIVE_DETECT` (Explicit Opt-In):**
   - Orbi queries `noca task list <sandbox>` (fail-closed on truncation, pagination, or error) and compares active task IDs against `orbi_app.noca_executions`. Any active task not tracked by Orbi is classified as `EXTERNAL_CLI_TASK`.
   - **Strict Non-Interference:** Orbi NEVER automatically adopts, resumes, pauses, stops, or modifies an `EXTERNAL_CLI_TASK`.
   - **Check-to-Launch Race Handling:** Pre-launch detection rejects conflicting Orbi launch (`NocaExternalCliConflictError`); post-launch re-verification detects an external task appearing during the launch window (`external_cli_race_detected`), halts further Orbi mutations, holds desktop ownership `UNCERTAIN_HELD`, and escalates without interfering with the external task.
   - **Explicit Limitation Disclosure:** Cooperative detection narrows but **does not guarantee mathematical zero-window mutual exclusion** against arbitrary unmanaged external CLI invocations on the same desktop. Guaranteed exclusion requires `SEPARATE_TARGET_ISOLATED` or operating exclusively through Orbi.

---

## 4. Authorized Break-Glass Recovery (`noca.execution.force_close_destroyed`)

### 4.1 Authorization & Cryptographic Binding (Zero `model.fga` Changes Required)
Existing unmodified `MOD-09` `model.fga` relations (`tenant#admin`, `instance#operator`) and `orbi.security.canonical` (`compute_approval_hmac` / `verify_approval_hmac`, ADR-004) are sufficient with zero new OpenFGA relation types:
1. Live PostgreSQL active `OWNER` membership + OpenFGA `tenant#admin` + OpenFGA `instance#operator`.
2. Single-use HKDF-SHA256 `NocaAuthorizationGrant` with `action = noca.execution.force_close_destroyed` (added to `ck_noca_consumed_grants_action` in Migration `0024`), bound to `(execution_id, request_fingerprint, idempotency_key)`.
3. Explicit human ADR-004 cryptographic `BreakGlassApprovalProof` signed with `approval_hmac_secret` over canonical SHA-256 binding digest covering `(approval_id, approver_user_id, tenant_id, execution_id, sandbox_id, desktop_target_id, canonical_desktop_id, sandbox_destroy_evidence_sha256, desktop_halt_evidence_sha256, reason, expires_at)` — never auto-approved or auto-triggered.

### 4.2 Independent Evidence & Atomic Transaction
- `ForceCloseDestroyedEvidence` MUST prove BOTH with **independent** evidence artifacts (`sandbox_probe_sha256 != desktop_probe_sha256`):
  - **Sandbox destruction:** `sandbox_destroyed_verified=True`, non-blank `sandbox_probe_source`, 64-hex `sandbox_probe_sha256`, fresh UTC `sandbox_verified_at` (`<= 300s` old, `<= 5s` future skew), `contradictory_live_task_observed=False`.
  - **Desktop activity cessation:** `desktop_activity_ceased_verified=True`, non-blank `desktop_probe_source`, 64-hex `desktop_probe_sha256`, fresh UTC `desktop_verified_at` (`<= 300s` old, `<= 5s` future skew).
- Inside ONE PostgreSQL transaction (`force_close_destroyed_atomic`):
  1. Lock `noca_executions` `FOR UPDATE`; verify exact `(execution_id, tenant_id, sandbox_id, desktop_target_id)`, canonical desktop target identity, and that execution status is strictly an authorized recovery state (`RECOVERY_REQUIRED`, `INTERRUPTED`, or `STOPPING`; active states like `QUEUED`/`STARTING`/`RUNNING`/`AWAITING_FEEDBACK`/`PAUSED` and terminal states are rejected fail-closed).
  2. Enforce idempotency & replay protection via `orbi_app.noca_force_close_ops` (unique `(tenant_id, idempotency_key)` + unique `approval_id`) and single-use `orbi_app.noca_consumed_grants`.
  3. Transition non-terminal execution to `status = 'FAILED'`, `error_code = 'force_closed_sandbox_destroyed'`, clearing lease & `queued_query`, recording `noca_stop_confirmed = False` and `break_glass_force_closed = True` (never fabricating NOCA terminal confirmation and never regressing `kill_switch_state`).
  4. Atomically release `orbi_app.desktop_control_leases` for `canonical_desktop_id` **only** if currently held by `MOD19_NOCA` for this `execution_id`, using the verified desktop-halt evidence.
  5. Persist MOD-15 `noca.break_glass.force_close_completed` audit event in the same transaction. Any rejection rolls back atomically and emits an independent rollback-surviving `noca.break_glass.force_close_rejected` audit event.

---

## 5. Closing the P3-0A Orphaned-Thread Safety Concern

Python cannot forcibly kill a thread blocked in an uninterruptible OS call; P3-0B hardens late wakeup behavior after bounded `STOPPED_UNCLEAN` shutdown or ownership revocation via a shared `RuntimeShutdownFence`:
- `OrbiRuntimeContainer.stop()` activates `shutdown_fence.invalidate()` BEFORE closing `DatabasePools` and alongside setting all worker `cancel_event`s.
- Every startup, privilege-monitor, and stop-recovery thread checks `shutdown_fence.is_invalidated` / `cancel_event.is_set()` BEFORE touching `DatabasePools`, `AuditService`, desktop commands, or ownership release, and catches closed-pool errors cleanly if a blocking call returns post-close.
- Even if a stale thread executes a DB statement after waking up, SQL F-01 fencing (`worker_id`, `lease_token`, `version`) and shared desktop ownership generation fencing (`owner_backend`, `owner_worker_id`, `owner_token`, `generation_id`) atomically reject stale mutations, desktop commands, and ownership releases with zero interference to replacement workers.
