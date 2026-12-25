# ADR-015: NVIDIA NOCA Execution Bridge, Desktop Concurrency & Governed HIL Semantics

- **Status**: Accepted *(Phase 0 Protocol Verification Complete; Live WSL2/OpenShell Runtime Checks Pending Host Provisioning; Production Implementation Deferred to Phase 1+)*
- **Date**: `2026-12-25`
- **Branch / Pin**: `feature/noca` (base `4a7b34d`), pinned to `NVIDIA/NOCA v0.0.2` (`0807956d52a0da2664259973ceb5d1e9122dd00f`) & `OpenShell v0.1.4` — see [noca-phase0-pin.json](file:///f:/Projects/Orbi/docs/05-milestones/noca-phase0-pin.json)
- **Drivers**: Separation of personalization (`Orbi`), desktop execution (`NOCA`), and governance (`Orbi`); ADR-002, ADR-004, ADR-006, ADR-008, ADR-010
- **Related ADRs**: [ADR-002](file:///f:/Projects/Orbi/docs/04-adr/ADR-002-household-openfga-and-two-stage-discovery.md), [ADR-004](file:///f:/Projects/Orbi/docs/04-adr/ADR-004-cryptographic-action-bound-approvals.md), [ADR-006](file:///f:/Projects/Orbi/docs/04-adr/ADR-006-layered-windows-companion-execution.md), [ADR-010](file:///f:/Projects/Orbi/docs/04-adr/ADR-010-authoritative-brain-ledger-and-derived-kg.md)

---

## Context

Orbi integrates NVIDIA's Open Computer Agent (**NOCA**) as a specialized desktop-automation execution engine while preserving Orbi's existing governance, authorization, memory, and safety boundaries:

- **Orbi personalizes:** Retrieves OpenFGA-authorized long-term memory (`MOD-10`) to enrich desktop instructions with user preferences and relevant context without leaking raw secrets or unauthorized household facts.
- **NOCA executes:** Performs autonomous planning, skill selection, computer/browser/terminal interaction, and visual/semantic verification inside an OpenShell-isolated sandbox.
- **Orbi governs:** Owns task lifecycle coordination (`MOD-03`), tool/execution governance (`MOD-08`), OpenFGA authorization (`MOD-09`), cryptographic action-bound approvals (`ADR-004`), audit trails (`MOD-15`), notifications/HIL delivery (`MOD-18`), and desktop-target scheduling across both NOCA and `MOD-14` Windows Companion.

Phase 0 audited `NVIDIA/NOCA v0.0.2` (`cmd/`, `internal/harnesscli/`, `internal/sandbox/`, `internal/vm/`, `agent/src/noca_agent/`, `controllers/computer_controller/`) and executed real `python -m noca_agent` CLI protocol probes against real SQLite task stores. That verification surfaced several concrete protocol realities that govern Phase 1+ design:

1. `noca` has **no** native Windows CLI binary and OpenShell `v0.1.4` ships Linux/macOS binaries only; on Windows hosts, NOCA CLI + OpenShell **must** run inside a WSL2 Linux distribution.
2. `noca` exposes **no** stdin JSON protocol, bridge socket, or native operator HTTP API; all operator control flows through `noca` CLI (`openshell sandbox exec ... python3 -m noca_agent ...`).
3. `noca task respond` only records the answer/decision in SQLite and **does not automatically resume execution**; callers must subsequently invoke `noca task start <sandbox> --task-id <id>` (omitting `--query`).
4. Both clarification questions and tool-approval prompts share `kind == "input"` in NOCA's `requests` table and are distinguished strictly by whether `payload["approvals"]` is non-empty.
5. NOCA's Windows `computer_controller` binds hardcoded port **`8000`** (`internal/vm/remote_service_lifecycle.go`), which directly collides with Orbi's default `api_port = 8000` (`src/orbi/config.py`).

---

## Decision

### 1. Strict Three-Tier Kill-Switch Verification (Correction A)

Stopping a NOCA task and proving that desktop input has halted are distinct operational facts and MUST NEVER be conflated. Orbi MUST represent and track three separate kill-switch states:

1. **`NOCA_TASK_STOP_CONFIRMED`**:
   - Achieved when `noca task stop <sandbox> --task-id <id>` succeeds (exit `0`) and persisted task status is verified as `state == "stopped"` (`status == "stopped"` in `tasks.sqlite3`).
   - Proves the NOCA agent runner has stopped, superseded pending input/control requests, settled tracked async terminal operations, and cleaned up its browser session.
   - **Explicit invariant:** `NOCA_TASK_STOP_CONFIRMED` alone **NEVER** proves desktop input is isolated or halted. In-flight `computer_controller` HTTP `/actions` batches (bounded up to `deadline_ms = 120_000`) or target-side controller processes may still be active.
2. **`CONTROLLER_ACTIVITY_DRAINED`**:
   - Achieved only when target-side NOCA controller services (`computer_controller:8000`, `browser_controller:8001`, `terminal_controller:8002`) are independently confirmed drained or stopped (e.g., `noca vm services stop <vm>` confirmed `NOCA_SERVICES_STOPPED=true` and `noca vm services status <vm>` reports `state == "stopped"` with zero owned PIDs and zero listeners on ports 8000/8001/8002).
3. **`DESKTOP_INPUT_HALT_VERIFIED`**:
   - Achieved only when **both** `CONTROLLER_ACTIVITY_DRAINED` holds **and** independent host-side verification confirms desktop input isolation (Orbi `MOD-14` Windows Companion kill-switch engaged / zero active input locks on the target desktop).
   - **Fail-closed rule:** Orbi MUST NEVER report `DESKTOP_INPUT_HALT_VERIFIED` based solely on `NOCA_TASK_STOP_CONFIRMED`. If independent controller/companion verification is unavailable, Orbi MUST report `NOCA_TASK_STOP_CONFIRMED` with an explicit unverified-isolation warning.

### 2. Two-Entity Concurrency Model & Two-Sandbox / One-Desktop-Target Invariant (Correction B)

NOCA enforces at most one active task per sandbox (`rejectConflictingActiveTask` in `internal/harnesscli/client.go` + OS `flock` on `runner.lock` in `agent/src/noca_agent/store.py`). However, NOCA's local `~/.noca/sandboxes.yaml` registry only rejects duplicate `linked_vm` alias names within a single registry (`internal/sandbox/store.go`); it cannot prevent two distinct sandboxes (e.g., Sandbox A and Sandbox B via separate VM aliases, host entries, or installations) from targeting the same physical desktop, nor can it coordinate with Orbi's `MOD-14` Windows Companion.

Therefore, Orbi's persistent scheduler (to be added in Phase 1) MUST separate desktop target identity from sandbox identity and enforce **two distinct concurrency invariants** via PostgreSQL partial unique indexes:

- **`noca_desktop_targets`**: Canonical physical/VM desktop identity (`desktop_target_id`, normalized host/endpoint identity, OS, controller port profile, optional `MOD-14` companion binding).
- **`noca_sandboxes`**: Sandbox execution identity (`sandbox_id`, foreign key `desktop_target_id`, NOCA sandbox name, runtime, OpenShell workspace).
- **Invariant 1 (NOCA Sandbox Restriction):** At most **one** active NOCA execution per `sandbox_id` (PostgreSQL partial unique index over active execution states on `sandbox_id`).
- **Invariant 2 (Orbi Desktop-Target Isolation):** At most **one** active execution per `desktop_target_id` (PostgreSQL partial unique index over active execution states on `desktop_target_id`), coordinated with `MOD-14` Windows Companion desktop execution leases.
- **Two-Sandbox / One-Desktop-Target Scenario:** If Sandbox A and Sandbox B both map to Desktop Target T, and Sandbox A holds an active execution on T, Orbi MUST queue Sandbox B's task (and any competing `MOD-14` desktop mutation for T) until Sandbox A reaches a terminal or safely relinquished state and desktop lease ownership cleanly transfers.

### 3. CLI Protocol Contract & Stable Request-ID Correlation Path (Correction C)

Orbi's NOCA adapter MUST NOT require every NOCA CLI command to return a top-level `request_id` or `-o json` flag. Instead, the adapter MUST implement the exact `v0.0.2` protocol verified in Phase 0 ([p0_01_cli_schemas.json](file:///f:/Projects/Orbi/tests/fixtures/noca_phase0/p0_01_cli_schemas.json)):

- **Inner `noca-agent` JSON envelope:** Every `python3 -m noca_agent` invocation emits a single JSON line:
  - Success (exit `0`): `{"command": "<cmd>", "task_id": "<id|null>", "ok": true, "data": {...}}`
  - Error (exit `2` invalid args/config, `4` store/lifecycle error, `5` service/MCP error, `130` interrupted): `{"command": "<cmd|null>", "task_id": "<id|null>", "ok": false, "error": {"code": "<snake_case>", "message": "...", "retryable": bool}}`
- **Outer `noca` Go CLI contract:**
  - JSON-emitting read commands (no `-o json` flag required): `noca task list`, `status`, `result`, `events`, `feedback list`, `feedback show` unwrap `envelope.data`, normalize `status -> state` (`planning->starting`, `pausing->running`, `awaiting_input->awaiting_feedback`, `succeeded->completed`), and print indented JSON to stdout.
  - Plain-text control commands (NO JSON, NO top-level `request_id`): `noca task start` (`"Started harness task <id> in sandbox <target>"`), `stop` (`"Stopped"`), `respond` (`"Responded"`), `inject` (`"Injected"`), `pause` (capitalized state string).
  - Unsupported commands on native `noca-agent` (must never be called): `noca task destroy`, `noca task plan list|show`, `noca sandbox tools` (non-Lite), `noca task view` (Lite-only).
- **Authoritative Request-ID Correlation Path:**
  1. **Discovery:** Pending HIL requests are discovered via `noca task feedback list <sandbox> --task-id <id>` (filters `kind == "input"` and adds `request_id = id`, but returns **all** statuses — Orbi MUST filter `status == "pending"`) OR `noca task status <sandbox> --task-id <id>` (`requests[]` where `kind == "input"` and `status == "pending"`, keyed by `id`).
  2. **Subtype Classification:** Inspect `payload.get("approvals")`:
     - Non-empty `approvals` list (`[{call_id, tool, args, step_id, profile[, coordinate_scale]}]`) -> **Tool Approval Request** -> MUST respond exclusively with `--decision approve|deny` (backed by ADR-004 cryptographic action-bound approval).
     - Empty/absent `approvals` list -> **Clarification or Recovery Input Request** (including `recovery-<uuid>`) -> MUST respond exclusively with `--message "<text>"` (translated by Go CLI to `--answer`).
     - Sending the wrong flag type fails deterministically with `StoreError("response_type_mismatch")` (exit `4`).
  3. **Event & Inspection Correlation:** Correlate every `request_id` across `noca task events --after <seq>` (`request_queued` -> `response_recorded` -> `request_consumed` or `request_superseded`) and point lookup `noca task feedback show <sandbox> --task-id <id> --request-id <req>`.

### 4. HIL Lifecycle, Two-Step Continuation, Expiry, Unknown Outcomes & Drift

1. **Mandatory Two-Step Continuation:** Because `noca task respond` only writes to `tasks.sqlite3` and the waiting runner has already exited, Orbi MUST execute:
   - Step 1: `noca task respond <sandbox> --task-id <id> --request-id <req> (--decision ... | --message ...)`
   - Step 2: `noca task start <sandbox> --task-id <id>` (omitting `--query`) to launch `noca-agent resume`.
2. **Idempotency & Conflict Safety:** Exact duplicate `(task_id, request_id, response)` calls are idempotent in NOCA (exit `0`, zero new events, unchanged `revision`); conflicting payloads fail with `response_conflict` (exit `4`). Orbi MUST still maintain its own idempotency key per dispatch attempt.
3. **Positive Evidence for Unknown Dispatch Outcomes:** Never infer consumption from absence in `feedback list`. Because NOCA retains every row in `requests`, Orbi MUST resolve uncertain/timed-out `respond` calls by querying `feedback show` (confirming `status in {"answered", "consumed"}` and exact `response` equality) plus `events` (`response_recorded`, `request_consumed`, `request_superseded`).
4. **Separate Semantics for Interaction Expiry vs. Explicit Cancellation:**
   - NOCA has **no** built-in TTL on `requests`.
   - **Orbi interaction expiry:** MUST NOT automatically send `--decision deny` (which fails with `response_type_mismatch` on clarification/recovery prompts and instructs NOCA's LLM to try workarounds on tool approvals). Preserve the paused NOCA task in `awaiting_feedback` and escalate to the user.
   - **Explicit user/task cancellation:** Invoke `noca task stop <sandbox> --task-id <id>`, which atomically marks pending/answered requests `superseded` and transitions the task to terminal `stopped`.
5. **Target Drift Invalidation:** When `resume` detects target state drift (`approval_target_changed`), NOCA supersedes the approved `request_id` without executing the tool and mints a new pending `request-<uuid>`. Orbi MUST detect `request_superseded` + new `request_id` and issue a fresh ADR-004 approval request rather than auto-approving.
6. **Never Use `--approve-tools`:** Governed Orbi runs MUST omit `--approve-tools` so every mutating desktop/browser/terminal call defers through Orbi's ADR-004 governance pipeline.

### 5. Crash Recovery & Dead-Runner Detection

- **At-rest crash (`awaiting_feedback`):** Pending HIL requests survive Orbi or sandbox restarts intact in `tasks.sqlite3`; Orbi MUST preserve valid pending interactions and never auto-cancel them on restart.
- **Active-execution crash (`SIGKILL` / container loss):** Phase 0 proved (`store.py:242-268`, verified in `p0_05_crash_recovery.json`) that immediately after an abrupt runner crash, read-only `noca task status` **still reports `state == "running"`** (with stale `owner != NULL`) until a subsequent `runner()` invocation acquires `runner.lock` and transitions the task to `interrupted` (`reason: "runner_lost"`). Therefore, Orbi MUST combine event-cursor staleness / container-health monitoring with explicit recovery probing rather than relying solely on `status == "interrupted"`.
- **Uncertain-action non-replay:** When resuming an interrupted task with `in_flight` steps or consumed approvals, NOCA forces `approve_tools = False`, `require_reapproval = True`, and creates a `recovery-<uuid>` input request. Orbi MUST escalate this recovery request to the human operator and never fabricate recovery answers or replay uncertain side effects.

### 6. Context Enrichment Firewall, Screenshots & Port Conflict Mitigation

- **Zero-secret enrichment:** Context enrichment from `MOD-10` passes through OpenFGA authorization (`MOD-02`/`MOD-08`) and a strict secret-redaction firewall; raw API keys, passwords, bearer tokens, or unauthorized household memories MUST NEVER be injected into NOCA `--query` or `--message` arguments.
- **HIL Visual Context:** `noca task view` is restricted to Lite sandboxes and fails on autonomous sandboxes. Phase 1+ HIL visual context MUST be sourced from Orbi's `MOD-14` Windows Companion screenshot capture (or verified sandbox observation artifact paths recorded in `result`/`events`), never by calling `noca task view` on autonomous sandboxes.
- **Localhost Port 8000 Conflict:** Because NOCA's Windows `computer_controller` hardcodes port `8000` and refuses startup if another process owns `8000`, any local co-hosted Orbi + NOCA Windows deployment MUST configure Orbi on a non-conflicting port (e.g., `ORBI_API_PORT=8100`) or target an isolated VM/host.

---

## Consequences

### Positive
- Eliminates seven concrete integration defects before Phase 1 coding begins (two-step `respond`+`resume`, `approvals`-based `--decision` vs `--message` dispatch, `feedback list` retaining historical rows, dead-runner `running` status lag, Lite-only `view`, non-expiring requests, and localhost port `8000` conflict).
- Prevents false safety claims via the 3-tier kill-switch state model and closes the two-sandbox / one-desktop-target race via PostgreSQL dual partial unique indexes.
- Preserves Orbi's existing ADR-002, ADR-004, ADR-006, and ADR-010 boundaries without parallel orchestration or shadow state.

### Negative / Remaining Phase 0 Unverified Gates
- Because the current development host has no Linux WSL2 distribution installed (`wsl -l -v` shows only stopped `docker-desktop`) and Docker Desktop is not running, the following live runtime checks remain **`UNVERIFIED`** in Phase 0 and MUST be executed on a provisioned WSL2 Ubuntu + Docker + OpenShell `v0.1.4` host before live Phase 1/2 E2E sign-off:
  1. Live `wsl.exe` -> `noca` -> `openshell sandbox exec` polling latency (`p50` / `p95` ms).
  2. Live OpenShell container `SIGKILL` / restart crash recovery and real target drift renewal against a live controller.
  3. Live two-sandbox contention against a disposable target VM/desktop and live `noca vm services stop` timing under in-flight input.
- Production implementation (`MOD-19`, `MOD-20`, Migration `0022`, Telegram/Companion HIL wiring, autonomous HIL resolution) remains explicitly gated behind separate Phase 1 authorization.
