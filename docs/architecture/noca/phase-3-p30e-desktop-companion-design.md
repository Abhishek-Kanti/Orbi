# Orbi × Phabric × NVIDIA NOCA — P3-0E: Persistent Execution & Independent Desktop Companion Architecture Design

**Branch:** `feature/noca`  
**Checkpoint Base:** `1ec9835379abc0d66a52384e0bddff8505054b5d` (`main` untouched)  
**Orbi Live Execution Gate:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` (preserved)  
**Pinned Runtime:** NOCA `v0.0.2` (`0807956d52a0da2664259973ceb5d1e9122dd00f`), OpenShell `v0.1.4`, Cosign `v3.1.7`, Signed Agent Image `ghcr.io/nvidia/noca@sha256:b72c5ddfa7b297011f1c03fcdd43031c3ace462cb6cf85ee9b65a001ecd6596f`  
**Scope:** Empirical feasibility investigation, complete reconciled read-only benchmarks, independent Desktop Companion architecture, dual-mode ownership contract, scoped deterministic mutation authorization design, and updated roadmap. **Zero mutations executed; no major refactor started; no `--approve-tools` used.**

---

## 1. Executive Summary

This document revises our post-P3-0D architecture direction to prioritize an **independently usable Phabric Desktop Companion service** (operable without Orbi or Membri, with Orbi later consuming it through a thin adapter while preserving one authoritative execution and desktop-ownership state machine).

Empirical probes and complete read-only benchmarks establish five decisive engineering facts:

1. **Persistent bidirectional stdio worker over supported `openshell sandbox exec` is live-verified and eliminates 99.9% of CLI spawn overhead:**
   - Cold worker startup: **`2.30 s`** (`WORKER_READY_MS=2299.1 ms`).
   - Per-call gRPC stdio IPC overhead: **`2.4–5.2 ms`** (`p50`) vs **`5,584–6,100 ms`** for outer `noca task send` CLI.
   - **Measured combined 3-step inspection** (`windows` → `snapshot` → `search`): **`3.00 s`** (`p50=2,997.3 ms`, `p95=3,099.9 ms`) — **`22.5×` faster** than the autonomous harness (`67.52 s`) and **`7.0×` faster** than outer Lite CLI (`21.08 s`), with **`0` LLM requests**.
   - **Measured combined 5-step inspection** (`windows` → `snapshot` → `search` → `inspect` → `read-text`): **`3.01 s`** (`p50=3,013.4 ms`, `p95=3,115.1 ms`) — **`10.8×` faster** than outer Lite CLI (`32.62 s`), leaving **~27 seconds of safety margin** inside `computer_controller`'s hard 30.0 s `state_id` TTL.
   - Clean shutdown (`317 ms`, `rc=0`) and automatic remote-PID exit on parent crash (`stdin` EOF verified on `PID 1471`) both passed live.
2. **Documented vs technical mode-switching gap is fully characterized:**
   - **Documented NOCA `v0.0.2` CLI:** Strictly rejects Lite commands on `regular` sandboxes (`exit_code=1`), forbids toggling `--lite` after creation, and enforces a **1-to-1 `LINKED_SANDBOX` per registered VM** — forcing a **`16.0–23.0 s`** `unlink` + `link` handoff between separate sandboxes.
   - **Technical feasibility inside a single `regular` sandbox:** Both `regular` and `lite` sandboxes share the identical signed image, `/app/config/config.toml`, CA cert, `/dev/shm/.../service-token`, and OpenShell policy. Running the persistent stdio worker inside the linked `regular` sandbox eliminates both the `~5.8 s/call` CLI spawn floor and the `16–23 s` VM-link handoff — while requiring an explicit stability boundary (documented below) and retaining outer Lite CLI as a fallback transport.
3. **Zero credential extraction, zero public ports, zero binary edits:** All TLS handshakes and bearer tokens remain strictly inside the OpenShell sandbox; OpenShell network policy remains unmodified; NVIDIA binaries remain untouched.
4. **Action-bound post-authorization deterministic execution solves the 30 s `state_id` TTL safely:** By cryptographically binding human approval to canonical device, application, action, exact text, expiry, and target invariants *before* acquiring a fresh `< 30 s` `state_id`, the Companion can observe → verify invariants → execute → verify rendered state in **`~4–6 s`**, without blanket `--approve-tools` and without weakening HIL.
5. **Single authoritative state machine:** Existing MOD-19 components (`DesktopOwnershipPort`, HKDF-SHA256 single-use grants, crash-honest 5-event audit, three-tier kill switch, `RuntimeShutdownFence`, PostgreSQL partial unique constraints) become the core of the standalone Desktop Companion; Orbi integrates via a thin adapter without duplicating execution or ownership state.

---

## 2. Persistent Execution Feasibility Report (Supported OpenShell/NOCA Analysis)

### 2.1 Candidate Communication Channels Evaluated

| Channel | OpenShell `v0.1.4` Support | Security / Isolation | Measured Overhead | Verdict |
|---|---|---|---|---|
| **A. Bidirectional NDJSON over `openshell sandbox exec --no-tty --no-login-shell --timeout 0`** | **Public/documented CLI** (`--timeout 0` = no timeout, real-time gRPC exec streaming) | **Strongest:** zero listening TCP ports inside or outside sandbox; 1-to-1 pipe bound to parent Companion process; immediate EOF termination on parent crash | **`2.30 s`** cold spawn; **`2.4–5.2 ms`** per JSON RPC (`17.7 ms` for 465 KB screenshot); **`317 ms`** clean shutdown | **RECOMMENDED PRIMARY** |
| **B. `openshell forward service`** | Public/documented CLI (local TCP port → sandbox loopback over gRPC) | Weaker: requires loopback TCP listener inside sandbox + local host port + extra IPC authentication layer | Similar data-plane latency after setup, higher attack surface | Rejected (unnecessary local TCP exposure) |
| **C. Per-call `noca task send` / `noca task view` (Outer Lite CLI)** | **Public/documented NOCA CLI** (requires `interface: lite` sandbox) | Strong (identical sandbox isolation), zero internal HIL | **`5,584–6,100 ms`** fixed spawn overhead per call (`32.62 s` for 5-step sequence, risking 30 s `state_id` expiry) | **KEEP AS FALLBACK TRANSPORT** |

### 2.2 `ServiceClients` Lifecycle, TLS & Credential Rotation (`clients.py:53-135`)

Source inspection of `noca_agent/clients.py` inside `noca-smoke-1` revealed two critical runtime properties:

1. **Frozen credentials at construction (`clients.py:72-83`):** `ServiceClients.__init__` reads `settings.services.auth_token.get_secret_value()` and builds `tls_context(settings.services.ca_file)` **once** when creating `self.http = httpx2.AsyncClient(...)`. It does **not** re-read `/dev/shm/noca-credentials-.../service-token` or `ca_file` on subsequent requests.
2. **Explicit uncertainty classification (`clients.py:133-135`, `lite.py:345`):** `httpx2.TimeoutException` and `httpx2.RequestError` raise `ServiceError(..., uncertain=mutating)`. Closing `self.http` does **not** cancel in-flight target actions (`clients.py:56`).

**Required Persistent Worker Hardening:**
- **TLS & token handling:** Keep `ca_file` and `auth_token_file` strictly inside the sandbox; never emit token bytes, `Authorization` headers, or raw config files over stdout/stderr/logs.
- **Credential rotation & connection recovery:**
  - Before each request (cheap `os.stat`), check `(mtime_ns, inode, size)` of `auth_token_file`, `ca_file`, and `/app/config/config.toml`. If changed, gracefully close and rebuild the HTTP client before issuing the request.
  - On HTTP `401`/`403` or `ssl.SSLError`: **for read-only requests**, reload settings/token once and retry once; if still rejected, fail closed with `COMPANION_AUTH_FAILED` (triggering `noca sandbox link` token-refresh check on the host). **For mutating requests**, fail closed immediately without automatic replay if transport failed after write (`uncertain=True`).
- **Worker lifecycle & crash recovery:**
  - One worker process per linked sandbox, owned exclusively by the Desktop Companion daemon.
  - Heartbeat liveness probe (`GET /health/live`, `p50 = 51.6 ms`) on idle intervals (e.g., 30 s) and bounded idle teardown (e.g., 10 min idle → clean shutdown) to avoid stale sockets.
  - **Parent-crash safety (live-verified):** When the host probe crashed with `AssertionError` while `PID 1471` was reading `sys.stdin.readline()`, OpenShell closed the gRPC exec stdin pipe and `PID 1471` exited cleanly (`PREV_CRASH_PID_1471=EXITED_CLEANLY_ON_EOF`).
  - **Graceful shutdown (live-verified):** Sending `{"op": "shutdown"}` + closing `stdin` returned `rc=0` in `317.2 ms` with zero orphan processes (`ORPHAN_CHECK=CLEAN_EXITED`).
  - Integrate with MOD-19's `RuntimeShutdownFence` so late-waking host threads never write to closed pools or issue post-shutdown commands.
- **Request cancellation & uncertain mutation outcomes:**
  - Each NDJSON request carries a monotonic `request_id` and explicit per-call `deadline_ms`.
  - Read-only requests: host may cancel locally (`cancel` message / kill & respawn worker) safely.
  - Blocking mutating requests (`POST /actions`, `POST /command/execute`, `POST /file/write`): if timed out or worker dies mid-flight, the Companion **MUST** mark the call `UNCERTAIN`, transition `DesktopOwnershipPort` to **`UNCERTAIN_HELD`**, forbid blind retry, and require post-incident observation/reconciliation (matching ADR-015).
  - Async terminal operations (`POST /command/execute-async`): support explicit cancellation via `DELETE /operation/{operation_id}` followed by `GET /operation/{operation_id}` confirmation (`operation_finished()` check from `clients.py:20-23`).

### 2.3 Stability & API Boundary Classification (Honest Risk Assessment)

| Dependency | API Stability | Coupling Risk & Mitigation |
|---|---|---|
| `openshell sandbox exec --no-tty --no-login-shell --timeout 0` | **Public / Documented OpenShell CLI** | Low risk; core OpenShell primitive. |
| Controller HTTP routes (`69` routes in `noca sandbox tools`) | **Documented NOCA Lite Route Contract** | Low risk; validated against controller responses (`status_code` + `ok`). |
| `/app/config/config.toml` (`services.*_url`, `auth_token_file`, `ca_file`) | **Internal Sandbox Layout (Undocumented Contract)** | Medium risk across future NOCA upgrades. Mitigate by reading `config.toml` with strict schema validation and pinning NOCA version (`0.0.2`). |
| `noca_agent.clients.ServiceClients` / `noca_agent.config.load_settings` | **Internal Python Module (Unstable Across Upgrades)** | **Do NOT depend on internal `noca_agent` classes in production worker!** Write the ~120-line sandbox worker using only Python stdlib (`tomllib`, `ssl`, `json`, `asyncio`) + `httpx` (already installed in sandbox), reading `/app/config/config.toml` directly. If startup self-check fails on a future NOCA version, fail closed and fall back to outer `noca task send` Lite CLI. |

**Upstream changes required?** **None** for pinned NOCA `v0.0.2` + OpenShell `v0.1.4`. Long-term, an official NOCA persistent local RPC or fast-resume daemon would eliminate the internal `config.toml` dependency altogether.

---

## 3. Mode-Switching Overhead & Regular-vs-Lite Sandbox Analysis

### 3.1 Documented Support vs Technical Feasibility

| Aspect | Documented NOCA `v0.0.2` CLI Behavior | Technical Feasibility Verified Live |
|---|---|---|
| **Lite CLI on `regular` sandbox (`noca-smoke-1`)** | **Rejected (`exit_code=1`):** `Error: task Lite command requires a Lite sandbox; recreate noca-smoke-1 with 'noca sandbox create --lite'`. `--lite` cannot be edited after creation. | **Technically feasible via persistent stdio worker:** `noca-smoke-1` runs the exact same signed image with `/app/config/config.toml`, CA cert, `/dev/shm/.../service-token`, and OpenShell policy. All 50+ read-only controller calls succeeded (`100%` HTTP 200) inside `noca-smoke-1` with **zero VM unlink/link**. |
| **Dual sandboxes linked to one VM (`win-desktop`)** | **Rejected (`exit_code=1`):** `Error: vm win-desktop is already linked to sandbox noca-smoke-1; unlink it first with 'noca sandbox unlink noca-smoke-1'`. | Separate sandboxes require sequential **`unlink` → `link`**: measured **`22.99 s`** (`noca-smoke-1 → noca-lite-bench-1`: `13.91 s + 9.07 s`) and **`16.04 s`** (`noca-lite-bench-1 → noca-smoke-1`: `5.07 s + 10.97 s`). |
| **Multiple VM aliases pointing to same desktop IP** | Unsupported workaround | **STRICTLY PROHIBITED.** Two VM aliases pointing to `192.168.96.1` target the **same physical Windows Session 1**, same `computer_controller` (`:8000`), and same active window focus/input queue. Aliasing defeats NOCA's 1-to-1 link guard and creates split-brain desktop corruption. |

### 3.2 Dual-Mode Ownership & Lifecycle Contract

The Desktop Companion supports two cleanly factored operating topologies under **one** authoritative ownership contract (`DesktopOwnershipPort` keyed by `canonical_desktop_target_id`):

1. **Primary Mode (Pinned `v0.0.2` — Single Linked `regular` Sandbox + Persistent Stdio Worker):**
   - One sandbox (`interface: regular`, e.g. `noca-smoke-1`) stays linked to `win-desktop`.
   - **Zero mode-switching latency (`0 ms`):** Before launching an autonomous harness task, the Companion drains/pauses its persistent stdio worker under the same exclusive `DesktopOwnershipPort` lease; before issuing a deterministic worker call, the Companion verifies no active autonomous task (`noca task list`) holds the sandbox.
   - Guarantees strict sequential desktop access without ever unlinking or recreating the sandbox.
2. **Fallback / Strict-CLI-Only Mode (Separate `regular` + `lite` Sandboxes with Sticky Mode Affinity):**
   - Used if a future NOCA release restricts direct controller access in `regular` sandboxes or if an operator enforces outer-CLI-only mode (`companion_transport=lite_cli_strict`).
   - **Sticky mode affinity & hysteresis:**
     - Maintain `preferred_mode` (`lite` by default for interactive desktop responsiveness) and a minimum dwell/cooldown window (e.g., `60 s` or queue-drain batching) before switching `unlink`/`link` (`16–23 s`).
     - Batch consecutive deterministic calls on the active Lite link before switching to harness; never ping-pong per single call.
     - **Fenced sequential handoff state machine:**
       `ACQUIRE_DESKTOP_LEASE → VERIFY_ZERO_ACTIVE_WORK_AND_EXTERNAL_CLI → TERMINATE_LITE_SESSION_OR_VERIFY_HARNESS_IDLE → UNLINK_OLD_SANDBOX → LINK_NEW_SANDBOX → VERIFY_HEALTH_READY → RECORD_LINKED_SANDBOX_EPOCH → EXECUTE`.
     - If `unlink` succeeds and `link` fails, record `linked_sandbox_id = None`, release lease only after confirming zero active execution, and surface `DEGRADED_UNLINKED` readiness rather than guessing.
3. **Standalone Native `noca` CLI Coexistence:**
   - Before every ownership acquisition (both modes), inspect `noca vm list` and `noca task list` (cooperative detection via `NocaExternalCliMode.SAME_DESKTOP_COOPERATIVE_DETECT`).
   - If an external user-started NOCA task or unexpected VM link is active, **fail closed** with `NocaExternalCliConflictError` — never silently unlink or kill an operator's standalone CLI session.

---

## 4. Complete Reconciled Read-Only Benchmark Coverage

### 4.1 Reconciled NOCA `v0.0.2` Lite Route Inventory (`noca_agent/lite.py`)

Programmatically verified against `lite.ROUTES` and `noca sandbox tools`:

| Service | Read-Only Routes | Mutating Routes | Total Routes |
|---|---|---|---|
| `computer` (`:8000`) | `17` | `10` | **`27`** |
| `browser` (`:8001`) | `10` | `16` | **`26`** |
| `terminal` (`:8002`) | `10` | `6` | **`16`** |
| **Total** | **`37`** | **`32`** | **`69`** |

*(Corrects earlier prose count of `63`; exact verified count is **`69`**.)*

### 4.2 Snapshot & Search Schema Resolution

Root cause of earlier `inspect`/`read-text` skip resolved via live schema inspection:
- `POST /accessibility/snapshot` returns nodes under **`data.state.outline[]`** (not `nodes[]`), each containing `"ref": "@e1"`, etc.
- `POST /accessibility/search` returns matches under **`data.matches[]`**, with the element ref nested at **`match.node.ref`** (not `match.ref`).
- `GET /accessibility/windows` returns both `provider="windows-win32"` and `provider="windows_uia"` roots; `POST /accessibility/snapshot` requires **`provider == "windows_uia"`**.

### 4.3 Complete Individual Operation Benchmark (`N=5` Trials Each, `0` Failures, `0` LLM Requests)

| Operation (`n=5`, `0` fails) | Lite CLI Wall `p50` / `p95` | Lite CLI Raw Ctrl `p50` | Lite CLI Spawn Ovhd `p50` | Persistent Stdio Worker RTT `p50` / `p95` | Worker Raw Ctrl `p50` | Worker IPC `p50` | Raw Payload (`p50`) |
|---|---|---|---|---|---|---|---|
| **1. Cold/Warm Startup** | `5,844` / `7,539 ms` *(cold `7,659 ms`)* | — | `5,844 ms` | **`2,299 ms`** *(one-time spawn)* | — | — | — |
| **2a. Liveness** (`GET /health/live`) | — | — | — | **`51.6` / `54.9 ms`** | `49.3 ms` | `2.4 ms` | `263 B` |
| **2b. Warm Ready** (`GET /health/ready`) | `7,736` / `12,483 ms` | `1,605 ms` | `6,100 ms` | **`1,380.5` / `1,536.9 ms`** | `1,377.9 ms` | `2.6 ms` | `770 B` |
| **3. Active Window** (`active_window`, 5) | `7,124` / `8,430 ms` | `1,645 ms` | `5,584 ms` | **`1,480.4` / `1,817.3 ms`** | `1,477.0 ms` | `2.8 ms` | `2,479 B` |
| **4. Filtered Win32** (`Antigravity`, 15) | `7,541` / `8,975 ms` | `1,597 ms` | `5,860 ms` | **`1,486.6` / `4,359.8 ms`** | `1,484.3 ms` | `2.5 ms` | `2,267 B` |
| **5. Targeted UIA Snapshot** (`uia`, 30) | `7,755` / `8,678 ms` | `1,938 ms` | `5,789 ms` | **`1,588.9` / `1,756.6 ms`** | `1,584.8 ms` | `4.6 ms` | `18,239 B` |
| **6a. UIA Search** (`SKILL.md`, 10) | `5,793` / `5,863 ms` | `88 ms` | `5,709 ms` | **`14.3` / `23.8 ms`** | `10.4 ms` | `4.3 ms` | `5,888 B` |
| **6b. UIA Inspect** (`@e15`, 5 fields) | `6,054` / `7,485 ms` | `95 ms` | `5,968 ms` | **`19.4` / `120.8 ms`** | `10.3 ms` | `5.2 ms` | `3,845 B` |
| **6c. UIA Read-Text** (`@e15`, snapshot) | `6,041` / `6,512 ms` | `116 ms` | `5,925 ms` | **`8.3` / `129.4 ms`** | `5.2 ms` | `2.8 ms` | `3,149 B` |
| **7. Desktop Screenshot** (full PNG) | `7,645` / `8,798 ms` | `1,851 ms` | `5,869 ms` | **`1,623.8` / `1,669.3 ms`** | `1,606.8 ms` | `17.7 ms` | `348,056 B` PNG *(inline)* |

*(Note: In an earlier cold probe before UIA warmup, `/health/ready` returned transient `HTTP 503` while `semantic_worker` initialized, confirming the known idle-desktop readiness nuance; all 50 subsequent benchmark calls returned `HTTP 200`.)*

### 4.4 Measured Combined End-to-End Timings vs Estimated Single-Op Sums

| Combined Workflow | Execution Path | Estimated Sum of Single-Op `p50`s | **Actual Measured Combined `p50` / `p95`** | Model Calls | Speedup vs Harness |
|---|---|---|---|---|---|
| **3-Step** (`windows → snapshot → search`) | Autonomous Harness (`bench-skill-02`) | — | **`67,519 ms`** *(1 measured run: `46.08 s` active + `21.44 s` startup)* | `6` | `1.0×` |
| **3-Step** (`windows → snapshot → search`) | NOCA Lite Outer CLI (warm session, `n=3`) | `21,089 ms` | **`21,078.6` / `22,133.5 ms`** | `0` | **`3.2×`** |
| **3-Step** (`windows → snapshot → search`) | **Persistent Stdio Worker (`n=5`)** | `3,090 ms` | **`2,997.3` / `3,099.9 ms`** | `0` | **`22.5×`** |
| **5-Step** (`+ inspect + read-text`) | NOCA Lite Outer CLI (warm session, `n=3`) | `33,184 ms` | **`32,618.3` / `35,097.4 ms`** *(~25 s since snapshot — near 30 s TTL cliff!)* | `0` | — |
| **5-Step** (`+ inspect + read-text`) | **Persistent Stdio Worker (`n=5`)** | `3,118 ms` | **`3,013.4` / `3,115.1 ms`** *(only `+16.1 ms` for inspect+read-text!)* | `0` | **`10.8×` vs Lite CLI** |

---

## 5. Independent Phabric Desktop Companion Service Design

### 5.1 Architectural Principle: Standalone First, Single Authoritative State Machine

```
  ┌──────────────────────────┐        ┌──────────────────────────────────────────┐
  │ Phabric Visual Workspace │        │ Orbi (Optional Consumer)                 │
  │ or Standalone Operator   │        │ - Membri memory & prompt enrichment      │
  │ CLI / Desktop Tray UI    │        │ - MOD-09 OpenFGA + MOD-18 Telegram/Chat  │
  └────────────┬─────────────┘        │ - Thin Mod19CompanionAdapter             │
               │                      └────────────────────┬─────────────────────┘
               └──────────────────────┬────────────────────┘
                                      ▼
        ┌───────────────────────────────────────────────────────────────────┐
        │         Phabric Desktop Companion Service (Standalone)            │
        │  (Local Loopback IPC / Authenticated HTTP + In-Process SDK API)   │
        │                                                                   │
        │  Narrow Interfaces:                                               │
        │   1. DeterministicExecutionPort   4. DesktopOwnershipPort         │
        │   2. AutonomousTaskPort           5. DeviceRegistryAndHealthPort  │
        │   3. AuthorizationAndApprovalPort 6. TaskAuditAndLifecyclePort    │
        │                                                                   │
        │  Reused MOD-19 Core (Single Authoritative State Machine):         │
        │   - Canonical desktop identity & exclusive ownership lock         │
        │   - Single-use HKDF-SHA256 action-bound grants & 5-event audit    │
        │   - Three-plane supervisor, stop-recovery, RuntimeShutdownFence   │
        │   - Pluggable Authoritative Store (PostgreSQL or standalone DB)   │
        └──────────────────┬─────────────────────────────┬──────────────────┘
                           │                             │
        ┌──────────────────▼──────────────┐   ┌──────────▼──────────────────┐
        │ Deterministic Plane             │   │ Autonomous Plane            │
        │ - Primary: Persistent OpenShell │   │ - Native NOCA Harness CLI   │
        │   stdio worker (2.99 s 3-step)  │   │   (start/status/respond/    │
        │ - Fallback: Outer NOCA Lite CLI │   │    stop/events/result)      │
        └──────────────────┬──────────────┘   └──────────┬──────────────────┘
                           └──────────────┬──────────────┘
                                          ▼
                   ┌────────────────────────────────────────────┐
                   │ OpenShell Sandbox (Signed NOCA v0.0.2)     │
                   │ TLS + Bearer Token (never extracted)       │
                   └──────────────────────┬─────────────────────┘
                                          ▼
                   ┌────────────────────────────────────────────┐
                   │ Windows Session 1 Controllers (:8000-8002) │
                   │ WSL-Only Firewall (192.168.96.0/20)        │
                   └────────────────────────────────────────────┘
```

**No second authoritative execution state machine:**
- The Companion **is** the single authoritative owner of desktop locks, sandbox/VM link state, deterministic action execution, autonomous NOCA task reconciliation, and stop-recovery.
- **Standalone mode (without Orbi or Membri):** Runs with a local single-writer durable store (SQLite WAL or local PostgreSQL implementing the exact `CompanionStorePort` invariants), local operator approval prompt (Phabric UI / CLI), and local HKDF-SHA256 grant signer.
- **Orbi-integrated mode:** Orbi does **not** run a parallel NOCA state machine; Orbi's thin `Mod19CompanionAdapter` supplies OpenFGA policy checks, Membri context enrichment, Telegram/chat approval UI, and shares the authoritative PostgreSQL store / audit sink.

### 5.2 Narrow Service Interfaces

1. **`DeterministicExecutionPort`**
   - `observe_windows(device_id, query, limit) -> WindowListResult` (read-only)
   - `capture_uia_snapshot(device_id, root_id, scope, view, max_nodes, retain) -> UiaSnapshotResult` (read-only)
   - `query_uia(device_id, state_id, op: search|inspect|read_text, ...) -> UiaQueryResult` (read-only)
   - `capture_screenshot(device_id) -> ScreenshotResult` (read-only)
   - `execute_scoped_mutation(device_id, grant: ScopedDesktopMutationGrant) -> DeterministicMutationReceipt` (requires valid single-use signed grant; **never** accepts raw arbitrary action arrays without a verified grant!)
2. **`AutonomousTaskPort`**
   - `submit_task(device_id, query, authorization_grant, idempotency_key) -> ExecutionHandle`
   - `get_task_status(execution_id) -> ExecutionSummary`
   - `list_pending_hil(execution_id) -> list[HilPrompt]`
   - `respond_hil(execution_id, request_id, decision, authorization_grant) -> HilReceipt`
   - `stop_task(execution_id, reason, authorization_grant) -> KillSwitchReport` (preserves three-tier separation: `NOCA_TASK_STOP_CONFIRMED` → `CONTROLLER_ACTIVITY_DRAINED` → `DESKTOP_INPUT_HALT_VERIFIED`)
3. **`AuthorizationAndApprovalPort`**
   - `request_approval(action_spec: ScopedActionSpec) -> ApprovalChallenge` (returns exact canonical payload & SHA-256 fingerprint for operator display)
   - `issue_signed_grant(challenge_id, operator_decision) -> ScopedDesktopMutationGrant` (HKDF-SHA256 signed, single-use, TTL `5–300 s`, crash-honest 5-event audit)
   - `consume_and_verify_grant(grant, expected_fingerprint) -> ConsumedGrantReceipt` (atomic single-use consumption; replay fails closed)
4. **`DesktopOwnershipPort` (reused directly from [desktop_ownership.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/desktop_ownership.py))**
   - `acquire_exclusive(canonical_device_id, owner_kind, execution_id, lease_ttl_s) -> LeaseToken`
   - `renew_lease(canonical_device_id, lease_token)` / `release(canonical_device_id, lease_token)`
   - `mark_uncertain_held(canonical_device_id, lease_token, reason)` / `reconcile_uncertain(canonical_device_id, operator_evidence)`
   - `detect_external_cli_conflict(canonical_device_id) -> ExternalCliProbe`
5. **`DeviceRegistryAndHealthPort`**
   - `register_device(canonical_target, vm_name, sandbox_config) -> DeviceRecord`
   - `probe_health(device_id) -> DeviceHealthSnapshot` (gateway, sandbox, linked VM, controller `:8000-8002`, worker state, readiness)
   - `ensure_mode(device_id, mode: deterministic|autonomous)` (sticky affinity + fenced handoff if separate sandboxes)
6. **`TaskAuditAndLifecyclePort`**
   - `get_execution(execution_id)` / `list_executions(device_id, limit)` (Plane 1 redacted reads, zero CLI side effects)
   - `cancel_execution(execution_id)` / `list_audit_events(execution_id)` / `get_readiness() -> ReadinessSnapshot`

---

## 6. Scoped Deterministic Mutation Authorization Contract (Proposed `mut-notepad-01`)

**Status: DESIGN ONLY — NOT EXECUTED YET.** Zero mutations will run until explicitly authorized.

### 6.1 Enforceable Action-Bound Grant Schema

Reuses MOD-19's RFC 5869 HKDF-SHA256 single-use grant engine ([authz.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/authz.py)) and canonical JSON hashing (`sha256_canonical_json`):

```json
{
  "schema_version": "phabric.desktop.mutation_grant.v1",
  "grant_id": "uuid-v4",
  "key_id": "k1",
  "issued_at": "2027-01-01T16:00:00Z",
  "expires_at": "2027-01-01T16:02:00Z",
  "single_use": true,
  "actor_ref": "operator:local",
  "target_binding": {
    "canonical_device_id": "win-desktop:192.168.96.1:session-1",
    "sandbox_id": "noca-smoke-1",
    "desktop_session_id": 1
  },
  "application_invariant": {
    "process_name": "Notepad.exe",
    "window_class_allowlist": ["Notepad"],
    "window_title_regex": "^(\\*?Untitled|.*Notepad).*$",
    "require_empty_or_new_document": true
  },
  "action_contract": {
    "workflow_id": "mut-notepad-01",
    "permitted_steps": [
      {"op": "launch_app", "executable": "notepad.exe", "args": []},
      {"op": "focus_and_verify_editor", "expected_role_allowlist": ["Document", "Edit"]},
      {"op": "type_exact_text", "text": "Orbi NOCA smoke test OK", "text_sha256": "<sha256>"},
      {"op": "verify_rendered_text_and_screenshot", "expected_substring": "Orbi NOCA smoke test OK"}
    ],
    "prohibited_ops": ["save", "file_write", "hotkey_ctrl_s", "close_with_save", "shell_arbitrary"],
    "max_controller_mutations": 3
  },
  "observation_policy": {
    "require_fresh_state_after_grant_issued": true,
    "max_state_age_ms": 15000,
    "max_state_refreshes_before_abort": 1
  },
  "request_fingerprint_sha256": "<sha256_canonical_json(all_fields_above)>",
  "signature_hmac": "<hkdf_sha256_hmac>"
}
```

### 6.2 Post-Authorization Execution Protocol (Solves the 30 s `state_id` TTL)

1. **Challenge & Human Approval:** Companion displays exact `target_binding`, `application_invariant`, `exact_text`, `prohibited_ops`, and `expires_at` to the operator. Operator explicitly approves → Companion commits `grant_authorized`, signs with HKDF-SHA256, commits `grant_signed`.
2. **Atomic Consumption & Ownership Fence:** Companion verifies signature, clock skew (`<= 5 s`), non-expiry, and `request_fingerprint_sha256`; atomically inserts `grant_id` into consumed-grants table (`grant_consumed`, preventing replay); acquires exclusive `DesktopOwnershipPort` lease (`ACTIVE`) after confirming zero external NOCA CLI conflict.
3. **Post-Auth Fresh Observation (`~1.5 s` via persistent worker):**
   - Launch Notepad (or detect freshly spawned Notepad PID in Session 1).
   - Capture fresh `GET /accessibility/windows?query=Notepad` + `POST /accessibility/snapshot` (`provider=windows_uia`, `retain=true`) **after** grant issuance (`state.header.created_at >= grant.issued_at`).
4. **Strict Invariant Validation (Fail-Closed):**
   - Verify `app_name` / `process_name == "Notepad.exe"`, `window_title` matches `window_title_regex`, target editor ref exists with `role in {"Document", "Edit"}`, and `now - state.header.created_at <= 15,000 ms`.
   - Confirm zero other windows stole focus (`active_window` matches target `root_id`).
5. **Bounded Execution (`~1.5 s` via persistent worker):**
   - Send **only** the exact approved text (`"Orbi NOCA smoke test OK"`, verified against `text_sha256`) using semantic target `{"ref": "<verified_editor_ref>"}` (or verified focused editor) against the fresh `state_id`.
   - Enforce `max_controller_mutations <= 3` and hard-block any save/hotkey/file-write route in the Companion execution gate regardless of caller input.
6. **Post-Action Verification (`~1.6 s` via persistent worker):**
   - Re-read editor text via `POST /accessibility/read-text` (`source="live"` or fresh snapshot) AND capture verification screenshot (`GET /screenshot/`).
   - Confirm exact string `"Orbi NOCA smoke test OK"` is present and zero files were written/saved; emit signed audit receipt and release `DesktopOwnershipPort` lease (`FREE`).
- **Total post-approval execution time:** **`~5–7 seconds`** (well inside the 30.0 s `state_id` TTL, zero LLM latency, zero blanket `--approve-tools`!).

### 6.3 Fail-Closed Failure Semantics Matrix

| Failure Condition | Companion Behavior (Fail-Closed) | Desktop Lock & Audit Outcome |
|---|---|---|
| **Expired grant** (`now > expires_at` or skew > 5 s) | Reject before any sandbox/controller call (`grant_rejected`) | Lock untouched (`FREE`); operator must issue fresh approval |
| **Grant replay** (`grant_id` already in consumed table) | Reject immediately via PK constraint (`NocaGrantValidationError`) | Lock untouched; replay logged in audit |
| **Expired observation (`state_expired`) before mutation dispatch** | Allow at most `1` fresh re-observation **only if** grant is still unexpired AND zero mutation was dispatched; re-verify ALL `application_invariant` + `target_role` checks; abort if invariants fail or 2nd expiry occurs | No unverified action ever sent; lease released cleanly (`FREE`) on pre-dispatch abort |
| **Target / focus drift** (wrong foreground window, Notepad missing, unexpected text/unsaved prompt, `target_gone`, `visual_focus_precondition_failed`) | Abort immediately without dispatching mutation | Lease released (`FREE`); audit records exact drift evidence |
| **Unexpected controller response** (`status_code != 200`, `ok != True`, malformed JSON, unknown error code) | Abort immediately; do not assume success from HTTP 200 without `ok=True` and post-action verification | If pre-admission 4xx → `FREE`; if post-dispatch ambiguous → `UNCERTAIN_HELD` |
| **Transport timeout / worker crash mid-mutation (`uncertain=True`)** | **NEVER blindly retry!** Transition desktop ownership to **`UNCERTAIN_HELD`**; attempt read-only post-check observation to gather evidence; escalate to operator | Desktop stays fenced (`UNCERTAIN_HELD`) until operator confirms state & explicitly clears hold |

---

## 7. Updated Implementation Roadmap (Phabric-First, Orbi-Compatible)

| Milestone | Scope | Key Acceptance Criteria |
|---|---|---|
| **P3-0E (Completed Here)** | Persistent execution feasibility, complete read-only Lite + worker benchmarks, independent Desktop Companion architecture, dual-mode ownership contract, scoped Notepad authorization spec | All empirical benchmarks verified (`0` fails), architecture & fail-closed contracts locked on `feature/noca` |
| **P3-0F — Standalone Desktop Companion Core (Read-Only First)** | Implement minimal standalone Companion core reusing MOD-19 `desktop_ownership`, `authz` HKDF grants, `RuntimeShutdownFence`, and persistent OpenShell stdio worker (`stdlib` + `httpx`, zero `noca_agent` internal imports) + Lite CLI fallback; expose narrow local API | Standalone health, `observe_windows`, `snapshot`, `search`, `inspect`, `read_text`, `screenshot` work without Orbi/Membri at `~3.0 s` 5-step; credential-rotation reload, EOF cleanup, and external `noca` CLI conflict detection unit- and live-tested |
| **P3-0G — Scoped Deterministic Mutation Proof (`mut-notepad-01`)** | Implement `ScopedDesktopMutationGrant` verifier + fail-closed invariant gate in Companion; execute live operator-approved `mut-notepad-01` (**only after explicit authorization**) | Grant verified/consumed once; fresh post-auth `state_id` validated; Notepad types exact `'Orbi NOCA smoke test OK'`; verified by live read-text + screenshot; zero saves; replay/drift/expiry/uncertain tests pass fail-closed |
| **P3-0H — Windows Companion Installer & Cold-Boot Hardening** | Package the 7 cold-boot fixes (permanent non-`%TEMP%` controller path, Session 1 launcher, `-InterfaceAlias Any` WSL-only firewall rules, broad Defender auto-rule audit, `noca-docker0` `ExecStartPre`, keyring/token check) + Companion UI denial-retry (`Deny call` vs `Deny & stop`) | Survives full Windows cold reboot with one-click recovery and verified WSL-only isolation |
| **P3-0I — Orbi Thin Adapter Integration (`Mod19CompanionAdapter`)** | Connect Orbi MOD-04/MOD-08/MOD-09/MOD-18 + Membri enrichment to the standalone Companion service without duplicating execution/ownership state; keep `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` until final acceptance gate | Orbi delegates deterministic and autonomous desktop tasks cleanly through Companion while Phabric and native `noca` CLI continue working independently |
