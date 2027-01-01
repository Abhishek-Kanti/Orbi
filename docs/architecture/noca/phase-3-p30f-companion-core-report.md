# Orbi × Phabric × NVIDIA NOCA — P3-0F Closure Report & P3-0G Readiness Plan

**Branch:** `feature/noca`  
**Base Commit:** `1ec9835379abc0d66a52384e0bddff8505054b5d` (`main` untouched)  
**Orbi Live Execution Gate:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` (preserved)  
**P3-0F Policy:** **Strictly read-only.** Zero live desktop/system mutations executed; zero `--approve-tools`; NVIDIA binaries, OpenShell isolation, controller auth, 30 s observation TTLs, and native NOCA mechanisms preserved untouched.

---

## 1. Implementation Summary (`src/orbi/desktop_companion/`)

Standalone read-only **Phabric Desktop Companion** core package running **without Orbi, Membri, PostgreSQL, FastAPI, or OpenFGA** (verified by fresh-subprocess import isolation):

- [__init__.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/__init__.py), [errors.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/errors.py), [models.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/models.py) — Narrow DTOs, `ExecutionLevel` (`L1`/`L2`/`L3`), `OwnershipAuthorityMode` (`STANDALONE_SQLITE` / `SHARED_EXTERNAL_PROVIDER`), `OwnershipStatus`, `RiskTier`, `TransportMode`, and structured errors preserving `retryable` and `uncertain`.
- [routes.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/routes.py) — Reconciled `69`-route NOCA `v0.0.2` reference inventory (`27` computer, `26` browser, `16` terminal; `37` read-only / `32` mutating), strict `SAFE_READ_ONLY_OBSERVATION_ROUTES` (`16` safe desktop observation/health routes), fail-closed blocking of all `32` mutating routes **and** all `21` sensitive read-only routes (`terminal.file_read`, `terminal.file_exists`, `terminal.file_is_directory`, `terminal.operation_output`, `terminal.working_directory_get`, `browser.clipboard_get`, `browser.page_content`, `browser.current_state`, `computer.input_config`, etc.), anti-traversal path validation, and `validate_call_parameters()` rejecting malformed timeouts/query params.
- [ownership.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/ownership.py) — Single-authority `CompanionOwnershipPort` protocol + standalone SQLite WAL `CompanionStateStore` (`FREE`/`ACTIVE`/`UNCERTAIN_HELD`, fenced `lease_token`, `assert_lease_valid`, redacted request audit log) + `CompanionShutdownFence`.
- [worker_script.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/worker_script.py) — Self-contained sandbox NDJSON stdio worker (**zero `noca_agent` internal imports**, stdlib + `httpx`/`httpx2` only), dual-side `16`-route safe read-only allowlist, streaming `32 MiB` cap (`response_too_large`), `os.stat` credential/TLS rotation reload + single read-only `401`/`403`/`SSLError` retry, `Set-Cookie` stripping, `max_requests=500` & daemon-queue `idle_timeout_s=600` clean recycling (fixed non-daemon executor hang caught by testing), and immediate exit on `stdin` EOF.
- [transport.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/transport.py) & [service.py](file:///f:/Projects/Orbi/src/orbi/desktop_companion/service.py) — `PersistentOpenShellWorkerClient`, fail-closed `OuterLiteCliFallbackClient` (strictly requiring `sandbox_interface == "lite"`), single-WSL-invocation cooperative `ExternalNocaCliDetector`, and `DesktopCompanionService` with workflow-scoped `workflow_session()` lease context manager.
- Tests: [test_p30f_companion_core.py](file:///f:/Projects/Orbi/tests/desktop_companion/test_p30f_companion_core.py) & [test_p30f_security_verification.py](file:///f:/Projects/Orbi/tests/desktop_companion/test_p30f_security_verification.py).

---

## 2. Single-Authority Ownership Contract

- **No competing authoritative ownership stores (and no third mechanism):**
  - **Standalone Phabric deployment:** `DesktopCompanionService(db_path=...)` operates in `OwnershipAuthorityMode.STANDALONE_SQLITE`, using `CompanionStateStore` (SQLite WAL `BEGIN IMMEDIATE`) as the sole desktop lock across L1, L2, and L3.
  - **Integrated Orbi deployment (P3-0L):** MUST inject a single shared `ownership_provider: CompanionOwnershipPort` (`OwnershipAuthorityMode.SHARED_EXTERNAL_PROVIDER`) — either Orbi delegates desktop ownership to the Companion service, or Companion receives an adapter backed by MOD-19's existing PostgreSQL `DesktopOwnershipPort`. Integrated deployments MUST NEVER maintain separate SQLite and PostgreSQL locks for the same canonical desktop (`desktop:<host>:session-<id>:<vm>`).
- **L1 / L2 / L3 Mutual Exclusion:** Every managed operation across Level 1 (Native Windows APIs), Level 2 (Deterministic NOCA worker/Lite), and Level 3 (Autonomous NOCA harness) acquires the same exclusive `DesktopLease` keyed by canonical desktop target.
- **`UNCERTAIN_HELD` Preservation:** Any transport timeout, pipe drop, or crash with `uncertain=True` transitions the canonical desktop to `UNCERTAIN_HELD`, blocking all subsequent L1/L2/L3 acquisitions (`desktop_uncertain_held`) until explicit operator reconciliation.
- **Enforceable Managed Exclusion vs Cooperative External CLI Detection:**
  - *Enforceable exclusion* applies across all Companion/Orbi-managed L1/L2/L3 callers sharing the single `CompanionOwnershipPort` store.
  - *Cooperative external CLI detection* (`ExternalNocaCliDetector`: single combined WSL invocation of `noca vm list -o json` + `noca task list <sandbox>`) is explicitly a **best-effort point-in-time read** at workflow lease acquisition; it detects active standalone native `noca` CLI sessions or unexpected VM links and fails closed (`CompanionExternalCliConflictError`), but cannot prevent an out-of-band operator from invoking `noca` manually *after* the probe completes.

---

## 3. Verified Service-Level vs Worker-Only Latency (`N=5` Trials, `0` Failures)

Measured end-to-end from Windows Python through `DesktopCompanionService.workflow_session()` against live `noca-smoke-1` → `win-desktop` (`Antigravity` 3-step `windows → snapshot → search` and 5-step `+ inspect + read-text`), explicitly including ownership lease acquisition, cooperative external CLI conflict check, worker IPC, controller RPC, redacted SQLite audit persistence, and fenced lease release:

| Workflow (`N=5`, `0` fails) | **Full User-Facing Service Latency** `p50` / `p95` | **Workflow Entry** *(1× External CLI Probe + Lease)* `p50` / `p95` | **Worker-Only Body** *(IPC + Controller + SQLite Audit)* `p50` / `p95` |
|---|---|---|---|
| **Cold 3-Step** *(fresh worker spawn)* | **`9,000.9 ms`** / `22,589.4 ms` | `4,940.8 ms` / `12,750.4 ms` | `4,082.3 ms` / `9,821.3 ms` *(incl. spawn)* |
| **Cold 5-Step** *(fresh worker spawn)* | **`9,070.8 ms`** / `22,900.5 ms` | `4,940.8 ms` / `12,750.4 ms` | `4,152.3 ms` / `10,132.4 ms` *(incl. spawn)* |
| **Warm 3-Step** *(warm persistent worker)* | **`8,170.6 ms`** / `10,823.2 ms` | `4,956.6 ms` / `5,252.9 ms` | **`3,199.3 ms`** / `5,649.9 ms` |
| **Warm 5-Step** *(warm persistent worker)* | **`8,230.7 ms`** / `10,894.2 ms` | `4,956.6 ms` / `5,252.9 ms` | **`3,259.4 ms`** / `5,720.9 ms` |

- Workflow-scoped lease acquisition + single-WSL combined external CLI probing cut external-check overhead from `~30 s` (5× per-call) to **`4.96 s`** once per workflow without weakening conflict detection.
- Warm user-facing 5-step service latency (**`8.23 s`**) is **`8.2×` faster** than autonomous harness (`67.52 s`, 3-step) and **`4.0×` faster** than outer Lite CLI (`32.62 s`, 5-step), with **`0` LLM requests** and full SQLite audit (`27` audited calls across warm trials + warmup).

---

## 4. Security Verification & Parity Status (Honest Classification)

Distinguishing **confirmed NVIDIA design intentions** (`lite.py`/`clients.py` source comments: stateless per-command process, separate WAL `lite.sqlite3`, 69-route allowlist, `32 MiB` cap, `Set-Cookie` stripping, `uncertain=mutating`) from **engineering hypotheses** (bounded heap/socket lifetime, avoiding multiplexed pipe desync):

| Safeguard | Parity Classification | Verification Status | Evidence |
|---|---|---|---|
| **Strict safe read-only route gating (16 safe routes; 32 mutating + 21 sensitive-read routes blocked on BOTH host & worker)** | **PRESERVED** *(stricter than Lite)* | **IMPLEMENTED + TESTED** | `test_all_32_mutating_routes_blocked_in_read_only_mode`, `test_sensitive_read_routes_blocked_fail_closed_on_host_and_worker` (blocks `terminal.file_read`, `browser.clipboard_get`, `browser.page_content`, etc.) |
| **Malformed paths, timeouts (`NaN`/`Inf`/`<=0`/`>600`), unexpected query params, unknown ops** | **PRESERVED** | **IMPLEMENTED + TESTED** | `test_route_matcher_rejects_path_traversal_and_smuggling`, `test_malformed_timeouts_rejected`, `test_unexpected_or_malformed_query_params_rejected` |
| **Credential rotation, permanent `401` fail-closed, `Set-Cookie` stripping & zero secret leakage** | **EQUIVALENTLY_REIMPLEMENTED** | **IMPLEMENTED + TESTED (isolated mock)**; **UNVERIFIED (live WSL `/dev/shm` rotation)** | `test_real_worker_credential_rotation_auth_failure_and_no_secret_leak` against real rendered worker + local HTTP server; live `/dev/shm` token swap deferred to P3-0G |
| **Bounded worker recycling (`max_requests`, `idle_timeout_s`) & `32 MiB` streaming cap** | **EQUIVALENTLY_REIMPLEMENTED** | **IMPLEMENTED + TESTED** | `test_real_worker_bounded_max_requests_recycle_and_respawn`, `test_real_worker_idle_timeout_recycle_and_response_size_cap` (caught & fixed non-daemon stdin thread exit bug!) |
| **Request correlation desync, timeout recovery & `UNCERTAIN_HELD` desktop lock** | **EQUIVALENTLY_REIMPLEMENTED** | **IMPLEMENTED + TESTED** | `test_persistent_worker_client_detects_eof_and_desync`, `test_real_worker_timeout_recovery_respawns_cleanly`, `test_uncertain_transport_failure_marks_desktop_uncertain_held` |
| **Crash recovery & orphan cleanup (`stdin` EOF + graceful shutdown + `CompanionShutdownFence`)** | **EQUIVALENTLY_REIMPLEMENTED** | **IMPLEMENTED + TESTED (unit + live)** | Live parent-crash EOF exit verified (`PID 1471`), graceful shutdown (`317 ms`, zero orphans), live E2E test |
| **Single-authority ownership + cooperative external CLI detection** | **PRESERVED** *(extended)* | **IMPLEMENTED + TESTED (unit + live)** | `test_single_authority_shared_ownership_provider_and_workflow_session`, `test_service_blocks_on_external_noca_cli_conflict`, live E2E |
| **Lite fallback guard (refuses `regular` sandbox; never bypasses ownership/auth)** | **PRESERVED** | **IMPLEMENTED + TESTED** | `test_lite_fallback_rejects_regular_sandbox_and_enforces_ownership` |
| **Future NOCA release compatibility (zero `noca_agent` imports; `/app/config/config.toml` self-check + Lite fallback)** | **INTENTIONALLY_DIFFERENT** *(mitigated)* | **IMPLEMENTED + TESTED (AST + live)** | `test_worker_script_valid_ast_zero_noca_agent_imports_and_read_only_routes`; future upstream `config.toml` schema drift remains inherently **UNVERIFIED** until upstream release |

---

## 5. Native Skill Generalization Assessment (5 Honest Evaluation Dimensions)

Re-uploaded the revised anti-flailing [SKILL.md](file:///f:/Projects/Orbi/docs/architecture/noca/skills/windows-targeted-observation/SKILL.md) to `noca-smoke-1` and ran the focused 2-app re-test (`gen-winui-settings-02` and `gen-docker-fallback-02`). Both hit immediate free-tier OpenRouter upstream errors (`MODEL_ERRS=15` and `MODEL_ERRS=5`, `0` tool calls) and were stopped cleanly without repeating uninformative free-tier runs.

Honest separation across the 5 evaluation dimensions (no unverified accuracy percentage claims; occluded apps are explicitly marked as **not** content-understood from a foreground desktop screenshot):

| App & UI Framework | Path | 1. Window ID | 2. Accessibility Retrieval | 3. App Content Understanding | 4. Screenshot Capture | 5. Task / Op Completion |
|---|---|---|---|---|---|---|
| **Antigravity IDE** *(Electron, foreground)* | L3 (`bench-skill-02`) | Yes | Yes (rich UIA + `search`) | Yes (`SKILL.md` verified via UIA) | Omitted (unneeded) | **Succeeded** (`67.5 s`, `63.7K` in) |
| **Antigravity IDE** *(Electron, foreground)* | L2 (`Companion`) | Yes | Yes (`30` nodes + `search`/`inspect`/`read-text`) | Structured metadata/text returned | Optional (`1.95 s`) | **Succeeded** (`8.23 s` warm svc / `3.26 s` worker) |
| **Windows Settings** *(WinUI 3/UWP, background/cloaked)* | L3 (`-01` / `-02`) | `-01` Yes / `-02` Blocked | `-01` Failed (no UIA root, 10 calls) | **No** | `-01` Foreground only *(occluded)* | `-01` **Failed (`422`)**; `-02` **Stopped** (`15` upstream errs) |
| **Windows Settings** *(WinUI 3/UWP, background/cloaked)* | L2 (`Companion`) | Yes (`4` Win32 roots) | **No** (`0` `windows_uia` roots — cloaked) | **No** *(honestly reported)* | Not used for occluded app | **Succeeded** (`1.73 s` worker — honest `NO_UIA_ROOT`) |
| **Windows Terminal** *(DirectWrite, background)* | L3 (`-01`) | Yes | Partial (chrome/tabs only) | **No** (console text unexposed) | Foreground only *(occluded)* | **Failed (`model_http_422`)** (`14` calls, `65.4 KB`) |
| **Windows Terminal** *(DirectWrite, background)* | L2 (`Companion`) | Yes | Partial (`23` chrome/tab nodes) | Partial (window/tab title only) | Not used for occluded app | **Succeeded** (`4.72 s` worker) |
| **Docker Desktop** *(Electron, background, sparse UIA)* | L3 (`-01` / `-02`) | `-01` Yes / `-02` Blocked | `-01` Sparse (`11` panes) | **No** *(occluded behind IDE)* | `-01` Yes (`1` + `5` zooms — desktop only) | `-01` **Stopped** (`29` errs); `-02` **Stopped** (`5` errs) |
| **Docker Desktop** *(Electron, background, sparse UIA)* | L2 (`Companion`) | Yes | Sparse (`11` panes, 0 containers) | **No** *(occluded; desktop PNG does not inspect occluded app)* | Yes (`397 KB` desktop PNG) | **Succeeded** (`5.35 s` worker) |

---

## 6. P3-0G Readiness Plan — Scoped Deterministic Notepad Mutation (UNEXECUTED)

**Status: DESIGN & IMPLEMENTATION PLAN READY — DO NOT EXECUTE UNTIL EXPLICIT USER AUTHORIZATION.**

### 6.1 Concrete Implementation Plan (`src/orbi/desktop_companion/`)

1. **`grants.py` (New — Standalone HKDF-SHA256 Action-Bound Grant Engine):**
   - Pure-stdlib RFC 5869 HKDF-SHA256 + canonical JSON SHA-256 (`ScopedDesktopMutationGrant`), mirroring MOD-19 `authz.py` without importing Orbi.
   - Required bound fields: `grant_id`, `key_id`, `issued_at`, `expires_at` (`5–300 s`, clock skew `<= 5 s`), `single_use=True`, `canonical_target`, `sandbox_name`, `desktop_session_id=1`, `application_invariant` (`process_name="Notepad.exe"`, `window_class_allowlist=("Notepad",)`, `window_title_regex`, `require_new_or_empty_document=True`), `action_contract` (`workflow_id="mut-notepad-01"`, `exact_text="Orbi NOCA smoke test OK"`, `exact_text_sha256`, `permitted_routes=("computer.actions",)` or scoped launch+type, `prohibited_ops=("save","file_write","ctrl_s","close_with_save")`, `max_mutations=3`), `request_fingerprint_sha256`, `signature_hmac`.
2. **`ownership.py` (Additive Schema v2 Migration):**
   - Add `consumed_grants(grant_id TEXT PRIMARY KEY, consumed_at TEXT NOT NULL, device_id TEXT NOT NULL, fingerprint_sha256 TEXT NOT NULL)` in `companion.sqlite3` (atomic single-use replay prevention inside `BEGIN IMMEDIATE`).
3. **`worker_script.py` & `routes.py` (Explicit Scoped Mutation Opt-In):**
   - Keep `read_only_only=True` as default. For P3-0G scoped mutation mode, allow **only** the exact routes bound in the verified grant (never `terminal.file_write`, never arbitrary shell, never blanket `--approve-tools`), and pass `mutating=True` so any timeout/transport error returns `uncertain=True`.
4. **`service.py` (`execute_scoped_notepad_mutation(device_id, grant)`):**
   - **Step 1 (Pre-Dispatch Gate):** Verify shutdown fence, grant HMAC signature, expiry/skew, `canonical_target` match, `exact_text_sha256`, and atomically consume `grant_id` in `consumed_grants` BEFORE any sandbox/controller call.
   - **Step 2 (Ownership & External CLI):** Run `ExternalNocaCliDetector.probe()` + acquire exclusive `DesktopLease` (`L2_DETERMINISTIC_NOCA`).
   - **Step 3 (Post-Auth Fresh Observation):** Launch clean Notepad (or focus newly launched blank Notepad window only — never touch existing user documents!), wait briefly, and capture fresh `GET /accessibility/windows?query=Notepad` + `POST /accessibility/snapshot` (`provider=windows_uia`, `retain=true`) verifying `state.header.created_at >= grant.issued_at` and age `<= 15,000 ms`.
   - **Step 4 (Target & Focus Invariant Gate — Fail-Closed):** Verify `app_name == "Notepad.exe"`, title matches allowlist, active foreground window (`active_window` check) matches target `root_id`, editor control ref has `role in {"Document", "Edit"}`, and initial editor text is empty (`require_new_or_empty_document=True` — **abort if any existing user text is present!**).
   - **Step 5 (Bounded Execution & Focus-Race Handling):** Dispatch single bounded `POST /actions` typing **only** `grant.exact_text` against the verified `state_id` and semantic editor `ref` (zero save hotkeys, zero file writes). If controller rejects pre-dispatch (`state_expired`, `visual_focus_precondition_failed`, `target_gone`), allow at most 1 fresh re-observation + full invariant re-check while grant is unexpired; if focus shifted to another app, **abort fail-closed**. If transport times out or crashes mid-dispatch (`uncertain=True`), transition desktop to **`UNCERTAIN_HELD`**, run read-only verification observation, and escalate without retrying.
   - **Step 6 (Post-Action Ground-Truth Verification):** Re-read editor text via `POST /accessibility/read-text` (`source="live"` or fresh snapshot) AND capture verification screenshot (`GET /screenshot/`). Require exact match `"Orbi NOCA smoke test OK"` and confirm zero disk writes/saves. Leave Notepad unsaved for operator inspection (or close only if explicitly authorized without saving), record redacted audit receipt, and release lease.

### 6.2 P3-0G Test Plan (Unit + Live After Explicit Authorization)

- **Offline Unit & Fault-Injection Tests (No Desktop Mutation):**
  1. Valid HKDF-SHA256 grant verification, canonical fingerprint tamper rejection, wrong key_id rejection.
  2. Expired grant & future-skew rejection; atomic replay rejection (`consumed_grants` PK).
  3. Existing non-empty Notepad document rejection (`require_new_or_empty_document=True` fail-closed).
  4. Focus-change race (`active_window != target root_id` or `visual_focus_precondition_failed`) aborts without typing.
  5. Prohibited op / extra action beyond `max_mutations` / mismatched `exact_text_sha256` rejected fail-closed.
  6. Mid-mutation timeout (`uncertain=True`) transitions lock to `UNCERTAIN_HELD` and blocks subsequent calls without retry.
  7. Live `/dev/shm` token-rotation fault-injection test against `noca-smoke-1` (closing remaining `UNVERIFIED` parity item).
- **Single Authorized Live Proof (`ORBI_COMPANION_ALLOW_SCOPED_NOTEPAD_TEST=1`, ONLY after user approval of exact grant payload):**
  - Execute `mut-notepad-01`, verify exact text `'Orbi NOCA smoke test OK'` via live `read-text` + screenshot PNG, confirm zero saved files, confirm `consumed_grants` prevents replay, and verify clean lease release (`FREE`).

---

## 7. Preserved Product Roadmap (Standalone Companion First)

- **P3-0G:** Scoped deterministic mutation proof (`mut-notepad-01` + live token-rotation test).
- **P3-0H:** Native Windows System Controls (Level 1, unified Companion governance/ownership/audit):
  - **H1:** Audio, mute, media, and supported brightness controls (+ read-only system telemetry).
  - **H2:** Window management and application operations.
  - **H3:** Sensitive system, connectivity (Wi-Fi/Bluetooth), power (lock/sleep/restart/shutdown), and scoped file operations.
- **P3-0I:** Windows installer and cold-boot hardening.
- **P3-0J:** Standalone Telegram integration (without Orbi or Membri).
- **P3-0K:** Phabric website and visual workspace integration.
- **P3-0L:** Optional Orbi adapter integration (`Mod19CompanionAdapter`, single shared ownership authority).
- **P3-0M:** Authorized external AI integration through supported interfaces.
