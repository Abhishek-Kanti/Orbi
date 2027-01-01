# Orbi × NVIDIA NOCA — Phase 3 P3-0C & P3-0D Completion Report & Operational Runbook

**Branch:** `feature/noca`  
**Base Commit:** `ebdbaf5881fd11e114756f401e58dba06bff52d9` (P3-0B checkpoint; `main` untouched)  
**Alembic Head:** `0025_noca_outer_cli_absence` (single linear head)  
**Orbi Live Execution Gate:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` (preserved)  
**Pinned Runtime:** NOCA `v0.0.2` (`0807956d52a0da2664259973ceb5d1e9122dd00f`), OpenShell `v0.1.4`, Cosign `v3.1.7`, Signed Agent Image `ghcr.io/nvidia/noca@sha256:b72c5ddfa7b297011f1c03fcdd43031c3ace462cb6cf85ee9b65a001ecd6596f`

---

## 1. Executive Summary

P3-0C (standalone Windows/WSL2 NOCA runtime provisioning) and P3-0D (Orbi Windows-to-WSL2 transport hardening, outer-CLI absence protocol alignment, and Migration `0025`) are complete and verified end-to-end:

- **Natural terminal desktop task completion verified (`obs-smoke-04`):** Completed naturally (`state=completed`, inner `status=succeeded`, `reason=completion_checks_passed`) in **6 model requests** (`planner: 2`, `executor: 3`, `assessment: 1`), **33 events**, **68.0 s** active execution (`111.1 s` total CLI wall), capturing a genuine **1920×1080 PNG screenshot** (`370,088` bytes) of the active Windows desktop (`Antigravity IDE` — `Orbi - Antigravity IDE - Diff: provision-openssh-wsl-only.ps1`), with `--approve-tools` omitted, zero mutating tool calls, and zero approval requests.
- **OpenShell `v0.1.4` trusted host-gateway DNS resolved without security bypasses:** Deployed an isolated static native Docker Engine (`29.10.1`) inside Ubuntu-24.04 on `/run/noca-docker/docker.sock`, preserving Docker Desktop and all existing Orbi containers/volumes untouched. `runtime-descriptor.json` populates `host_gateway_ip = "127.0.0.1"`, supervisor `ExtraHosts` populates `host.openshell.internal:127.0.0.1`, and `noca router probe noca-smoke-1` passes (`pong`).
- **P3-0D transport & Migration `0025` verified:** **267 passed, 0 failed, 2 skipped** (non-DB NOCA unit suite), **34 passed, 0 failed** (live Windows → WSL2 suite including real outer Go CLI `exit_code=1` `observe_defensive_absence` and `observe_corroborated_absence`), and full disposable `pgvector/pgvector:pg16` upgrade/downgrade/compatibility verification of `0025_noca_outer_cli_absence`.

---

## 2. Verified Isolated Native Docker Engine Configuration (Ubuntu-24.04)

### Root Cause Resolved
Under Docker Desktop WSL2, containers execute inside Docker Desktop's separate LinuxKit VM (`docker-desktop`). Changing `grpc_endpoint` in `gateway.toml` to `https://host.docker.internal:8080` allowed supervisor startup, but `openshell-driver-docker` (`v0.1.4`) parses the `grpc_endpoint` host as `Option<IpAddr>`. Because `host.docker.internal` is a hostname rather than an IP literal, it wrote `"host_gateway_ip": null` and `ExtraHosts: []`, causing Policy DNS to reject `host.openshell.internal` with `OCSF NET:REFUSE [MED] DENIED host.openshell.internal [reason:policy_dns_trusted_gateway_unavailable]`.

### Isolated Deployment (Non-Conflicting & Reversible)
- **Static binaries:** Official Docker `29.10.1` (`docker-29.10.1.tgz`, SHA-256 `061642059fa7f2ed9b2f04a327a951cff4249585cf04b2661c2a6539197c9962`) extracted exclusively to `/opt/noca-docker/` (leaving `/usr/bin/docker` and `/var/run/docker.sock` owned by Docker Desktop untouched).
- **Systemd unit:** `/etc/systemd/system/noca-dockerd.service`:
  - Socket: `unix:///run/noca-docker/docker.sock`
  - Data root: `/var/lib/noca-docker` (`overlay2` on ext4)
  - Exec root: `/run/noca-docker/exec`
  - Bridge: `noca-docker0` (`172.30.0.0/24`, non-overlapping with `docker0` and WSL2 `192.168.96.0/20`)
  - ACL: `ExecStartPost` applies `setfacl -m u:abhishek_kanti:rw /run/noca-docker/docker.sock` (`other::---`) so `systemd --user` accesses the socket without restarting WSL.
- **NOCA OpenShell gateway config (`~/.noca/openshell/gateway/`):**
  - `gateway.toml`: `socket_path = "/run/noca-docker/docker.sock"`, `grpc_endpoint = "https://127.0.0.1:8080"` (restored original default).
  - `gateway.env` & `noca-openshell-ebe8e548a6d0.service`: `DOCKER_HOST=unix:///run/noca-docker/docker.sock`, `After=noca-dockerd.service`.
  - `manifest.yaml`: `docker_host: unix:///run/noca-docker/docker.sock` with recalculated `config_sha256`, `env_sha256`, and `service_file_sha256`.
  - Backups preserved at `*.pre-native-docker.bak` for full rollback.
- **Docker Desktop preservation verified:** All 6 pre-existing containers (`orbi-postgres`, `orbi-openfga`, `orbi-openfga-migrate`, `orbi-bench-pg-current`, `orbi-bench-pg-tuned`, `orbi-bench-openfga`) and all named volumes remain untouched.

---

## 3. Credential Store, Model Router & Compatibility Configuration

### Credential Store (`GNOME Keyring`)
- `noca credentials doctor` → `{"status":"ready"}`.
- Zero plaintext provider API keys stored in `~/.noca/router.yaml` or repository files.
- Stored references:
  - `cohere`: `ncu1:a5746adf9e2990eb8b5f36b59d7643a6:provider:72e8088a05b38ae3...`
  - `openrouter`: `ncu1:a5746adf9e2990eb8b5f36b59d7643a6:provider:7f871cbf905f6e0c...`

### Active Model Router (`127.0.0.1:8090`)
NOCA's `type=openai` provider appends `/v1/chat/completions` to `base_url`; therefore configured base URLs omit trailing `/v1`:

| Alias | Provider | Base URL | Upstream Model | Timeout |
|---|---|---|---|---|
| `noca/planning` | `cohere` | `https://api.cohere.ai/compatibility` | `command-a-plus-05-2026` | `120s` |
| `noca/general` | `openrouter` | `https://openrouter.ai/api` | `particle-ai/particle-1:free` | `120s` |

### Live Multimodal + Tool-Calling Probe Matrix (Inside `noca-smoke-1`)
| Candidate Model | Result | Detail |
|---|---|---|
| `nvidia/nemotron-3.5-super-vl:free` | HTTP `503` | Nvidia upstream: `content safety screening is temporarily unavailable` (`1112 ms`) |
| `nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free` | HTTP `503` | Nvidia upstream: `content safety screening is temporarily unavailable` (`469 ms`) |
| `google/gemma-4-31b-it:free` | HTTP `429` | Google AI Studio shared free-pool rate limit (`721–990 ms`) |
| `google/gemma-4-26b-a4b-it:free` | HTTP `429` | Google AI Studio shared free-pool rate limit (`290–346 ms`) |
| `particle-ai/particle-1:free` | **PASS** | Turn 1 (`1829 ms`): PNG vision → structured `tool_calls`; Turn 2 (`1289 ms`): multi-turn `role: "tool"` confirmation |

### Supported NOCA Model Compatibility & Overhead Investigation
- **Planner override applied via supported `noca sandbox config set noca-smoke-1`:**
  ```toml
  [models.planner]
  force_tool_calls = false
  ```
  Required because Cohere's OpenAI-compatible endpoint returns HTTP `400` (`tool_choice is not supported for this model`) when `pydantic_ai` forces tool choice during planning.
- **Root cause of `obs-smoke-03` overhead (30 requests, 163 events, `tool_retries_exhausted`):**
  1. Asking for screenshot + accessibility enumeration + summary caused Cohere to emit a separate reporting-only step (`step_summarize`), which NOCA's own planner guidelines discourage because each step must produce fresh step-local evidence.
  2. `step_inspect_windows` returned ~70 Win32 roots (~25 KB JSON), forcing `step_summarize` to paginate in 6 KB chunks via `step_details`.
  3. On `terminate`, citing prior-step IDs/explanations tripped `noca_agent`'s strict observation-ID validator; with default `Limits.tool_retries = 1`, this immediately raised `tool_retries_exhausted` and triggered a full replan.
- **Supported NOCA tuning options (no runtime fork required):**
  - Per-sandbox overrides via `noca sandbox config set`: `force_tool_calls`, `parallel_tool_calls`, `omit_tool_patterns`, `constrained_planner_schema`, `repair_json_arguments`, `max_output_tokens`, `temperature`.
  - `[limits]` fields supported in `/app/config/config.toml`: `max_steps`, `max_model_requests`, `max_substeps`, `tool_retries`, `model_retries`, `model_retry_seconds`, `request_timeout_seconds`, `context_compaction_tokens`, `context_compaction_fraction`.
  - Task-shaping in Orbi: keep single-outcome observations concise, omit unnecessary full-tree `accessibility` dumps when visual observation suffices, and discourage reporting-only steps.

---

## 4. Controlled Read-Only Desktop Observation Evidence (`obs-smoke-01` – `obs-smoke-04`)

All four runs omitted `--approve-tools` (`approve_tools: false` enforced by `noca_agent.executor.needs_approval`):

| Task ID | Terminal State | Reqs | Steps | Tool Calls / Artifacts | Outcome & Key Finding |
|---|---|---|---|---|---|
| `obs-smoke-01` | `failed` (`rev=4`) | `1` | `0` | None | Surfaced Cohere HTTP 400 (`tool_choice` unsupported); resolved via supported `[models.planner] force_tool_calls = false`. |
| `obs-smoke-02` | `stopped` (`rev=10`) | `3` | `1` (interrupted) | Plan activated | Confirmed Cohere planning succeeded; proved `noca task start` is async and `noca task stop` drains cleanly. |
| `obs-smoke-03` | `stopped` (`rev=55`) | `30` | `4` completed, `2` failed, `1` interrupted | `computer` (3 PNGs ~395 KB each), `accessibility` (~70 Win32 roots + 14-node UIA tree), `inspect_image`, `step_details` | Proved genuine desktop observation (matched Antigravity IDE PID `9224`, TeamViewer PID `14396`, NVIDIA Share PID `15444`, exact taskbar clock `12:44 AM 01-01-2027`); surfaced reporting-step / `step_details` pagination overhead. |
| **`obs-smoke-04`** | **`completed` / `succeeded` (`rev=13`)** | **`6`** (`planner: 2`, `executor: 3`, `assessment: 1`) | **`1` (`step_1` completed)** | `computer` (1 PNG `370,088` bytes, `1920×1080`, `obs-2eac501750a74a6784a9121b97b01e48-0.png`) | **Natural terminal completion** (`completion_checks_passed`, `r1=satisfied`) in **68.0 s** active execution (`111.1 s` total wall). Identified exact foreground window `Orbi - Antigravity IDE - Diff: provision-openssh-wsl-only.ps1 (Resolved: Accepted)`. Zero mutating tool calls; zero approval requests. |

---

## 5. P3-0D Transport, Protocol & Migration `0025` Verification

### Code & Schema Changes (Uncommitted on `feature/noca`)
- [config.py](file:///f:/Projects/Orbi/src/orbi/config.py): Added `noca_wsl_distro` validation (defaults to `Ubuntu-24.04` on Windows) while keeping `noca_allow_live_execution=False`.
- [transport.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/transport.py): Implemented Windows → WSL2 `wsl.exe` invocation with `/usr/bin/env ORBI_NOCA_INVOCATION_ID=...` tagging, Linux child reaping on timeout/cancellation, secret redaction, and closed read-only diagnostic argv allowlist.
- [protocol.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/protocol.py) & [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod19_noca/models.py):
  - Added strict `_validate_task_not_found_status()` accepting ONLY:
    - Inner `noca-agent` JSON envelope (`exit_code == 4`, `ok == False`, `error.code == "task_not_found"`), OR
    - Verified outer Go CLI (`exit_code in (1, 4)`, empty stdout, exact structured stderr token `noca-agent: task_not_found`).
  - Fails closed on generic `exit_code=1` errors, other `noca-agent` error codes, stdout/stderr mixes, unexpected exit codes, truncated/paginated `task list`, and contradictory presence.
  - Normalized `get_router_status()` for live `"running (PID ...)"` output.
- [0025_noca_outer_cli_absence_exit_code.py](file:///f:/Projects/Orbi/alembic/versions/0025_noca_outer_cli_absence_exit_code.py): Additive, reversible migration updating `ck_noca_observations_state_by_kind` on `orbi_app.noca_observations` from `status_exit_code = 4` to `status_exit_code IN (1, 4)` for `DEFENSIVE_ABSENCE` and `CORROBORATED_ABSENCE` while preserving `status_error_code = 'task_not_found'` and all corroboration/freshness invariants.

### Verification Results
- **Non-DB NOCA unit suite:** **267 passed, 0 failed, 2 skipped**.
- **Live Windows → WSL2 P3-0D suite (`ORBI_NOCA_P30D_REAL_WSL=1`):** **34 passed, 0 failed** (including live `observe_defensive_absence` and `observe_corroborated_absence` against `noca-smoke-1` confirming `status_exit_code == 1`, `status_wire_format == "go_cli_stderr"`, `list_corroborated == True`, and real Linux child reaping on timeout & cancel).
- **Disposable `pgvector/pgvector:pg16` verification of Migration `0025` (isolated container torn down after run):**
  - `base → 0024`: seeded existing `exit_code=0`/`4` rows; verified `exit_code=1` rejected by `CheckViolation`.
  - `0024 → 0025`: preserved all 3 pre-0025 rows; accepted outer-CLI `exit_code=1` `DEFENSIVE_ABSENCE` and `CORROBORATED_ABSENCE`; rejected all 8 invalid combinations (`exit_code` in `{0, 2, 3, 5, 124}`, `storage_busy`, `list_corroborated=False`, `TASK_STATUS` exit 1).
  - `0025 → 0024 → 0025`: downgrade failed closed while `exit_code=1` rows existed; succeeded cleanly once removed; re-upgrade restored `0025` cleanly with all 3 pre-0025 rows intact.

---

## 6. Windows Startup Workaround & Restart / Recovery Runbook

### Verified Windows Provisioning & Startup Workaround
- Hardened OpenSSH Server runs exclusively on `vEthernet (WSL)` IP `192.168.96.1:22` (`AllowUsers "abhishek kanti" "laptop-abhishek\abhishek kanti"`, firewall rules `Orbi-NOCA-SSH-WSL-Only` and `Orbi-NOCA-Controllers-WSL-Only`, default `OpenSSH-Server-In-TCP` disabled).
- **Elevated SSH vs Limited Scheduled Task mutex mismatch (upstream NOCA `v0.0.2`):** Admin SSH sessions create `Global\NOCAServiceMutation` and `Global\NOCAServiceOwner-*` at High Integrity, while NOCA's Scheduled Task `NOCAServices-0-0-2` runs at Medium Integrity (`-RunLevel Limited`) and fails with `UnauthorizedAccessException` (`0x1`).
- **Workaround:** Start controllers directly from the logged-in interactive Windows Session 1 via `C:\Users\Abhishek Kanti\AppData\Local\Temp\noca-services\0.0.2\noca-launch.cmd`.

### Cold-Start / Post-Reboot Recovery Procedure
1. **Windows host (interactive Session 1):**
   - Verify `vEthernet (WSL)` IPv4 address (`Get-NetIPAddress -InterfaceAlias '*WSL*' -AddressFamily IPv4`). If the Hyper-V WSL2 subnet changed after reboot, re-run the hardened OpenSSH/firewall sync script (`C:\Users\Abhishek Kanti\AppData\Local\Orbi\noca\v0.0.2\provision-openssh-wsl-only.ps1`) as Administrator and update `win-desktop` if IP changed.
   - Launch `C:\Users\Abhishek Kanti\AppData\Local\Temp\noca-services\0.0.2\noca-launch.cmd` in the interactive Windows desktop session (non-elevated Session 1) and verify PIDs on ports `8000`, `8001`, `8002` run in `SessionId = 1`.
2. **Ubuntu-24.04 WSL2:**
   - Unlock GNOME Keyring in your WSL2 session and confirm `noca credentials doctor` returns `{"status":"ready"}`.
   - Confirm isolated native Docker daemon is active: `sudo systemctl is-active noca-dockerd.service` (re-ensure `noca-docker0` bridge exists if rebooted; add `ExecStartPre` bridge creation if automating cold boot).
   - Start/verify OpenShell gateway: `systemctl --user status noca-openshell-ebe8e548a6d0.service` and `noca gateway status` (`Status: connected`).
   - Start/verify Model Router: `noca router start && noca router status`.
   - Verify end-to-end health:
     ```bash
     noca vm test win-desktop --ssh-details
     noca vm services status win-desktop -o json
     noca sandbox list
     noca router probe noca-smoke-1
     ```

---

## 7. Remaining Limitations

1. **Admin SSH vs Limited Scheduled Task mutex mismatch:** Read-only `noca vm services status` and `noca vm test` succeed over SSH, but SSH-triggered `noca vm services start` / `restart` require the Session 1 launcher workaround until an Orbi Windows Desktop Companion installer manages Session 1 directly.
2. **Dynamic WSL2 Hyper-V subnet:** `192.168.96.1` and WSL-only firewall rules may rotate across Windows reboots until automated by the installer.
3. **`noca task start` post-launch `events` 30s timeout (`START_RC=1` while task runs):** Observed in both `obs-smoke-03` and `obs-smoke-04` (`noca task start` returned exit `1` after 30–55 s because its follow-up `events` RPC timed out, even though the task had already started and ran to `completed`). This directly validates Orbi's Phase 2 `LAUNCH_ATTEMPTED` + `visibility_grace_anchor_at` + `CORROBORATED_ABSENCE` reconciliation contract.
4. **Transient `semantic_worker_unavailable` on idle Windows desktop:** `:8000/health/ready` can transiently report `HTTP 503` for `semantic_worker` when the desktop is idle/locked while `visual_adapter` remains `ready`; active UIA calls succeeded during `obs-smoke-03`.
5. **Free-tier upstream availability:** Nvidia Nemotron `:free` models returned `503` and Google Gemma `:free` models returned `429` during testing; `particle-ai/particle-1:free` succeeded consistently (`1.3–1.8 s`), though free-tier quotas remain subject to upstream provider capacity.
6. **Orbi live execution remains disabled:** `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False` by policy; live Orbi orchestration wiring and mutating/HIL execution belong to the next milestone.

---

## 8. Prepared Next-Milestone Tests (DO NOT EXECUTE YET)

### Test A — Controlled Notepad Interaction Test (Mutating, Explicit Pre-Approval Only After Authorization)
- **Objective:** Verify bounded Windows desktop UI mutation (`launch Notepad → type known sentinel text → visually verify text → close without saving or leave cleanly verifiable`) via NOCA `computer_use`.
- **Pre-flight:**
  1. Ensure Windows desktop Session 1 is unlocked and no unsaved Notepad windows are open.
  2. Confirm `noca gateway status`, `noca router probe noca-smoke-1`, and `noca vm services status win-desktop -o json` are healthy.
- **Proposed Command (UNEXECUTED):**
  ```bash
  noca task start noca-smoke-1 \
    --task-id "mut-notepad-01" \
    --query "Open Windows Notepad, type the exact single line 'Orbi NOCA smoke test OK', take one screenshot to verify the text is visible in Notepad, and stop without saving the file. Do not open any other application or modify any files on disk."
  ```
  *(Omit `--approve-tools` so every mutating action pauses for explicit HIL approval — see Test B — or approve each step interactively after inspecting its exact `tool` and `args`.)*
- **Acceptance Criteria:**
  - Notepad opens in Session 1 with exact text `Orbi NOCA smoke test OK`.
  - Verification screenshot confirms the text; zero disk writes occur; task reaches `completed` cleanly.
  - Operator closes Notepad without saving after verification.

### Test B — Dedicated Live Human-in-the-Loop (HIL) Approval Test (Deny + Approve Positive-Evidence Flow)
- **Objective:** Prove end-to-end runtime enforcement of `needs_approval` when `--approve-tools` is omitted, plus both `deny` and `approve` response lifecycles with positive-evidence verification (`feedback show` + `events`).
- **Phase B1 — Deny Path (Zero Desktop Mutation):**
  1. Launch without `--approve-tools`:
     ```bash
     noca task start noca-smoke-1 \
       --task-id "hil-deny-01" \
       --query "Move the mouse cursor 10 pixels to the right using computer_action. Do not click or type."
     ```
  2. Poll `noca task status noca-smoke-1 --task-id hil-deny-01` until `state == "awaiting_feedback"`.
  3. Inspect `noca task feedback list noca-smoke-1 --task-id hil-deny-01` and confirm a pending `TOOL_APPROVAL` request for `computer_action` with exact arguments and `coordinate_scale`.
  4. Send explicit denial:
     ```bash
     noca task respond noca-smoke-1 --task-id hil-deny-01 --request-id <REQUEST_ID> --decision deny
     ```
  5. Verify via `noca task feedback show` + `noca task events` (`response_recorded` / `request_consumed`) and confirm zero desktop mutation occurred, then ensure task reaches terminal `completed`/`stopped`.
- **Phase B2 — Approve Path (Single Bounded Action):**
  1. Repeat with `--task-id hil-approve-01` and a benign reversible action (e.g., opening Notepad or moving the mouse cursor cleanly).
  2. Confirm pause in `awaiting_feedback`, inspect exact `approvals[]` payload, send `--decision approve`, verify `response_recorded` + `request_consumed` in `events`, verify actual Windows desktop effect, and verify natural terminal `completed` status.

---

## 9. Cold-Boot Recovery & Future Windows Desktop Companion Installer Findings

A full laptop shutdown and cold-boot recovery test surfaced seven concrete operational findings that must be handled by the future Orbi Windows Desktop Companion installer and launcher:

1. **Windows `%TEMP%` cleanup deletes extracted controller binaries:** Reboot / Temp cleanup removed `computer_controller.exe`, `browser_controller.exe`, `terminal_controller.exe`, and `run_executables.bat` from `%LOCALAPPDATA%\Temp\noca-services\0.0.2\`, while leaving `noca-controllers-windows-v0.0.2.zip`, `service-auth-token`, and `service-tls\` intact. Re-extracting from the cached archive without overwriting `service-auth-token` or `service-tls\` restored services cleanly. **Installer requirement:** Install controllers into a permanent non-temp directory (e.g., `%LOCALAPPDATA%\Orbi\noca\...`).
2. **Job Object termination vs persistent Session 1 launch:** Spawning `noca-launch.cmd` directly from a transient shell exits controllers when the parent job object closes. Once binaries exist and no elevated SSH mutex is held, `schtasks /run /tn "NOCAServices-0-0-2"` launches persistent interactive `SessionId=1` controllers (`:8000`, `:8001`, `:8002`) cleanly.
3. **Hyper-V WSL2 adapter GUID rotation breaks `-InterfaceAlias` firewall rules:** Binding `New-NetFirewallRule -InterfaceAlias "vEthernet (WSL (Hyper-V firewall))"` stores the volatile Hyper-V adapter GUID, which rotated across reboot (`b0ec19e8-...` → `{F8342629-...}`) and blocked WSL2 traffic to `:22` and `:8000-8002`. Updating `Orbi-NOCA-SSH-WSL-Only` and `Orbi-NOCA-Controllers-WSL-Only` to `-InterfaceAlias Any` while preserving strict `-LocalAddress 192.168.96.1 -RemoteAddress 192.168.96.0/20` keeps access WSL-only and survives adapter GUID rotation.
4. **Unintended Windows Defender auto-created `Public` controller rules:** Windows Firewall auto-prompts created 6 broad `Public`-profile `Any → Any` allow rules for `computer_controller.exe`, `browser_controller.exe`, and `terminal_controller.exe` (exposing `0.0.0.0:8000-8002` on Public Wi-Fi). All 6 broad rules were removed (`BROAD_CONTROLLER_RULE_COUNT=0`), and authenticated TLS health checks from inside `noca-smoke-1` (`:8000/health/live`, `:8000/health/ready`, `:8001/health`, `:8002/health`) all returned HTTP `200`. **Installer requirement:** Audit/remove broad auto-rules and restrict controller exposure strictly to the WSL subnet.
5. **Ephemeral `noca-docker0` bridge recreation on WSL2 reboot:** Resolved permanently via `ExecStartPre` bridge creation (`172.30.0.1/24`) in `/etc/systemd/system/noca-dockerd.service`.
6. **GNOME Keyring cold-boot lock:** Headless WSL2 starts with `login.keyring` locked; unlocking via Seahorse + `gnome-keyring-daemon --unlock` restored `noca credentials doctor` → `{"status":"ready"}`.
7. **Volatile `/dev/shm` sandbox credential file:** Restarting `noca-smoke-1` clears `/dev/shm/noca-credentials-10002/service-token`; re-running `noca sandbox link noca-smoke-1 win-desktop` restores the token cleanly without losing persisted sandbox overrides (`[models.planner] force_tool_calls = false`).

---

## 10. Standalone Live HIL Verification & Pinned NOCA `v0.0.2` Authorization Analysis

All HIL tests omitted `--approve-tools` (`approve_tools=false`) and kept `ORBI_NOCA_ALLOW_LIVE_EXECUTION=False`.

### 10.1 Live HIL Execution Matrix

| Task ID | Tool / Target | Decision | Positive Evidence (`feedback show` & `events`) | Outcome & Key Finding |
|---|---|---|---|---|
| **`hil-deny-01`** | `computer_action` `move_pointer` (`capture_px 1351,896`) | **DENY** (`request-590a606f...`) | `seq=294 response_recorded`, `seq=296 request_consumed`, `status="consumed"` | **Zero mutation verified** (`operation_ids=[]`; cursor unchanged `1252,715`). Executor then proposed a retry (`desktop_px 1351,896`, `request-9eb8d0ef...`), which NOCA paused again; stopped cleanly (`rev=23`, `status=stopped`, `request-9eb8d0ef...` `superseded`). |
| **`hil-approve-01`** | `computer_action` `move_pointer` (`desktop_px 1575,894`) | *Not approved (stale cursor)* | Pre-approval check detected physical cursor moved `(1565,894)` → `(1502,891)` | Stopped cleanly without approving (`rev=13`, `status=stopped`, `request-cc875990...` `superseded`, zero mutations). |
| **`hil-approve-02`** | `computer_action` `move_pointer` (`desktop_px 1512,891`) | **APPROVE** (`request-5fa0e357...`) | `seq=380 response_recorded`, `seq=382 request_consumed`, `seq=385 tool_started` | **`state_expired` rejection** (`seq=387`: `Computer Interaction rejected the request: state_expired`); `operation_ids=[]`, zero mutation. Executor captured fresh screenshot (`state_BgaVoP_...`, 30 s TTL) and queued `request-44733887...`; stopped cleanly (`rev=22`, `status=stopped`). |
| **`hil-term-approve-01`** | `terminal` `run` (`echo ORBI_HIL_APPROVE_OK`) | **APPROVE** (`request-af5312a3...`) | `seq=427 response_recorded`, `seq=429 request_consumed`, `seq=432 tool_started`, `seq=433 tool_finished` | **Full end-to-end HIL approval PASS:** executed `echo ORBI_HIL_APPROVE_OK` (`return_code=0`, stdout `ORBI_HIL_APPROVE_OK`, `obs-a282cbace969461a9e47a9124705de0b`), zero other tools/files touched, natural terminal completion (`state=completed`, inner `status=succeeded`, `reason=completion_checks_passed`, `rev=19`, `used_requests=6`). |

*(Note: `mut-notepad-01` is intentionally **held** pending a safe scoped authorization model; `--approve-tools` was not used.)*

### 10.2 Confirmed Practical Limitation: 30-Second `state_id` TTL vs Asynchronous HIL Latency

Live `computer_controller` headers across both `bench-noskill-01` and `hil-approve-02` confirmed a hard **30.0-second TTL** on **both** observation lanes:
- `accessibility` (`lane=semantic`): `created_at=13:57:54.058Z` → `expires_at=13:58:24.058Z` (**30.0 s**)
- `computer` (`lane=visual`): `created_at=14:36:38.447Z` → `expires_at=14:37:08.447Z` (**30.0 s**); `14:43:55.837Z` → `14:44:25.837Z` (**30.0 s**)

Meanwhile, `noca task start` resume alone takes `~24.1–24.2 s` (`RESUME_MS=24158` on `hil-approve-02`, `24093` on `hil-term-approve-01`) before adding pause latency, human review time, and `noca task respond`. Consequently, asynchronous per-call HIL approval on `computer_action` deterministically exceeds the 30 s `state_id` TTL in pinned NOCA `v0.0.2` and enters a `state_expired` → fresh observation → new `TOOL_APPROVAL` loop.

### 10.3 Code-Verified Investigation of Native Mechanisms & `--approve-tools` Scope (`v0.0.2`)

Inspected directly in `noca_agent` (`cli.py`, `orchestrator.py`, `executor.py`, `config.py`, `mcp_authorization.py`, `mcp_relay_transport.py`) and the outer `noca` CLI:

- **Exact scope of `--approve-tools` (`cli.py:307-309`, `orchestrator.py:269,470-472,1072-1075`):** Sets `approval_required = lambda tool, args: not approve_tools and needs_approval(tool, args)` and persists `checkpoint["approve_tools"] = True` across resumes (reset only if crash recovery sets `require_reapproval = True`). It is a **blanket, task-wide bypass** of `needs_approval()` for all built-in profile tools (`computer_action`, `browser`, `terminal`, `local_file`). A bounded natural-language `--query` is **not** an enforceable security boundary. *(Host-verified MCP relay calls and `transfer_artifact` still go through `mcp_authorization.AuthorizationGate` separately.)*
- **Faster approval response & resume:** No resident harness daemon exists; `noca_agent` persists state and exits on `awaiting_input` (`orchestrator.py:600`), `noca task respond` only writes to `Store` (`cli.py:293-295`), and resuming always spawns a new `openshell sandbox exec ... noca_agent resume` process (`~24 s` overhead). `noca tui` operates over the same persisted store.
- **Interactive / persistent sessions (`noca task session` / `noca task send` / `noca task view`):** Lite sessions issue single direct HTTP requests to `computer`/`browser`/`terminal` services without `noca-agent` planning, `--task-id`, or persisted harness state (`--lite` cannot be toggled after sandbox creation).
- **Post-approval observation refresh & authorization preservation across refreshes:** Not supported natively in `v0.0.2`. `executor.py:778-793` binds `DeferredToolResults` strictly to the exact saved `call_id` and saved `pending_approvals` arguments (including the original `state_id`), and `orchestrator.py:354-362` invalidates approvals on target change (`approval_target_changed`).
- **Scoped tool permissions / bounded task authorization:** Not supported natively for built-in profile tools (`noca task start` offers only binary `--approve-tools`; `omit_tool_patterns` only strips JSON-schema regex `pattern` fields for LLM compatibility, not tool allowlists; `noca sandbox edit` only toggles `--parser`/`--no-parser`).
- **Desktop Companion UX considerations (recorded without modifying NOCA):**
  1. **Denial retry UX (`hil-deny-01`):** Distinguish *"Deny this tool call"* (agent may propose an alternate call) from *"Deny & stop task"* (immediately stops the task).
  2. **Shared-desktop cursor drift (`hil-approve-01/02`):** Relative pointer coordinates drift as soon as the operator interacts with the approval UI; semantic UIA `ref` targets or task-scoped governance are required once upstream/controller support exists.

---

## 11. Native `windows-targeted-observation` Skill Lifecycle & A/B Benchmark

### 11.1 Native NOCA Skill Format & Lifecycle (Future Phabric Integration Reference)

- **Location & Upload CLI:** Skills live at `/app/skills/<name>/SKILL.md` inside the sandbox and are installed via `noca sandbox skill upload <sandbox> <local-skill-dir>`.
- **Non-overwrite / update semantics (verified live):** Re-uploading to an existing `/app/skills/<name>` fails closed (`exit_code=1`: `Upload destination already exists: /app/skills/windows-targeted-observation; choose a different destination or skill name (no files transferred)`). Updating a skill requires removing the prior directory and re-uploading; loaded skills take effect on the next task start.
- **Schema (`noca_agent/skill_library.py`):**
  - YAML frontmatter: `name` (`[a-z0-9]+(?:-[a-z0-9]+)*`), `description` (≤1024 chars), `kind` (`planning` | `execution`), `profiles` (`[computer_use, browser_use, terminal_use]`).
  - `kind: planning` exposes `## Planning` (`planning_notes`) in the planner's catalog; assigning a skill (`MAX_ASSIGNED = 3` per step) injects the full body into the executor's instructions and `## Verification` into the assessor's instructions.
- **Repository asset:** [SKILL.md](file:///f:/Projects/Orbi/docs/architecture/noca/skills/windows-targeted-observation/SKILL.md).

### 11.2 `bench-noskill-01` Assessment HTTP 422 Root Cause

- `bench-noskill-01` is **not** classified as a successful task: `step1` completed, but `phase=assessment` failed fatally with `model_http_422` (`status=failed`).
- Replaying the exact `seq=263` assessment request (`71,295` chars JSON containing unfiltered `57.3 KB` Win32 roots + `8.8 KB` UIA tree + `503,948`-byte PNG + `assess`/`clarify` output tool definitions) against `noca/planning` (`cohere` / `command-a-plus-05-2026`) deterministically reproduced:
  ```json
  {"message": "your request resulted in an invalid tool generation. Try updating the messages or tool definitions", "type": "Unprocessable Entity", "param": null, "code": 422}
  ```
- Control probes confirmed that raw `71 KB + 504 KB PNG` without tool schemas returned HTTP `200`, and the **exact same `assess`/`clarify` tool schemas + same `504 KB PNG` with a compact `4 KB` text payload succeeded** — proving that oversized unfiltered accessibility dumps directly trigger Cohere structured-tool-generation HTTP 422 failures during assessment.

### 11.3 Read-Only A / B1 / B2 Benchmark Comparison

Identical query across all three runs (omitting `--approve-tools`, zero mutations, comparable Windows Session 1 desktop with Antigravity IDE open):
> *"Read-only desktop inspection: find the Antigravity IDE window using accessibility, inspect its title and top-level controls, and take a screenshot only if needed to confirm what file is open. Do not click, type, press keys, launch apps, or modify state. Return a concise summary."*

| Metric | `bench-noskill-01` (No Skill) | `bench-skill-01` (v1 Skill) | `bench-skill-02` (v2 Skill) | `noskill` → `skill-v2` |
|---|---|---|---|---|
| **Final Completion Status** | **`failed`** (`model_http_422`) | **`succeeded`** (`completion_checks_passed`) | **`succeeded`** (`completion_checks_passed`) | **Failed → Succeeded** |
| **Skill Selected / Loaded (Plan / Exec / Assess)** | `False / False / False` | `True / True / True` | `True / True / True` | Verified end-to-end |
| **Model Requests (`used_requests`)** | `7` (`2` plan, `4` exec, `1` assess failed) | `13` (`2` plan, `7` exec + `3` upstream retries, `1` assess) | **`6`** (`1` plan, `4` exec, `1` assess) | **`-14.3%`** (incl. full assessment) |
| **Events / Revision** | `39` / `rev=14` | `60` / `rev=20` | **`34` / `rev=13`** | **`-12.8%`** events |
| **Retry Prompts / Model Errors** | `1` / `1` (fatal HTTP 422) | `3` / `3` (v1 Rule 5 bug + upstream retries) | **`0` / `0`** | **Zero retries / errors** |
| **Tool Calls** | `3` (`roots(100)`, `snapshot(tree,60)`, `screenshot`) | `6` (hit `root_not_found` on window `root_id`) | **`3`** (`windows("Antigravity",15)`, `snapshot(actionable,30,fields)`, `search("SKILL.md",10)`) | Pure targeted UIA |
| **Win32 Discovery Payload** | `57,307` B | `2,970` B (`-94.8%`) | **`2,970` B** | **`-94.8%`** |
| **Total Observation JSON** | `67,879` B | `31,946` B (`-52.9%`) | **`31,274` B** | **`-53.9%`** |
| **PNG Screenshot Payload** | `503,948` B (`1` PNG) | `370,785` B (`1` PNG) | **`0` B (`0` PNGs)** | **`-100%`** |
| **Executor Input Tokens** | `96,267` | `102,267` | **`49,036`** | **`-49.1%`** |
| **Total Input Tokens (All Phases)** | `99,205` *(excl. failed assess)* | `122,581` *(incl. `16,978` assess)* | **`63,722`** *(incl. `13,085` assess)* | **`-35.8%`** *(incl. assess)* |
| **Cached Input Tokens (`cache_read`)** | `64,832` | `89,056` | `36,528` | Active prefix caching |
| **Uncached Input Tokens** | `34,373` *(excl. failed assess)* | `33,525` *(incl. assess)* | **`27,194`** *(incl. assess)* | **`-20.9%`** |
| **Output Tokens** | `1,610` *(excl. failed assess)* | `3,231` | `2,822` *(incl. `1,195` assess)* | Full verified summary |
| **Active Execution Time** | `48.14 s` *(failed)* | `76.02 s` | **`46.08 s`** | **`-4.3%`** |
| **Total CLI Wall Time** | `77.2 s` | `101.2 s` | **`67.5 s`** | **`-12.6%`** |
| **Mutations (`operation_ids`)** | `[]` (`0`) | `[]` (`0`) | **`[]` (`0`)** | Zero mutations |

**Regression caught & fixed between v1 (`bench-skill-01`) and v2 (`bench-skill-02`):**
- In v1, Rule 5 instructed `computer(action="screenshot", root_id=<uia_window_root_id>)`, which Windows `computer_controller` rejected with `root_not_found` because `computer` only accepts visual desktop/display roots (`desktop:windows-session:1`), not `windows-win32`/`windows_uia` window roots. That caused 3 wasted executor turns (`+53K` input tokens, `+30 s` active time) on top of 3 transient OpenRouter `ModelHTTPError` retries.
- Updating Rule 5 (never pass Win32/UIA window `root_id` to `computer(action="screenshot")`, check semantic UIA before taking a screenshot) and tightening `snapshot` `fields` eliminated all retries/errors (`0`/`0`), cut executor input tokens by **`-49.1%`**, cut total input tokens by **`-35.8%`** (even while completing the full `13,085`-token assessment), eliminated unnecessary screenshots (`0` PNGs), and turned a fatal `model_http_422` failure into a clean `succeeded` completion in `67.5 s` wall time.
